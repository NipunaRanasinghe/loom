---
description: Set retention for AI agent memory, erase a user or namespace, and review the residue check and receipt for a completed erasure.
seo:
  title: AI agent memory retention and erasure
---

# Retention and erasure

Loom deletes no memory unless its writer, the namespace owner or the operator asks. Memory
has no default lifetime. Data leaves in three ways: a writer's expiry or delete, retention
an owner or operator configured, and an erasure that removes a scope everywhere Loom keeps
it.

## What is kept, and for how long

No memory, embedding, version-history, conversation, entity, summary, working-memory or
knowledge table has a TTL in `schemas/schema.sql`, and no worker retires rows by age.
The link tables `entity_triple_rows`, `entity_edge_rows` and `entity_type_rows` follow
`entity_triples` and `entity_edges`: no TTL. An erasure deletes the links of the memories
it erases, and `loom erasure-re-verify --completed-since … --resume` the orphan links an
older build's erasure left behind.
A row leaves the served set only when:

- **its writer removes it**: `memory.delete`, a same-key rewrite that supersedes it,
  `memory.apply`, `memory.clear`, `conflicts.resolve`, `blacklist.add(sweep=true)`;
- **its writer set an expiry**: `ttl_seconds` or `valid_to` on `memory.set`,
  `memory.touch`, `run.complete(retain="expire")`, a reflection's `expires_in_days`;
- **the owner or operator configured one**: see [configured retention](#configured-retention).

`run.complete`'s `retain` removes nothing. `demote` lowers the confidence of the run's
rows; `expire` gives them an expiry with `on_expire=demote`, so a row is hidden from when
that expiry passes until the sweep clears it and lowers its confidence
([writer-set expiry](#writer-set-expiry)). Pinned, verified, promoted, locked, `episodic`
and `reflection` rows are left as they are. It acts once on each row: on the rows the run
had written when `run.complete` ran, and on a fact a deferred extraction writes under the
run afterwards, as a coding plugin's SessionEnd capture does, when that fact is written.
Only the run's closer sets a mode that revises rows: a run the server closes for being
idle keeps them
([what happens to the rows a run wrote](../runs.md#what-happens-to-the-rows-a-run-wrote)).

Operational tables (telemetry, caches, queues) have fixed TTLs: `loom.read_receipts` 190
days; `loom.search_trace_log`, `loom.memory_exposures`, `loom.code_search_trace`,
`loom.code_search_outcome` and `loom.code_hook_events` 180 days;
`loom.erasure_requests` and
`loom.policy_decisions` 90 days; `loom.memory_drops`, `loom.memory_extraction_queue`,
`loom.events` and `loom.embedding_cache` 30 days; `loom.llm_response_cache` 7 days. The
[schema reference](../../reference/schema.md) lists every table's TTL.

`loom.namespace_finding_counts` keeps 400 days of the
[finding counts](../../architecture/curator.md#the-finding-counts) a curator pass stores:
how many findings each rule counted in a namespace on a day. A row holds rule codes,
kind names, counts, severities and rule versions, and no key, value, user, agent or
sample, so no erasure removes it: the rows of a deleted or erased namespace stay until
they are 400 days old.

A code search trace row (`loom.code_search_trace`) holds the first 2,000 characters of the
query a code read op was sent, the ids and paths it returned, the session, client and
caller that made the call, and the `user_id` the request named (`-` when it named none),
under the repository's code namespace. A coding-agent plugin with its prompt pointers on
sends a prompt's text as that query. A restricted namespace's row holds a digest of the
query and no path. A code search outcome row (`loom.code_search_outcome`) records what an
agent did after an answer, or a code hook's decision on a local read or search, with the
same session, client and caller, and the agent and `user_id` the request named. A code
hook event row (`loom.code_hook_events`) records what a coding agent's code hook decided
about one local read or search: the client, the session, a repository-relative path and
line span, the search pattern with secrets redacted, and token counts, never file
content. A `namespace` erasure deletes the namespace's rows in the three tables; a
`user_id` erasure deletes the rows that carry the user id or were made with that user's
token ([agent-use telemetry](../../architecture/agent-use-telemetry.md#erasure)).
`LOOM_CODE_TRACE_LOG_ENABLED=false` writes none of them.

A user who keeps making code calls after asking to be erased writes new trace and outcome
rows, and their code hook posts new events. The erasure deletes the rows it finds, and its
census counts the calls stamped, and the events stored, up to the second the erasure was
requested in, so later ones do not fail it; their rows expire after 180 days or leave with
the user's next erasure.

A [user-correction](user-corrections.md) row (`loom.memory_user_corrections`) has no TTL. It
holds the turn's id and, for a correction, a subject, two lines of at most 80 characters and,
while the namespace records conversations, the first 400 characters of the turn. An erasure
deletes the rows with the raw evidence (`raw_evidence.delete`): a `namespace` erasure the
namespace's rows, a `session` erasure the session's, a `user_id` erasure the rows filed under
that user id. A row is filed under the `user_id` its capture named, as an evidence row is, not
under its author: a capture that named no user (`-`) is reached by the erasure of its
namespace.

A link or kind suggestion (`loom.memory_suggestions`) is a model's proposal about a row a
coding capture wrote: that it is a requirement, hypothesis, experiment or decision, or that
it links to another row. It holds the model's reason and a quote, and once decided the
decider and their note. A pending suggestion expires 14 days after it was made and is
stored 7 days past that; a decided one is stored 30 days past its decision, which blanks
the reason and the quote. A rejection also writes a row to
`loom.memory_suggestion_rejections`, so the pair is not suggested again: the suggestion's
fingerprint (a hash of the org and namespace with the two keys and the relation, or with
the key and the kind) and the user and session ids of its ends, no text, with no TTL. The
jobs that make suggestions (`loom.memory_suggestion_jobs`) hold row ids, line tags and the
capture's principals, and expire 3 days after they were queued. An erasure deletes all three
(`link_suggestions.delete`): a `namespace` erasure the namespace's rows; a `session`
erasure the session's jobs and rejections and every suggestion one of whose versions names
the session; a `user_id` erasure the jobs of the user's captures, the rejections naming a
row of the user, and every suggestion naming a row of the user at either end or decided or
captured by the user under any of their spellings, all its versions included.

The server stores no chat with the assistant and caches no answer: a question carries its
earlier turns, and they are discarded when the request ends. The dashboard keeps a person's
chats in that person's browser for 30 days from last use. An answer saved there is what
that person was already shown, and may quote content erased since, until the chat expires
or the person deletes it. Sent back as history, such text is never evidence for a later
answer ([support](../../architecture/assistant.md#support)).

One worker removes data on a timer: `namespace_gc` erases namespaces of
`kind = 'bench'` (matched by `LOOM_NAMESPACE_BENCH_PREFIXES` at auto-registration) with
no write for `LOOM_NAMESPACE_GC_IDLE_HOURS`, through an erasure saga. It never touches
other kinds. See [namespaces and sharing](../namespaces-and-sharing.md).

### Delete is not erase

A tombstone is a new version with `tombstoned_at` set. Reads stop serving it at once, but
the row and its prior versions in `loom.memory_versions` stay on disk:

- Explicit deletion records permanent content refusal. `memory.restore` and snapshot
  restoration cannot publish a refused value again. `memory.restore` still reverses an
  automatic supersession or expiry when no refusal applies. See
  [memory consent](../../architecture/memory-consent.md).
- `memory.clear` (admin) tombstones every memory for an agent or user in a namespace;
  `confirm_subject` must repeat the concrete `user_id` or `agent` (neither `'*'` nor `'-'`
  confirms). `agent="*"` with a `user_id` clears that user's rows under every agent, and
  `user_id="*"` with an `agent` that agent's rows for every user. A scope that names nobody
  but `'-'` is refused, as a namespace-wide clear is. Locked rows stay and are counted in
  `locked_skipped`. Cleared values receive the same permanent refusal as a point deletion.
- A decision the extractor mined only from documents that have all been deleted, moved
  or retired is tombstoned by the decision cascade with no refusal. Restoring its
  document within 14 days brings it back; `memory.restore` brings it back alone, and it
  then stays while its document is gone. A decision whose document was removed for
  privacy is purged, every version and copy, and cannot be restored
  ([decision lineage](../../architecture/decision-lineage.md#the-cascade)).

To remove the bytes, use an [erasure](#erasure). To strip one value but keep the row and
audit trail, use [`memory.redact`](./history-and-provenance.md#scrubbing-history-memoryredact).

### Writer-set expiry

A row is hidden from reads the moment its `expires_at` passes. The `memory_expiry_sweep`
worker then applies the writer's `on_expire` as a new version:

| `on_expire`           | Effect                                                                                                                       |
| --------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `tombstone` (default) | Tombstoned, with the 14-day restore window.                                                                                  |
| `demote`              | Expiry cleared; confidence × `LOOM_MEMORY_EXPIRY_DEMOTE_FACTOR` (0.5), never below `LOOM_MEMORY_EXPIRY_DEMOTE_FLOOR` (0.05). |
| `anonymize`           | The value is replaced by a marker and embeddings dropped; the row stays as proof it existed.                                 |

Under the ClickHouse authority the sweep leaves out a namespace with its own
`retention_days`: that namespace's table TTL deletes its rows at their `expires_at`.
Under the Postgres authority no TTL deletes memory, and the sweep acts on every expired
row.

`memory.touch` changes only a row's expiry, for one key or up to 1,000 (`memory_keys`): a
new `ttl_seconds`, `clear_expiry=true`, or a new `on_expire`. `memory.sweep_expired`
(admin) runs one sweep for a namespace on demand, with `dry_run`. An edit to other fields
keeps a live expiry.

`memory.apply` previews an expiry of every row a filter selects, up to `limit`, and then
expires the previewed rows. Its dry run marks each row that is pinned, verified or carries
file rules and totals them in `protected`, and `pinned: false` with `verified: false` in
the filter leaves pinned and verified rows out of the change:

```bash
loom memory apply --namespace team --agent bot --tag old --pinned no --verified no \
  --action expire --expire-ttl-seconds 86400 --reason "old notes" --out plan.jsonl
loom memory apply --namespace team --from plan.jsonl --apply
```

The first command prints the totals first (`10 match: 2 pinned, 1 verified, 1 with file
rules` without the two flags), then a line a row, and writes no memory. `--out` saves the
rows that would expire as a plan file, one line a row with its key and its version
([the plan file](../../guides/without-the-dashboard.md#preview-to-a-plan-file-and-apply-it)). It sends this
`memory.apply` body with the session's org:

```json
{
  "namespace": "team",
  "agent": "bot",
  "target": {
    "filter": { "tags_all": ["old"], "pinned": false, "verified": false }
  },
  "action": "expire",
  "expire": { "ttl_seconds": 86400 },
  "reason": "old notes",
  "limit": 100,
  "dry_run": true
}
```

The second command sends one write that names the rows of the plan file, each with the
version the file holds, which is the row's `version_text` from the dry run. A line
deleted from the file leaves that memory as it is:

```json
{
  "namespace": "team",
  "agent": "bot",
  "target": {
    "rows": [
      { "memory_key": "note/a", "version": "1765000000000000001" },
      { "memory_key": "note/b", "version": "1765000000000000002" }
    ]
  },
  "action": "expire",
  "expire": { "ttl_seconds": 86400 },
  "reason": "old notes",
  "dry_run": false
}
```

The write does not select again. A row edited, pinned, verified or locked after the
preview carries a new version and is refused, a row deleted since is refused as not
found, and a row that matches the filter since is not taken in
([what each row answers](./writing.md#changing-and-retiring-facts)). A pin does not
refuse a delete or an expiry that names the row at its current version;
[`memory.lock`](./writing.md#changing-and-retiring-facts) does.

On the dashboard, **Expire by filter** on the Memories page sends the same two requests for
one agent's memories that are filed under no user and no session. A tag, a type, a key
prefix or a creation date (before the start of that day in UTC) selects; **Preview** shows
the totals and each row with its marks, and pinned and verified rows are left out unless
their boxes are unticked. The write names the previewed rows that would expire and then
lists each with what happened to it: a row that changed since the preview is shown as
refused, in the server's words. It is not offered when more than 1,000 rows match.

### Configured retention

All off by default (0 = keep forever).

| Where                        | Set by                                                                                                     | Effect                                                                                                                                                                                                                                                     |
| ---------------------------- | ---------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A memory type in a namespace | `retention_days` on a `tag_registry` entry of `namespace.register`                                         | A row `memory.set` writes with no live expiry, `ttl_seconds` or `clear_expiry` gets `expires_at = now + N days`; a restated `read_only` row gets none.                                                                                                     |
| Sensitive rows               | `LOOM_MEMORY_SENSITIVE_RETENTION_DAYS`, `LOOM_MEMORY_SENSITIVE_ON_EXPIRE` (default `anonymize`)            | New `medium` / `high` sensitivity rows get an expiry; a shorter caller expiry wins.                                                                                                                                                                        |
| A run's own writes           | `LOOM_MEMORY_RUN_COMPLETE_RETAIN` (`keep`, `demote`, `expire`), `LOOM_MEMORY_RUN_COMPLETE_EXPIRE_DAYS` (7) | What `run.complete` does to the run's rows when the call does not say. Pinned, verified, promoted, locked, episodic and reflection rows are always kept.                                                                                                   |
| A document source            | `knowledge.source.set_retention` (namespace admin)                                                         | Each document past N days after its item's own time (a meeting's start, a file's last change) is removed by the next governance pass and deleted for good within 24 hours, with the decisions mined only from it; no restore ([below](#source-retention)). |
| A whole namespace            | `retention_days`, `warm_days` on `namespace.register`                                                      | A table TTL (and warm-tier move) for that namespace's rows.                                                                                                                                                                                                |
| The deployment               | `LOOM_RETENTION_<TABLE>_DAYS`, `LOOM_TIERING_<TABLE>_WARM_DAYS`                                            | A table TTL (and warm-tier move) on `audit_log`, `agent_events`, `memory` with its `memory_versions`, `memory_embeddings`, `conversations`, `chunks`, `documents`.                                                                                         |
| The usage ledger             | `LOOM_RETENTION_MEMORY_USAGE_EVENTS_DAYS` (0, or at least 31)                                              | One table TTL on `memory_usage_events` for every namespace, which drops whole parts of its monthly partitions: a row stays up to about N + 32 days ([below](#the-usage-ledger)).                                                                           |

Under the Postgres authority neither of the last two rows puts a retention TTL on
`memory`, `memory_versions`, `memory_embeddings` or `documents`: it would delete
ClickHouse's copy of rows Postgres still serves, so the boot refuses
`LOOM_RETENTION_MEMORY_DAYS`,
`LOOM_RETENTION_MEMORY_EMBEDDINGS_DAYS` and `LOOM_RETENTION_DOCUMENTS_DAYS`
([storage authority](../../architecture/storage-authority.md)). A namespace's
`retention_days` leaves `chunks` too, so a document that stays keeps the chunks search
finds it by; `LOOM_RETENTION_CHUNKS_DAYS` still applies.

#### Source retention

A source's retention is a third layer below namespace and org retention, set per source
by a namespace admin and counted from each item's own time rather than from when Loom
stored the copy. It is no table TTL: the governance pass removes each document past it
as a privacy removal, the purge worker deletes it for good within 24 hours, and Recently
deleted offers no restore. A change that deletes stored documents is previewed, confirmed
with the source's name and waits one hour, during which a namespace admin cancels it. A
document under a legal hold is deferred until the hold is released. Under the Postgres
authority, where document TTLs are refused, it is how a source's documents are bounded
([source governance](../../architecture/source-governance.md),
[document sources](../knowledge.md#retention-of-a-source)). A recording source that
follows the store also loses, the same way, the transcripts Zoom deleted
([following Zoom's deletions](../knowledge.md#following-zooms-deletions)).

Namespace `retention_days` never expires `audit_log` rows. Only
`LOOM_RETENTION_AUDIT_LOG_DAYS` sets their deletion window; its default of 0 keeps them
indefinitely. Namespace `warm_days` can still move audit rows to warm storage. Removing a
namespace retention window does not change the deployment's explicit audit retention.

`namespace.get` answers `logging_never_set` from the namespace's
`conversation_logging_set_at` and its audit rows. A Record conversations switch last set
before that change time was stored, or by the previous build, is known only by its
`conversation.set_logging` or `namespace.register` audit row. Once
`LOOM_RETENTION_AUDIT_LOG_DAYS` removes that row, such a namespace with recording off
reads as never set again.

The `retention_reconcile` worker applies the last two rows as one idempotent
`ALTER TABLE … MODIFY TTL` per table, per `(org, namespace)` when overrides exist, and
removes a table's TTL once no namespace and no deployment window is left on it. On
`loom.memory` the TTL keys on `coalesce(expires_at, created_at)`, so a writer's expiry
wins. The ALTER is a metadata change, sent at the next pass whatever mutations the table
is running, so a lengthened window holds within `retention_reconcile_interval_seconds`.

Every row of these tables (but `audit_log`) also records the retention in force when it
was written: its namespace's `retention_days` and `warm_days`, and its org's default.
Writers read them per batch from a cache that follows a change within
`LOOM_NAMESPACE_RETENTION_CACHE_TTL_S`, and a write fails rather than store a row whose
stamps could not be read. A copy into another namespace, `knowledge.move` included, takes
its target's.

On a ClickHouse-only deployment, the default, the TTLs keep naming each namespace, so a
change reaches existing rows at the next pass. A lowering's rows leave at the TTL merge
that follows the recalculation below: within about a day on the event ledgers, 4 hours
elsewhere. Each namespace with its own `retention_days` or `warm_days` adds a branch to
every table's TTL, so their number is bounded by the server's `max_query_size` (256 KiB by
default: a few thousand namespaces, fewer with long names or tiering).
`namespace.register` answers 409 for a value that would render a table's TTL past it, and
a TTL the server refuses shows on `loom.retention.ttl_unapplied`
([monitoring](../../operations/monitoring.md#retention-restamp-behind)). Under the
Postgres memory authority, the mode for many tenants, a table's TTL reads the stamps
instead, once the `retention_backfill` worker has set every row's stamps from the
directory; the clause then has the same size for any number of namespaces. There:

- **An org default.** `org.set_retention` (an org admin) sets the retention of every
  namespace of the org without its own `retention_days`; `org.retention` reads it. It
  answers 409 on a ClickHouse-only deployment and while a process of an older build is
  live. A table whose backfill still runs applies the default at the next reconcile pass.
- **A lengthening holds at the next pass.** The TTL holds the rows of a lengthened
  namespace, or of a lengthened org default's namespaces, at the new value until their
  restamp. The hold list is bounded: past `LOOM_RETENTION_HOLD_PAIRS_PER_ORG` namespaces
  of one org, or past 2,000 namespaces or 2,000 org defaults on a table, a lengthening
  answers 503 with a Retry-After until the next hold restamp. An org that lengthens many
  namespaces at once sets its default instead. Lengthenings made while a table's backfill
  runs are not bounded; if they pass a cap, the table keeps the TTL that names each
  namespace until its restamps empty the list.
- **A lowering reaches existing rows within about two days.** The `retention_restamp` worker
  writes a change onto the rows written before it: a lightweight `UPDATE` at most once
  per `LOOM_RETENTION_RESTAMP_INTERVAL_S` per table, taking at most
  `LOOM_RETENTION_RESTAMP_PAIRS_PER_ORG` namespaces of one org per run, after a delay
  that lets every row stamped from the old value land. The recalculation below follows
  it, and the rows leave at the TTL merge it schedules: about 49 hours at the defaults
  on `agent_events` and `agent_events_private`, and about 29 on the other tables.
  `namespace.register` and `org.set_retention` answer the estimate as
  `retention_applies_by`. Rows written after the change follow it within the cache TTL.

After a namespace's window is shortened and its TTL is on the table, the
`retention_recalc` worker runs
`ALTER TABLE … MATERIALIZE TTL IN PARTITION` on each partition holding the namespace's
rows. A part's recorded expiry otherwise stays the one from before the change, and
automatic TTL merges would not pick those rows until the part merged for another reason.
`warm_days` needs a managed table whose storage policy has the warm volume:
`namespace.register` refuses it with 422 where none has, as on ClickHouse Cloud.

- **A table TTL deletes physically** at the part's next TTL merge. ClickHouse runs one
  per partition at most every `merge_with_ttl_timeout`: a day on `agent_events`,
  `agent_events_private` and `memory_usage_events`, 4 hours by default on the other
  tables. A row may stay up to that long past its expiry; erasure, not retention, is the
  deletion guarantee. There is no restore window, and tombstones age out with the rows
  they hide.
- **An Undo holds while its record does.** The conflict resolver honours a person's Undo
  of a retirement by its `memory.unsupersede` row in `audit_log`. With an `audit_log` TTL
  shorter than a pair's life, an aged-out Undo stops holding, and the resolver may judge
  and retire that pair again.
- **Tiering needs a volume.** `LOOM_TIERING_WARM_VOLUME_NAME` must name a volume in the
  storage policy, and the warm age must be below the retention age.

**The version history follows the memory window.** The window that expires `loom.memory`
(`LOOM_RETENTION_MEMORY_DAYS`, or a namespace's `retention_days`) puts a TTL of
`created_at + N days` on `loom.memory_versions`. Every version of a key carries the
`created_at` of the key's first write, so a key's versions leave together, N days after
that write. A key deleted and written again starts a new `created_at`, and the versions of
its earlier life leave first. A version's own `expires_at` plays no part, and the history
has no warm tier.

- **A head kept by its own expiry has no history.** A head whose writer set an
  `expires_at` later than the window is still served by a read with no time field.
  `memory.history` lists nothing for it, and a
  [read at another time](past-time-reads.md) answers `not_retained` with the
  `retention_window` gap.
- **Reads apply the same expression.** A version past the window is not served from the
  moment the window passes, whether or not a merge has removed its row. Setting a window
  is a metadata change: a row already past it leaves at its part's next TTL merge. An
  operator's `ALTER TABLE loom.memory_versions MATERIALIZE TTL` recalculates each part's
  recorded expiry (`materialize_ttl_recalculate_only`) and leaves the deletion to that
  merge.
- **Removing the window removes the TTL** at the next `retention_reconcile` pass.
  Versions no merge had removed are served again, and the coverage of a read at another
  time names no window. A `namespace.rollback` then plans the removal of a head whose
  history the window had removed.
- **A rollback keeps the TTL.** A build that does not manage the history's TTL neither
  sets nor removes it, and serves by the same read rule. After a rollback to such a build
  the table keeps its TTL until an operator runs
  `ALTER TABLE loom.memory_versions REMOVE TTL`.

### The usage ledger

`loom.memory_usage_events` holds a row per search hit and per credit, the largest table
of a busy deployment. `LOOM_RETENTION_MEMORY_USAGE_EVENTS_DAYS` (N) gives it one TTL,
`ts + N days`, whatever a namespace or an org sets: the usage fold and the credit
retraction read across namespaces under one window. It is 0 or at least 31, so the
curator's 30-day read of `used` labels stays inside what the table keeps.

- **Readers count the last N - 1 days.** `include_usage`'s counters, the usage fold's
  `used_cited` credit, retractions and clock, the quarantine's rejection count and
  `run.retract_credit` count only credits whose time is inside the last N - 1 days. A
  label and its compensations share that time, so they enter and leave the window
  together. The day short of the TTL covers clocks up to 12 hours apart: a compensation
  written by a replica running behind, and a merging server running ahead of the reader.
  The usage totals keep their whole history.
- **A credit counts only while its label is kept.** A credit whose label is gone counts
  nothing, even when its compensations remain, and each credit counts at least zero.
- **A memory is refolded as of its last event.** Its stored boost counts the credits of
  the N - 1 days before it, and the search-time decay keeps ageing it. A refold that finds
  nothing reinforcing left writes the memory's write-time base, when the key's stored
  boost was folded for that memory: a key written in two sessions keeps the boost the
  other session's memory earned.
- **A retraction finds what the window holds.** A window that starts earlier cancels the
  part inside it; a run whose labels all left the window answers 404 without a ledger row,
  and nothing retracted with one.
- **Whole parts drop** (`ttl_only_drop_parts`): a part of a monthly partition drops once
  all its rows are past `ts + N`, so a row stays between N and about N + 32 days, and
  erasure's scans of the table read those rows too. Once N is set or lowered, the
  `retention_recalc` worker recalculates every partition's recorded expiry, so months
  written before the change leave too.
- **A change of N is not exact for a while.** Until the larger N has passed since the
  change, a credit whose time lies between the two windows' starts may be missing, or a
  retracted one may count again because its compensation left first. No count reads below
  zero.
- **A rollback below the build that added the setting** goes through the setting:
  [rolling upgrades](../../architecture/rolling-upgrades.md#the-rules), rule 231.
- **Before setting N**, replay the namespace with the most credits under it with
  `bench/usage_window_gate.py`
  ([results](../../benchmarks/results.md#the-usage-events-retention)).

## Erasure

`erasure.request` erases one scope everywhere Loom keeps it, and returns once it can show
nothing in scope is left. To erase everything one user id holds across the org, an org
admin requests the `user_id` scope, which deletes the user's rows in every namespace of
the org (what it leaves is listed below). Every erasure deletes the rows it reaches and
tombstones none. `memory.clear` tombstones one agent's or user's memories in one
namespace only ([delete is not erase](#delete-is-not-erase)).

| `scope_type`     | `scope_value`                                                                  | Who may request it                           |
| ---------------- | ------------------------------------------------------------------------------ | -------------------------------------------- |
| `user_id`        | The user id, across every namespace of the org                                 | An org admin                                 |
| `namespace`      | One namespace                                                                  | An admin of that namespace (or an org admin) |
| `namespace_list` | A JSON array of 1–500 namespaces, or `{"namespaces": [...], "external": bool}` | An org admin                                 |
| `session`        | `{"namespace": "...", "session_id": "..."}`: one session of one namespace      | An admin of that namespace (or an org admin) |

The op is callable with a writer token, but the handler requires admin on the target
(403 `AUTH_INSUFFICIENT` otherwise).

Category links (`loom.memory_categories`) carry no user, so a `user_id` erasure leaves them
and the `memory.import` audit rows that list them. For an imported item the link's key is
`import:` and a digest of its text, which confirms a guessed text; a `namespace` erasure
removes the links.

A regression suite's result set about a document carries no user either, so a `user_id`
erasure leaves it, and so does deleting the document. The set holds the document's
address and the unkeyed SHA-256 of one revision's title and text, and no title or text;
a `namespace` erasure removes it
([regression suites](../../architecture/regression-suites.md#erasure)).

Session search's word statistics (`loom.session_term_freq`) carry no user either, so a
`user_id` erasure leaves them, and a `namespace` erasure removes them. They hold, per
namespace and month, hashed terms and turn counts, no words; an erased user's turns stop
counting once `loom lexical-stats-rebuild` rebuilds the namespace.

A run's row (`loom.agent_runs`) leaves with a `user_id` erasure of the user id it is
filed under. A run filed under no user, as a coding plugin's are, stays with its goal,
change summary and requirements, and a `session` erasure deletes no run row; a
`namespace` erasure removes it. A summary filled from a session brief filed under the
user can therefore stay after the erasure deletes the brief
([change summary and requirements](../runs.md#change-summary-and-requirements)).

A `user_id` erasure removes the verbatim chunks stamped with the user, and the chunks
stamped with no user (`-`) under one of the user's `(namespace, key)` pairs, whoever's
memory they belong to: a `-` chunk can hold the user's text, and the write path retires
those as the writer's too. Chunks stamped with another user stay.

A `user_id` erasure deletes the read receipts of reads the user made, and a `namespace`
erasure those of the namespace's items
([read receipts](../../architecture/read-receipts.md#erasure)). Four things stay until
the table's 190-day TTL:

- another reader's receipt of a row the user wrote, with the row's key, version and
  content hash (no hash is stored for a row that was labelled high-sensitivity when it
  was read);
- a receipt that lands after the erasure's census: one is written within about half a
  second of its answer, and later when its process stalls or the store is slow.
  The erasure reports `completed`. The receipt stays until the TTL, the next erasure of
  the same scope, or a run of
  `loom erasure-re-verify --completed-since <ISO timestamp> --resume`, which deletes it
  while the ledger lists the erasure, for 89 days after its request
  ([abandoned sagas](#abandoned-sagas));
- after a `user_id` erasure, the receipt of a document read the user was served
  through a token narrowed to a user or a session whose read scope did not resolve
  ([a read scope that does not resolve](../../architecture/read-receipts.md#a-read-scope-that-does-not-resolve)).
  It is filed under the token's subject with user `-`, names no end user and holds none
  of the user's content. It leaves earlier with the erasure of its namespace or with a
  `user_id` erasure of the token's subject;
- after a `namespace` erasure, receipts of reads its agents made of other namespaces'
  items: a receipt is filed under the namespace that holds the item.

A user who keeps reading after asking to be erased writes new receipts. The erasure
deletes the receipts it finds, and its census counts those stamped up to the second the
erasure was requested in, so reads after that second do not fail it; their receipts
expire with the table or leave with the user's next erasure.

A `user_id` erasure also retires the consolidated summaries built from the user's
memories, under whatever identity wrote them
([which ones](../../architecture/memory-architecture.md#background-passes)), with what
was derived from them: their version history, their verbatim chunks and entity vectors,
the graph rows extracted from them and the namespace-wide copies promoted from them. It
deletes the cached `memory.ask` answers and precedents that quoted them too.

### One session

A `session` erasure removes one session's raw turns from one namespace: its conversation
turns, its thread rows and turn embeddings, its evidence rows, its queued extraction, the
user corrections read from it and the link and kind suggestions made from it. The memories
extracted from the session stay and keep answering; erase them by key, user or namespace.
Session search's word statistics hold hashed terms and turn counts, no words, and a session
erasure does not reduce them. The session id is never `-`, which means no session.

While a session erasure is unfinished (a failed one until the recovery worker ends it),
memory intake holds back the late writes of that session only: other sessions of the
namespace, and other namespaces, keep writing. It sends no `memory.erased` event, since
no memory row goes, and pauses no background work: conflict resolution, projection
repair and the code-link sweeps keep running. Like every erasure, it drops the org's
stored instance-transfer bundles and fails a running transfer, whose refusal names
`a session delete in <namespace> at <time>`.

`erasure.status` answers a session erasure to its requester, while they may read the
namespace, and to the namespace's admins. `erasure.list` shows it to its requester and to
org admins, less the restricted namespaces they cannot see. It shows for 6 days, and its
ledger rows expire after 7: its `erasure.completed` audit row is the lasting record.

`erasure.request` refuses the scope with `503 OVERLOADED` (`retry_after_s` 30) until every
live replica runs a build that knows it ([rolling upgrades](../../architecture/rolling-upgrades.md)).

[`conversation.delete`](../conversations-and-sessions.md#compacting-and-deleting) runs a
session erasure for a writer who wrote the whole session, with that writer as its
requester. A person may have three such deletes unfinished at a time, so one person cannot
fill the queue that memory intake reads.

### The saga

```mermaid
flowchart TD
  R["erasure.request"] --> L["ledger row in loom.erasure_requests<br/>(in_progress)"]
  L --> S["Loom steps: memory, embeddings, versions,<br/>chunks, evidence, summaries, graph,<br/>conversations, blobs, briefs, runs, tasks, ..."]
  S --> X["external backends:<br/>Langfuse, ClickStack"]
  X --> V["verify.residue census"]
  V -->|no live rows| C["completed<br/>(residue_count 0, verified_at)"]
  V -->|rows left| F["failed<br/>(residue per table)"]
  S -->|step error| F
  X -->|backend cannot confirm| F
  F --> W["erasure_recovery worker<br/>resumes from steps_completed"]
  W --> S
  W -->|5 attempts| A["failed + erasure.abandoned audit row"]
```

- **Checkpointed, idempotent steps.** Each finished step is recorded in
  `steps_completed`. The `erasure_recovery` worker resumes a saga stranded `in_progress`
  or `failed` from its checkpoint. A step waits up to `LOOM_ERASURE_MUTATION_WAIT_S` for
  its mutation, then fails naming it, and the server log names the last failure reason
  ([a mutation that keeps failing](#a-mutation-that-keeps-failing)). A saga still running
  a minute before its call's [write
  deadline](../../architecture/failure-and-recovery.md#the-write-deadline) stops there:
  the call answers `in_progress` and the worker resumes it.
- **Document sources stop before the documents go.** A namespace erasure retires the
  namespace's [document sources](../knowledge.md#document-sources) in
  `knowledge_sources.retire`, its first step, clearing their credentials, then waits for
  each source's sync turn still running (up to 30 seconds in all; a turn still running
  fails the step with `OVERLOADED`, and `erasure_recovery` retries the saga), so no sync
  writes back a document or a mined decision after the later steps erase them.
- **Code links wait for the link worker.** `code_links.delete` takes the code-link
  worker's queue lease, so no pass publishes a cursor it read before the erasure: across
  hosts with Keeper, within one process without it. It waits up to 15 minutes for a pass
  to finish; past that the step fails with `LeaseBusy` and `erasure_recovery` retries it.
- **Deleted, never tombstoned.** Every row in scope is deleted, a tombstoned one too. A
  tombstone would keep the content in its part, in every merge and backup. On a table that
  is wide or holds large rows (`loom.memory`, `loom.documents`, `loom.conversations`,
  `loom.context_blobs`, and the tables of vectors and chunks), and on the large
  `loom.read_receipts` and `loom.memory_exposures`, the delete is a lightweight
  `DELETE FROM`: the rows leave every read at once, and their bytes stay in the part, and in
  every backup taken meanwhile, until a merge rewrites the part or the next [compaction
  pass](#the-compaction-pass) does. Every other table is narrow and takes an
  `ALTER TABLE … DELETE`: its rewrite is cheap, and the bytes leave when it finishes. A user
  erasure finds what the user's memories fed through their keys, so its `loom.memory` rows,
  and the consolidated summaries built from them, are tombstoned first, so no read serves
  them, and deleted in `memory.retire`, after every step that reads those keys. Refusal
  fingerprints are recorded before this content is removed and survive the erasure. An
  erasure an older build completed may have tombstoned its rows instead:
  `loom erasure-re-verify --purge` counts the rows of each one's scope stamped at or before
  its census and, with `--resume`, deletes them
  ([maintenance](../../operations/maintenance.md#erasure)).
- **The history of shared copies** (`loom.shared_versions`, every row written to
  `loom.shared`): a namespace erasure deletes the namespace's rows, and a user erasure
  the rows of every copy promoted from that user's rows, in `shared_versions.delete`,
  the step after the one that retires the copies. The census counts the table. Until
  the erasure finishes, a search at a past record time serves no shared copy of a
  namespace it may reach. An erasure completed by a build without the table leaves the
  rows: `loom erasure-re-verify --completed-since <ISO timestamp>` counts those stamped
  before its census and, with `--resume`, deletes them.
- **Uploaded originals** of knowledge documents: the namespace's rows of
  `loom.document_blobs` are deleted first, and `blob_erased_at` is stamped. A user erasure
  deletes the originals that user uploaded and no other writer's live document shares,
  found through `loom.blob_uploads` (one row per end user's upload, since the document
  version that named an original may have been replaced and merged away) and through their
  documents; then their rows of `loom.blob_uploads` go. The census counts both tables.
  Originals kept in an S3-compatible bucket (`LOOM_DOCUMENT_OBJECT_STORE=s3`) go before
  their rows: a namespace erasure deletes every object of the scope under its prefix and
  the census counts what is left there (`objects.document_originals`). A user erasure
  deletes every object and row of the user's own originals, an object named by a row or
  not, and fails the step if the store kept an object it deleted. It keeps the objects
  another user's upload record locates (an end user's upload records the object it stores
  before storing it) and the rows naming them, so another user's upload of the same bytes
  in flight while the step runs (its object stored, or its row in and its document not
  yet) keeps both. The step reads the rows, then the records, right before it deletes the
  rows, and keeps a row it did not read when that user's record is younger than
  `LOOM_DOCUMENT_BLOB_MIN_AGE_SECONDS`, which outlasts a write. The objects go first, then
  the rows, then what the prefixes still hold that no row names and no other user's record
  locates, so the user's own upload of those bytes whose row the deletion took loses its
  object too, and last any row left naming an object the step deleted. Each batch of
  originals is read again right before it is deleted, so an original that another writer's
  document has named since stays. A row naming an object while no bucket is configured, or
  one outside the configured bucket and prefix, fails the step rather than leaving the
  bytes. On either store, a user erasure deletes the rows in as few mutations as its
  originals and the writes it keeps fit in (each binds as many as one ClickHouse parameter
  carries). Moving originals from ClickHouse to the bucket
  (`loom knowledge migrate-originals`) is fenced by this ledger: it does not move an
  original an unfinished erasure covers, and a move an erasure overtakes ends as that
  erasure decides
  ([where originals are stored](../knowledge.md#where-originals-are-stored)). What a user
  erasure does not cover:
  - Another user's upload whose record, object and row all land between the step's last
    read of the records and its delete of the rows loses its row.
  - Each upload of one original by other users within `LOOM_DOCUMENT_BLOB_MIN_AGE_SECONDS`
    keeps its write's id (32 characters) in the delete of the rows. More than about 1,800
    of them do not fit in one parameter: the step then fails and says so, and a retry goes
    through once those uploads are older.
  - An upload with no record (a service's) loses its object, and its row, if it lands
    after the step, names a deleted object. So does a row of the user's own upload of
    those bytes that lands after the step's last delete, or between its two deletes of
    rows until the second. Such a row is the original's latest, so every document of those
    bytes, another user's included, answers `410 BLOB_GONE` until the bytes are uploaded
    again.
  - The rows of an original merge to the newest: when a newer row of the user's upload, or
    of one with no record, replaces another user's row and the step then deletes it, that
    user's object stays with no row naming it, and their download answers `410 BLOB_GONE`
    until the bytes are uploaded again.
  - While a build that predates the record's location still serves ([rolling
    upgrades](../../architecture/rolling-upgrades.md#the-rules)), its records keep nothing
    and its erasure deletes every object under the prefixes.
  - On the ClickHouse store, where the bytes are the row the step deletes, another writer
    storing the same bytes in the same namespace after the batch's last read can lose
    them.
- **Ingest cancels.** A user erasure deletes the user's ingestion rows, cancels among them.
  A cancel the user asked for on another writer's job that is still pending or processing
  is kept first as a row with no identity (`agent`, `user_id` and `session_id` `'-'`,
  `actor` empty), so that job stays cancelled.
- **Org-wide caches.** `loom.idempotency` (replayed responses) and `loom.embedding_cache`
  (query vectors, never their text) carry the org but no end user, and a namespace only
  on the stored answer of a call addressed by a row's id, which records the namespace
  that held the row. An erasure at either scope deletes all of the org's rows in both
  tables. The cost is cache misses. The census counts `loom.idempotency` org-wide but not `loom.embedding_cache`,
  which any search in the org refills; each replica's process cache of vectors expires
  within `LOOM_EMBEDDING_CACHE_TTL_S`.
- **Mentor profiles.** Each server process keeps an agent's
  [mentor](../namespaces-and-sharing.md#the-mentor) profile for `LOOM_MENTOR_TTL_SECONDS`.
  Beside it the process keeps, under the claims of each token that asked and the host its
  request came in on, the profile as that token is told it (its repository count and its
  `code.*` call counts), for the same time at most.
  A profile holds counts, hint codes and names from the server's configuration, never a
  memory key or a value, so no step clears it, and its counts stay until it is read again.
  `mentor.brief` names a key or a key prefix only from the request ledger, read at each
  brief; a user erasure scrubs the user's rows there to `<erased>`, and the mentor names no
  scrubbed key and does not count scrubbed keys as one key.
  Each process also keeps a session's hint state, filed under the org, namespace, user id
  and session id of its calls and used for six hours from the first of them: the hint
  codes told, how many, and how often each of at most 256 keys was set, counted under a
  digest of the key that only that process can compute. It holds no memory key and no
  value, so no step clears it, and it leaves with its process at the latest.
- **Usage labels.** `loom.memory_usage_events` holds counts by memory id and, on an
  agent's label, the run id and the principal that posted it, as long as its
  [retention](#the-usage-ledger) keeps them. A namespace erasure deletes the namespace's
  events. A user erasure keeps the counts, which the usage totals already
  summed, and sets the principal to `<erased>`, and the run id when it has one, on the
  labels posted under any of the user's spellings, case-folded (names equal under case
  folding are one principal): as a person (`human:<spelling>`), as an end user
  (`human:user:<id>`), or by a service-account token under that spelling
  (`process:<spelling>`), such as a trusted caller acting for the user or a
  `loom mint-token --subject <spelling>` token. Each step
  first takes the [credit retraction](../runs.md#taking-back-a-runs-credit) claim of every
  namespace it rewrites (for a user, each namespace holding one of their labels, read with
  sequential consistency) and renews it until its mutation has settled. A retraction holds
  that claim from its read until its compensating event can no longer land, so none lands
  after the step. A claim still held after 30 seconds, as another erasure's step keeps it
  for as long as its mutation runs, fails the step with `BACKEND_UNAVAILABLE` and releases
  the claims it took first. `erasure_recovery` runs the saga again once its checkpoint is
  5 minutes old. Each claim's holder names its erasure, and the step judges a held claim
  by the holder its last attempt read. Held by another erasure's step, which keeps it for
  at most one mutation wait (`LOOM_ERASURE_MUTATION_WAIT_S`), the attempt is not counted,
  however old the saga, so another erasure's long mutation does not spend the attempts
  budget. Held by a credit retraction, the attempt counts, so steady retraction traffic
  ends the saga abandoned for a person. A run that finds the claim held by another run of
  the same erasure (a resumed copy beside a first run still in its mutation) leaves the
  saga's row to that run and writes nothing, and that resume does not abandon the saga.
  The sweep of sagas past their attempts still can, when the copy checkpointed an
  earlier step at the budget before it stepped aside. A step whose mutation outlives its
  claim (its wait runs out, or it loses the lease) leaves the mutation running, and a
  retraction refuses with `503` until it ends; one that keeps failing ends only once an
  operator fixes its cause or ends it
  ([a mutation that keeps failing](#a-mutation-that-keeps-failing)). A
  user's step rewrites only the namespaces it read, so a label the user posts in another
  one after that read is left alone. The census counts the user's labels across the org,
  so the saga runs the step again, and the rerun claims that namespace and rewrites the
  label.
- **Bot-rule learnings.** A user's words in the learnings queue live only on their rows
  of `loom.learnings_supporters`, which a user erasure deletes. A rule candidate left
  with no supporter is then deleted when pending, or keeps its decision with the rule
  blanked ([extraction](./extraction.md#rules-the-assistant-states-about-itself)). The
  census counts such unsupported candidates across the org, not only the erased user's,
  so a saga can fail on a candidate that another erasure in the org left mid-step; its
  reopened step cleans it.
- **Entity names and identity decisions.** The alias map (`loom.entity_canonical_map`)
  and its blocking keys (`loom.entity_name_keys`) hold names taken from memories; a
  namespace erasure deletes their rows. A user
  erasure's `entity_names.prune` step runs before the user's graph links and memory rows
  go. It reads the names those rows hold and keeps the ones another writer's row or a
  person's identity decision still names. A row of a user whose own erasure will still
  run holds no name, so two users erased at once do not keep the names only they shared.
  It points each mention mapped onto a removed name back at itself, and deletes every map
  row, of any version, that names one, with the name's blocking keys and the one-time
  upgrade pass's entries for it. It then counts those rows and fails while one is left: the census counts
  the map by namespace only, as it counts `entity_edges`, so this check stands in for a
  user count. A mention the user wrote that older storage replaced by its canonical name
  cannot be traced to them and stays; a mention whose only other holder is another
  writer's older row storing its canonical name is removed, and the next write naming it
  maps it again. The identity decisions people make about names (`loom.entity_decisions`)
  outlive a user erasure, so which decisions are in force does not change:
  `entity_decisions.scrub` sets the principal that made or revoked a decision to
  `<erased>` and empties its words, matched by the user's spellings case-folded as for
  usage labels, and the census counts what is left across the org. A namespace erasure
  deletes the namespace's decisions. The one-time identity pass checks the erasure
  ledger before every page it reads and waits while an unfinished erasure may reach the
  namespace; an erasure recorded while a page is in hand can still meet that page's
  writes, which can leave a removed name's blocking keys in `loom.entity_name_keys`
  until a namespace erasure deletes them.

### The federated cascade

Data Loom sent elsewhere is erased in the same saga. The external steps fail closed: a
backend that cannot confirm deletion (5xx, timeout, network drop, a Langfuse health answer
with no version) fails the step, and the worker retries. "Nothing to delete" (zero matching
rows, or a ClickStack table the service does not have) counts as success.

| Backend    | Configured by                                              | Erases                                                                                            |
| ---------- | ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| Langfuse   | `LOOM_LANGFUSE_URL` + `LOOM_LANGFUSE_ADMIN_TOKEN`          | Traces found by `userId` within the org's tag, or by the `org:` + `namespace:` tag pair.          |
| ClickStack | `LOOM_CLICKSTACK_DATABASE`, `LOOM_CLICKSTACK_USER_ID_KEYS` | OTel rows in the same ClickHouse service, matched on the user-id attribute keys or the namespace. |

A ClickStack namespace erasure matches a `loom.namespace` row only when it carries the
erasing org's `loom.org`, so Loom's own op and domain metrics, which carry no org, keep
the namespace label ([ClickStack erasure](../integrations/clickstack.md#erasure)).

An unconfigured backend logs the intent and deletes nothing. Only a `namespace_list`
erasure may pass `external=false`; `user_id` and `namespace` erasures always include the
backends. `LOOM_EXTERNAL_ERASURE_TIMEOUT_S` bounds each call. Setup:
[Langfuse](../integrations/langfuse.md) and [ClickStack](../integrations/clickstack.md).

### The residue census

The last step, `verify.residue`, counts the rows in scope, tombstoned ones too, in every
table the read paths touch. Any row left fails the saga; the terminal row carries
`residue_count`, `residue` (per table), `verified_at` and `census` (every count, below).
A resumed saga re-runs the step that owns any table the last census found rows in, even
if its checkpoint says it finished, and always counts again.

### The receipt

`erasure.status` (and `erasure.request`'s answer) carries the receipt of the latest run's
census. `census` is null when the latest ledger row holds no census that counted every
store: a run in progress, a census that could not run or left a store uncounted, or a row
written by a build that keeps no census. The receipt's fields:

- `census`: every substrate the census counted and its count, zeros included. Keys are table
  names, `pg:<table>` for the Postgres authority, `copy:<table>` for a
  `loom authority migrate` pre-copy while one exists, `objects.document_originals` for the
  document bucket in a namespace scope (and, under the Postgres authority,
  `objects.code_scip_parts` for its compiler-tier upload parts there), and
  `provider_rebuild_copies` summed over a
  provider rebuild's copies, 0 when none exists (counted deployment-wide when a copy has
  no org column). A count is every row of the scope, a tombstoned one too ([the census
  rules](../../architecture/memory-architecture.md#erasure-saga)).
  Each `objects.` count is a first listing page, so it reads as "at least".
- `purge`: true, as every saga deletes its scope's rows; a lightweight delete's bytes stay
  on disk until a merge or the compaction pass removes them (see "Deleted, never tombstoned"
  above). False on a row an older build wrote, whose saga may have tombstoned them.
- `storage_clear_at`: when the rows the saga deleted had left every active ClickHouse part:
  the first time the [compaction pass](#the-compaction-pass) found every table the saga
  deletes rewritten since the saga completed. Null until then, and always null where
  `purge` is false. Backups taken before it may still hold the rows, until they expire.
- The subject is the status's `org`, `scope_type` and `scope_value`; the times are its
  `completed_at`, `verified_at` and `storage_clear_at`.

The receipt is Loom's count. Keep the answer: `erasure.status` serves the ledger row for 89
days after the request, and the `erasure.completed` audit row, which carries the census too,
is written after the completed row on a best-effort basis and kept for
`LOOM_RETENTION_AUDIT_LOG_DAYS`. When the requester got no answer (a saga the recovery
worker finished, one run detached, a call that timed out), read `erasure.status` within 89
days.

#### Sources left without a reader

A user erasure revokes the person's grants and retires no source. When that person was
the last reader of a collection, its sources keep syncing documents nobody can read, and
only a platform admin opens a collection that holds no grant. The status of a `user_id`
erasure therefore carries two fields that are no part of the receipt:

- `sources_without_reader`: the `namespace`, `name` and `kind` of each active source in a
  collection of the org on which, with its parents, no person, group, agent or everyone
  holds an active grant. A service account's grant does not count as a reader, a personal
  collection is never listed, and a restricted collection the caller is not shown
  elsewhere is left out. `[]` means none, and `null` means the list could not be read:
  read the status again.
- `sources_without_reader_truncated`: true when the list is not whole. Loom examines at
  most 1000 sources, in `(namespace, name)` order, and lists at most 100. An empty list
  with this flag says only that none of the sources examined is in such a collection.

The list is the org's state at the read, not a record of what one erasure removed: every
user erasure's status in the org shows the same list, whatever the saga's state, and a
source leaves it when a reader is granted or the source is removed. Loom retires nothing
here. An org admin erases the collection with a `namespace` erasure, or a platform admin
grants a reader. Other scopes answer `[]` and `false`, and a withheld mirror receipt keeps
both fields.

#### Checking an erasure yourself

An operator who holds the org's SQL surface grant with `--namespaces '*'`, or `--all` ([SQL
surface](../../reference/sql-surface.md#access)), can re-count three of the census's keys,
`loom.memory`, `loom.memory_versions` and `loom.conversations`, and check the request ledger
(the fourth statement, below). Bind the erased id and the census time as parameters.
ClickHouse still writes the bound values into `system.query_log`, as it does for the
erasure's own statements (below), so run the check from `clickhouse-client` rather than
through `pg_clickhouse`, whose pushed-down text a Postgres statement log would keep as one
more copy:

```bash
read -r uid  # the erased id, typed at the prompt so it stays out of the shell history
clickhouse-client --param_org='<org>' --param_uid="$uid" --param_at='<verified_at>' \
  --multiquery --query "
SELECT count() FROM loom.sql_v1_memories WHERE org = {org:String}
  AND user_id = {uid:String} AND created_at <= {at:DateTime64(6, 'UTC')};
SELECT count() FROM loom.sql_v1_memory_history WHERE org = {org:String}
  AND user_id = {uid:String} AND created_at <= {at:DateTime64(6, 'UTC')};
SELECT count() FROM loom.sql_v1_conversations WHERE org = {org:String}
  AND user_id = {uid:String} AND ts <= {at:DateTime64(6, 'UTC')};
SELECT count() FROM loom.sql_v1_agent_events WHERE org = {org:String}
  AND user_id = {uid:String} AND ts <= {at:DateTime64(6, 'UTC')};"
```

The `org` filter keeps a grant that covers more than one org (`--all`) to the erasure's org.
Each statement still reads the grant's whole scope before it filters ([what a read
costs](../../reference/sql-surface.md#what-a-read-costs)), so on a large org or an `--all`
grant a statement can stop at the SQL user's caps (`LOOM_CH_ANALYSIS_MAX_ROWS_TO_READ`,
`_MAX_EXECUTION_S`) with an error instead of a count; raise them for the check. For a
namespace scope, pass `--param_ns='<namespace>'` and filter the first three on `namespace =
{ns:String}` instead of `user_id`; for a `namespace_list`, run that once per name in its
`scope_value`'s `namespaces`; the `sql_v1_agent_events` statement is for a user scope only,
since a namespace erasure keeps the namespace's request ledger rows. Each count is 0 after a
completed erasure, with these differences from the census: the views leave out restricted
namespaces, `sql_v1_memories` leaves out rejected and tombstoned rows and
`sql_v1_memory_history` rejected versions (it keeps tombstoned ones), and a summary
consolidated from the user's memories carries another `user_id`, which the census counts and
these queries do not. The request ledger count is a separate check outside the receipt: an
erasure scrubs a user's request ledger rows to `<erased>` rather than deleting them, and the
request ledger's view holds only its window
([`sql_v1_agent_events`](../../reference/sql-surface.md#sql_v1_agent_events)), so it
confirms the scrub only for rows inside it. Every other census key is Loom's count alone.

What the receipt does not cover:

- backups, point-in-time recovery, WAL and standbys of either service;
- copies made outside Loom, such as a table built in an org's own Postgres from the
  [SQL surface](../../reference/sql-surface.md);
- an unrelated row written after the census, outside its erasure scope;
- for a user scope, document originals in the bucket, which the census counts for a
  namespace scope only.

Consent checks fence delayed memory publishers and refuse removed values in later
snapshot restoration. See [memory consent](../../architecture/memory-consent.md) for
the matching rules and the rollout required to enforce them.

The erased id stays where the proof of erasure needs it: in the ledger row (until the
table's TTL drops it, 90 days after the request), in audit, in `loom.erasure_reversals`, and
in the deployment's own logs of the statements that named it (the ClickHouse mutation log;
`system.query_log` for a statement that wrote it; `system.text_log` for one that failed or,
where it takes Debug lines, for any statement; the ClickHouse server's log file at its
default trace level; and Postgres statement logs with `log_statement` or
`log_min_duration_statement` on). The bundled ClickHouse and the Helm chart's dev
ClickHouse keep `system.query_log` and `system.text_log` for 30 days, `system.text_log`
from Information up ([log retention](../../operations/deployment.md#log-retention)).

### The compaction pass

A lightweight delete masks its rows, and a part keeps the masked rows until it is rewritten;
a large, settled part is rarely picked for a merge. The `erasure_reclaim` worker rewrites
them, in both storage modes and on Loom Lite alike. A pass starts
`LOOM_ERASURE_COMPACTION_INTERVAL_HOURS` (24; 12 in the cell overlay) after the start of the
last one. It lists the tables with masked parts, and on each in turn, the fewest masked
bytes first, waits out any mutation running there, runs `ALTER TABLE … APPLY DELETED MASK`
and waits for it; the tables with a mutation running when the pass starts go last. A table
with no masked part when its turn comes gets no statement. A table whose mask fails or is
killed is left masked for the next pass, and the pass goes on to the next table. 90 minutes
into the pass it stops waiting: a table whose mask still runs is left masked, and so is each
table it has not masked yet, which gets its mask at once, behind any mutation running there,
to run after the pass. So a slow mask holds back no other table's rewrite past the pass. A
mask that runs on after the pass is not a failure. Neither is an earlier mask still running
when a table's turn comes, such as one a pass cut by a restart sent, which leaves the table
masked with no mask of its own, unless that mask was sent before the last pass started: it
has then not finished in an interval. A pass cut before the end of its tables starts again
ten minutes later from the tables still masked. On a cluster the pass reads every server's
parts and mutations, and a mask has finished once every server lists it finished: on a
self-hosted replicated cluster, every replica its Replicated database lists, whatever
`LOOM_CH_CLUSTER` names; elsewhere, every server `LOOM_CH_CLUSTER` lists, such as ClickHouse
Cloud's `default`. A server that does not answer, such as one restarting, is asked again
every five seconds; one that still does not answer 90 minutes into the pass leaves its table
masked, as a failed mask does, or fails the whole pass when the read is one the pass opens
with: the cluster, the masked tables and those with a mutation running.

Once it has gone through its tables, the pass stamps `storage_clear_at` on the receipt of
each erasure completed before it started whose rows have left every table the erasure's saga
deletes: a census table of its scope, or another table of one of its steps, such as a
transfer bundle's parts. A table holds none of them once the pass rewrote it, or, for a
table the pass left masked, once a mask created after the erasure completed has finished
there, such as the pass's own mask that ran on after it. Until the next pass, the worker
looks for such a mask every ten minutes on each table the pass left and stamps the receipts
it clears, while `system.mutations` still lists it: it keeps a table's last
`finished_mutations_to_keep` (100 by default) finished mutations. The process that ran the
pass keeps the tables in memory: after it restarts or hands over the workers' lease, the
receipts wait for the next pass, which counts a mask still listed. A mask that finished and
left the list between two looks clears nothing either, and its receipts wait for a later
pass. A stamp that fails is tried again at each look until one succeeds. The receipt of an
org that takes no work (suspended on its cell) waits too. A saga an older build may have
tombstoned (`purge` false) never gets one: its tombstones are live rows, which no rewrite
removes. A backup taken after the stamp holds none of the saga's rows; ClickHouse deletes
the parts the pass replaced after their `old_parts_lifetime` (8 minutes by default). The
pass also removes the rows the retired-version purge masked.

`loom.erasure.compaction_overdue_seconds` reports the seconds past the interval since the
start of the last pass in which no table's mask failed, and `LoomErasureCompactionBehind`
fires past two hours ([alerts](../../operations/alerts.md#loomerasurecompactionbehind)).
Until a pass has gone through its tables, the gauge counts from the worker's first look, so
a pass that never gets through, such as one whose listing a replica refuses, fires it too.

### Abandoned sagas

After 5 attempts the worker marks the request `failed` for good and writes an
`erasure.abandoned` audit row, with `failure_reason` and `steps_completed`. A person must
then escalate. An attempt that found a namespace's credit-retraction claim held by
another erasure's step is not counted; one that found it held by a credit retraction is.
An attempt whose `memory.refusals` drain met a write fence left to expire is not counted
either: that fence expires within one lease TTL, about 142 s at the defaults, and the next
run takes it over. The server log's
`erasure <id> failed at step memory.refusals (transient, will retry, attempt not counted)`
line names the fence and the seconds until it frees.
`loom erasure-re-verify` re-checks terminal sagas; `--resume` re-runs
failed ones from their checkpoint (`--skip-external` for a `namespace_list` saga whose
external step keeps failing). `--completed-since <ISO timestamp>` re-checks the completed
sagas verified since then instead of the failed ones: the erasures a previous build ran
during an upgrade, and any erasure whose census a read receipt landed after. With
`--resume` it deletes only their orphan row links, the read receipts that landed after
their census and the rows of the history of shared copies stamped before it
([maintenance](../../operations/maintenance.md#erasure)). See
[troubleshooting](../../operations/troubleshooting.md).

### A mutation that keeps failing

ClickHouse retries a mutation that fails and keeps it queued. The step waiting on it
fails with `MutationFailed` in the saga's `failure_reason` after three polls in a row
report a failure, and the server log names the mutation and its reason. A poll that
reports a part out of memory (code 241, `MEMORY_LIMIT_EXCEEDED`) is left out of the
three: ClickHouse retries such a part once the server has room, so the step keeps
waiting. Polls that report any failure for 45 seconds in a row fail the step with
`MutationFailed` too. That is under any `erasure_recovery` pass deadline, so the worker
counts the attempt and goes on to the next saga. A step still waiting at
`LOOM_ERASURE_MUTATION_WAIT_S` fails with `MutationStillRunning`, and the server log
names the last failure reason. Each rerun of the saga finds a failing mutation still
queued, waits on it and fails again. While one on `loom.memory_usage_events` is queued,
every [credit retraction](../runs.md#taking-back-a-runs-credit) that is not a dry run
answers `503 BACKEND_UNAVAILABLE`, in every namespace. This read names the mutation and
its cause (`loom` is your `LOOM_CH_DATABASE`):

```sql
SELECT table, mutation_id, latest_fail_reason FROM system.mutations
WHERE database = 'loom' AND NOT is_done AND latest_fail_reason != ''
```

Fix the cause; ClickHouse's next retry finishes the mutation, and the saga's next run
finds nothing left to rewrite. `erasure_recovery` runs the saga again while it has
attempts left, and `loom erasure-re-verify --resume` resumes a saga marked `failed`.

Ending the mutation does not get past a cause left in place: the saga's next run submits
the same statement over the rows it has not rewritten, and a statement that fails on the
table's data fails the same way. Such a saga ends `failed` after its attempts, and a
person escalates, as for any [abandoned saga](#abandoned-sagas). `KILL MUTATION` is for
stopping a mutation that keeps every retraction refused while that is decided:

```sql
KILL MUTATION WHERE database = 'loom' AND table = '<table>' AND mutation_id = '<id>'
```

Resume the saga right after (`loom erasure-re-verify --resume` for one marked `failed`).
Until its next run claims them again, retractions in the namespaces it was rewriting are
unguarded: the failed step has released its claims, and with the mutation gone a
retraction no longer refuses. A retraction, in either form, can then cancel a label
whose compensation the killed mutation already rewrote, and the saga's rerun folds the
label and both compensations into the `<erased>` group at -1, which no retraction
reaches, so the extra cancellation stays.

### Operations

| Op                            | Role                             | Does                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| ----------------------------- | -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `erasure.request`             | writer (admin on the target)     | Run the saga for one scope. `urgency` `normal` or `urgent`; `external`; `reference`, the request's ticket id. A `speaker` scope also takes the preview's `preview_sha256` and the removal request it answers, `report_id` ([below](#erasing-a-persons-words)). A `purge` field is accepted, unused and named in `ignored_args`.                                                                                                                                     |
| `erasure.status`              | viewer                           | One request's state, current step, failure reason and census. A user's erasure answers only an org admin or platform admin of its org, and names the org's [sources left without a reader](#sources-left-without-a-reader). Not listed in the MCP toolsets.                                                                                                                                                                                                         |
| `erasure.list`                | viewer                           | Recent requests (filter by `status`), with `steps_completed_count`, `reversals_count`, `residue_count`, `reference` and a speaker erasure's counts. `person_email` finds the speaker erasures of one person (admins; Loom matches the email's hash).                                                                                                                                                                                                                |
| `erasure.export`              | admin                            | A subject's data as JSON: `memory`, `knowledge`, `conversations` (transcript turns and saved messages), `conversation_threads`, `agent_events`, `audit_log` and, under the Postgres authority, `held_writes` (writes held for a later admission and their verdicts), each capped by `section_limit` (default 10,000; `truncated` when over), and `conversations` also by `LOOM_ERASURE_EXPORT_CONVERSATION_MAX_BYTES` of text. Includes tombstoned rows by default. |
| `erasure.speaker_preview`     | writer (admin on each namespace) | Where one person's words are in meetings and chats, and what could not be checked ([above](#a-persons-words-in-meetings-and-chats)). Changes nothing.                                                                                                                                                                                                                                                                                                               |
| `erasure.suppressions_list`   | admin                            | The words speaker erasures keep out of a namespace's later syncs, one entry per erased person, with what each kept out ([below](#words-kept-out-after-erasures)). `person_email` lists one person's entry.                                                                                                                                                                                                                                                          |
| `erasure.suppressions_remove` | admin                            | Remove one entry, `confirm` equal to its id: later syncs write that person's turns again. Not listed in the MCP toolsets.                                                                                                                                                                                                                                                                                                                                           |

`erasure.status` and `erasure.list` read a ledger row for 89 days, a session erasure's for
6; the table's TTL drops it at 90, a session erasure's at 7. `erasure.export` reads a user
or namespaces, never one session. Field lists:
[operations reference](../../reference/operations.md#erasure).

### Example

```python
from loom import Agent

async with Agent(org="acme", namespace="support", agent="privacy-desk") as admin:
    out = await admin.erasure.request_user_id("u-42", requester="dpo@acme.example")
    print(out["status"], out["residue_count"], out["verified_at"])
    if out["status"] != "completed":
        print(out["failure_reason"], out["residue"])
```

The SDK's `request` does not expose `external`; send it over HTTP:

```bash
curl -sX POST "$LOOM_BASE_URL/v1/erasure.request" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H "Content-Type: application/json" \
  -d '{"org":"acme","scope_type":"namespace_list",
       "scope_value":"[\"bench-a\",\"bench-b\"]",
       "requester":"ops@acme.example","external":false}'
```

### For contributors

A new table that can hold memory content needs a saga step and a census entry (one
`Substrate(...)` in `server/erasure/store/census.py` `_CENSUS`), or a line in
`STEP_ONLY_TABLES` with its reason; a unit test fails otherwise. The saga is
`server/erasure/app/saga.py` (`run_saga`), the backends `server/erasure/app/backends.py`,
the worker `server/erasure/workers/recovery.py`.

### A person's words in meetings and chats

A user or namespace erasure removes whole rows; it never removes one person's turns from
a transcript or a Slack thread other people also spoke in. `erasure.speaker_preview`
lists where one person's words are: an admin names the person by email (the most
precise), Slack member id or the name transcripts show, and Loom answers, per namespace:

- the documents with the person's turns, each with its match basis (`email`, `slack_id`,
  or `name_only`, which can be another person of the same name), the names matched, the
  turns, and whether it is deleted (still restorable) or on legal hold (`H-7`);
- what could not be checked, per source, and why: transcripts without attendee emails or
  participant lists, Meet exports that carry names only, a Slack workspace whose app may
  not read emails or did not answer, and a Google Drive source shared per file, whose
  copies the preview does not search;
- names the person may appear under, with a count and a sample turn;
- titles that name the person, and the decisions that quote them, or name them without
  quoting them, and how many mentions by other speakers there are.

The preview changes nothing; its only write is an audit row that keeps the identifiers
hashed. An admin of one namespace previews it; several namespaces, or every namespace
with meetings or chats (`namespaces: ["*"]`, the first 500 by name), need an org admin.
A `selection` from an earlier answer leaves documents or names out (`[]` leaves a
document out); a document it does not name keeps every name matched in it, so a name
added since is selected wherever it matches. `earlier` and `earlier_revisions` make the
answer say what changed in the sources since. How matching, the bounds and the access rules work:
[speaker erasure](../../architecture/speaker-erasure.md).

**Every action on every surface.**

| Surface    | Preview a person's words                                                             |
| ---------- | ------------------------------------------------------------------------------------ |
| API        | `POST /v1/erasure.speaker_preview`                                                   |
| MCP        | `loom_op`                                                                            |
| Python     | `agent.erasure.speaker_preview(namespaces=[...], emails=[...])`                      |
| TypeScript | `client.call("erasure.speaker_preview", ...)`                                        |
| CLI        | `loom erasure speaker preview --namespace eng --email ana@acme.com --save ana.json`  |
| Dashboard  | Audit log, Erasures, **Erase data**, then **A person's words in meetings and chats** |

The CLI prints what could not be checked first, then one line per document ending with
its `NS/ADDRESS`, name-only matches first; `--skip-document NS/ADDRESS` leaves that
document out of the next preview, and `--save` writes the request and answer to a file
only its owner can read, which `--from-preview` reads back.

#### Erasing a person's words

`erasure.request` with `scope_type` `speaker` erases what a preview answered: the
person's turns and participant entries in each selected document, the titles that name
them (`Meeting · <start> UTC`; Slack keeps its channel names), every older version of
those documents, deleted ones for good (they can no longer be restored), and the
decisions that quote them. It keeps the person's turns out of every later sync, upload,
turn backfill and move into those namespaces. It does not remove their memories,
documents or agent conversations: a user erasure does. Mentions of the person by other
speakers stay.

Build the request from the preview, never by hand: the SDK's
`speaker_request_from_preview` and the dashboard send the namespaces checked, the names
selected per document, the selected turns' hashes and the preview's `preview_sha256`,
which the server checks. A person's words that changed in a selected document since the
preview answer `PRECONDITION_FAILED` `preview_stale`: preview again. The request answers
`in_progress`; follow it with `erasure.status`, which counts the documents rewritten,
turns removed, titles rewritten and kept, decisions deleted, documents found after the
preview, name-only documents not erased and deleted documents purged.

A legal hold wins: a held document keeps the person's turns, searchable, until the hold
is released, and the release erases them; `waiting_on_holds` counts its turns. Decisions
are not held: those that quote the person go at once, even from a held document.

**Answer one person's erasure request.**

1. Preview the person by email in each namespace that may hold them (an org admin can
   preview every namespace), and save it: `loom erasure speaker preview --namespace eng
--email ana@acme.com --save ana.json`.
2. Read what could not be checked. Preview the namespaces left unchecked with
   `--namespace`. For transcripts without a participant list, preview again with the
   names the person appears under (`--from-preview ana.json --speaker-name "Ana R."`):
   only a name finds them there.
3. Leave out the documents that are another person of the same name
   (`--skip-document NS/ADDRESS`), and decide which titles to keep (`--keep-title`).
4. Erase with the request's ticket id, never the person's name or email, as the
   reference: `loom erasure speaker erase --preview-file ana.json --reference PRIV-4411
--confirm erase`. The file, which holds the identifiers in clear, is deleted once the
   erasure started.
5. Follow it with `loom erasure status ID`. Its record is the receipt: the counts, the
   documents a hold keeps and the decisions outside the namespaces this erasure could
   reach, which an org admin's erasure deletes. Find it later by email: `loom erasure list
--email ana@acme.com`.
6. To also remove the person's memories, documents and agent conversations, an org admin
   erases the user (`scope_type` `user_id`).

In the dashboard, the message that the erasure started offers an org admin **Also erase
this user's memories…**, which opens the user erasure with the first email filled in, and
a completed user erasure's **Details** offers **Also erase their words in meetings and
chats…**, with the user id filled in when it is an email. A speaker erasure's **Details**
offers **Preview again** beside the name-only documents it did not erase: the page opens
with the erasure's namespaces, and the identifiers are typed again, since the record holds
only their hashes. An org admin can preview again from any erasure. A namespace admin can
only from an erasure of the namespace they are on: the record tells them to switch to its
namespace, or, for an erasure of several namespaces, that an org admin can preview them
again.

**Started from a removal request.** A participant who asked to remove their words with
`knowledge.reports.request_removal`
([asking to remove](../knowledge.md#asking-to-remove-a-meeting-a-thread-or-your-words))
is answered by a speaker erasure that names the request: `report_id` on
`erasure.request`, `report_id=` on `request_speaker_from_preview`, `--report ID` on
`loom erasure speaker erase`. The request reads taken until the erasure completes with
nothing waiting on a legal hold, then resolved, and the participant reads that their
words are being removed, then that they were, never why it waits. A resolved or dismissed
request, or one in another namespace, is refused with `reason` `report_not_open`. In the
dashboard, the request's **Start a speaker preview** opens this page with the
requester's email filled in, and the erasure it starts names the request. An erasure
started without one is recorded on the request with **Done by a speaker erasure…**.

A `document` exclusion rule's note that names the person is retitled as its document is.

**Meet exports of a mirrored Drive source.** A Google Drive source shared per file keeps
its files in the namespace's mirror, for the people each file is shared with. A speaker
preview names the source and does not search it, and a speaker erasure does not change
those copies; later syncs drop the person's turns. Erasing the namespace, which covers
its mirrors, removes the copies.

| Surface    | Erase a person's words                                                                        |
| ---------- | --------------------------------------------------------------------------------------------- |
| API        | `POST /v1/erasure.request` with `scope_type` `speaker`                                        |
| MCP        | `loom_op`                                                                                     |
| Python     | `agent.erasure.request_speaker_from_preview({"request": ..., "answer": ...}, requester=...)`  |
| TypeScript | `client.call("erasure.request", ...)`                                                         |
| CLI        | `loom erasure speaker erase --preview-file ana.json --confirm erase`                          |
| Dashboard  | Audit log, Erasures, **Erase data**, **A person's words in meetings and chats**, **Continue** |

How the steps, suppression, holds and recovery work:
[speaker erasure](../../architecture/speaker-erasure.md#the-erasure).

#### Words kept out after erasures

A speaker erasure leaves one entry in each namespace it erased: it keeps the person's
turns out of that namespace's later syncs and uploads. `erasure.suppressions_list` lists
a namespace's entries, newest first, to its admins. An entry names the person by counts
only ("a person (1 email, 1 name)"), never an identifier; its id, its erasure, the day it
was written, the reference and the erasure's requester tell two apart. The requester is
shown only to a caller who may read that erasure, and not once its record is past 90
days. Each entry counts the turns it kept out and the documents they were in, each
document once at its largest drop, from the namespace's `speaker.suppressed` audit rows;
drops in a mirrored Drive source's copies are not counted. `person_email` lists only the
entry of the person with that email, matched by the email's hash. A page holds up to 200
entries, and `next_cursor` reads the next: the CLI's last line is the command for the next
page, with its `--cursor`, and the dashboard has **Load more**.

Removing an entry (`erasure.suppressions_remove`, with `confirm` equal to the entry id)
lets later syncs write that person's turns again: a meeting or thread that Zoom, Google
Drive or Slack still has comes back with them when it is synced again, and so does a new
upload. Documents already rewritten stay as they are: Loom keeps no copy of the turns it
removed. A document on legal hold that waits for the erasure is still erased when the
hold is released. A namespace keeps at most 10,000 entries; an erasure past that answers
`suppressions_full`, and removing entries no longer needed makes room.

**Remove an entry.**

1. Find the person's entry by email: `loom erasure suppressions list --namespace eng
--email ana@acme.com`, or **Find by email** under **Words kept out after erasures**.
2. Check its erasure and date: the erasure id opens that erasure's record, and the
   reference is the request's ticket id.
3. Remove it: `loom erasure suppressions remove sx_41a2c9e0b7d1 --namespace eng --confirm
sx_41a2c9e0b7d1`, or **Remove…** and type the entry id. The audit log records the
   removal.

| Surface    | List the words kept out                                | Remove an entry                                                               |
| ---------- | ------------------------------------------------------ | ----------------------------------------------------------------------------- |
| API        | `POST /v1/erasure.suppressions_list`                   | `POST /v1/erasure.suppressions_remove`                                        |
| MCP        | `loom_op`                                              | not listed: a namespace admin removes it on the dashboard or the CLI          |
| Python     | `agent.erasure.suppressions_list(namespace="eng")`     | `agent.erasure.suppressions_remove(namespace="eng", entry_id=ID, confirm=ID)` |
| TypeScript | `client.call("erasure.suppressions_list", ...)`        | `client.call("erasure.suppressions_remove", ...)`                             |
| CLI        | `loom erasure suppressions list --namespace eng`       | `loom erasure suppressions remove ID --namespace eng --confirm ID`            |
| Dashboard  | Audit log, Erasures, **Words kept out after erasures** | **Remove…** on the entry                                                      |

A speaker erasure's **Details** links to the panel (**Words kept out**) when the erasure
reached the selected namespace. How an entry is read and removed: [speaker erasure](../../architecture/speaker-erasure.md#words-kept-out).

## Checking whether a document was deleted

Every document deleted for privacy, by its source's retention, after deletion at its
store, by an exclusion rule, a Slack channel change, the opt-out reaction or an erasure,
leaves one `knowledge.document.removed` audit row, and its purge a
`knowledge.document.purged` row. A removal a legal hold defers leaves
`knowledge.document.deferred` instead. Each names the document by the sha256 of its
address (`address_sha256`), with the cause and the pass id, and the first and last add
the item type, the item time (a meeting's start) and the source's name. No row holds a
title, an address or an upstream id, so the trail outlives the document without keeping
what was removed.

`audit.list` with `document` answers the rows about one document: a namespace admin names
the namespace and gives the document's address, or a Google Drive or Slack link to it.
The server matches each form the value can take (as typed, without its query, a Docs or
Drive link's `/edit` and `/view` forms, a Slack permalink's thread and channel day in
each workspace the namespace's Slack sources read) against the rows' address hashes, and
against the clear addresses of person deletes, moves, restores and source retirements. A
delete by a person, a move, an exclusion from a source and its letting back in, a restore,
the delete a released hold lets run and an erasure that waited for a hold are found the
same way. The answer's `document_sha256s` names the hashes the rows were matched on (null
on a read without `document`), so a client tells which list of an exclusion row names the
document: one call may exclude one document and let another back in. **Check a document**
in the dashboard's audit log and the SDK's `loom audit document` print the newest of them
as one sentence, then each row, newest first. A sentence about a restorable delete ends
with the day its 89-day restore window closes ("restorable until 2027-03-02"), or "no
longer restorable" once it has:

```text
$ loom audit document https://drive.google.com/file/d/1AbC/view?usp=sharing --namespace legal
Deleted for good by the source's retention on 2026-12-03 14:12 UTC, pass p_9f2c41d07a3e.
  2026-12-03 14:12 UTC · Purged · worker:knowledge-document-purge · retention passed · document · 2026-11-04 15:00 UTC
  2026-12-02 02:00 UTC · Deleted for good · worker:knowledge-source-sync · retention passed · document · 2026-11-04 15:00 UTC
```

The command exits 0 when it found a row, 1 when it found none ("No deletion recorded for
this document."), and 2 on an empty value or when the server refused the call. A server a
release behind ignores the field, names it in `ignored_args` and answers every row: the
Python and TypeScript SDKs raise `NotAppliedError` on that page, and both clients say
"This server can't check documents yet." and print no sentence.

A Zoom link cannot be matched. A recording source stores a transcript at its meeting
instance's API address, which no share or join link holds, and the log keeps no meeting
id. A recording source's transcripts are checked by meeting day instead: `audit.list` with
`document_source` and `document_day` (a UTC day, YYYY-MM-DD) answers the rows of each
transcript of that source whose meeting started that day and that was removed or
deferred, at most 100 transcripts, with their purge and release rows. The clients print
one sentence per transcript, headed by its meeting time
(`loom audit document --source board-calls --day 2026-11-04 --namespace legal`, or
**Meeting date** in the dashboard's dialog). A transcript excluded with a restorable copy
leaves no removal row; Source details lists it under **Excluded** with its title.

## Legal holds

A legal hold keeps a namespace's documents from being deleted or moved while a matter is
open. It names a source, whose documents it covers by their `source:<name>` tag, or single
documents by address. A document target, an `if_removed` one and a removed one may also be
a Google Drive or Slack link to a stored document: the hold stores and answers the
document's address, and a link that names no live document, nor one deleted within the
89-day restore window, is refused as `unknown_document`. While a hold covers a document, `knowledge.delete`,
`knowledge.bulk_delete`, `knowledge.move` and `knowledge.source.exclude` answer 423
`LEGAL_HOLD`, and so does a write that would drop its `source:<name>` tag. The document
stays searchable. How it is built, and why a hold refuses a table TTL:
[legal holds](../../architecture/legal-holds.md). An operator leaves
`LOOM_RETENTION_DOCUMENTS_DAYS` and `LOOM_RETENTION_CHUNKS_DAYS` unset while holds are in
use: `place` refuses them, but nothing stops them being set after a hold is placed, and
their table TTL would delete documents the hold keeps.

A namespace admin places a hold once every server runs a release whose deletions and
erasures all skip held documents. Until then `place` answers 503 `OVERLOADED`,
`detail.reason` `holds_not_ready`, and `knowledge.legal_hold.list` reads `placement`
`rolling_out`; a server of a release that cannot place holds answers 409
`PRECONDITION_FAILED`, `detail.reason` `holds_not_in_release`, and `not_in_release`.

| Op                             | Does                                                                                                                                                                               |
| ------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `knowledge.legal_hold.place`   | Place a hold with a `reason` (the matter) and `targets`. `dry_run` answers its coverage and writes nothing.                                                                        |
| `knowledge.legal_hold.update`  | Add or remove targets, or rewrite the matter. `dry_run` answers what the change lets run (`would_run`).                                                                            |
| `knowledge.legal_hold.release` | End the hold. `dry_run` answers `would_run`; a second release answers `released: false`.                                                                                           |
| `knowledge.legal_hold.list`    | The namespace's holds with their coverage, `include_released` for the released ones; `namespaces: ["*"]` for every namespace (an org admin).                                       |
| `knowledge.legal_hold.get`     | One hold by `hold_id` (`H-7`); `documents: true` pages the documents it covers, `waiting_only` those whose deletion or erasure waits, `if_removed` those removing targets lets go. |

Every op needs the admin role on the hold's namespace. A hold's id is `H-<number>`, and
numbers restart in each namespace, so a hold is addressed by its namespace and id.

**On each surface.** MCP lists `place`, `list` and `get`, and hides `update` and
`release`: a release lets deferred deletions run, and a person decides that.

| Surface    | Place, list, read                                                                   | Change, release                                    |
| ---------- | ----------------------------------------------------------------------------------- | -------------------------------------------------- |
| API        | `POST /v1/knowledge.legal_hold.<op>`                                                | the same                                           |
| MCP        | `loom_op`                                                                           | none: a person changes or releases a hold          |
| Python     | `agent.client.knowledge.legal_hold_place(...)`, `legal_hold_list`, `legal_hold_get` | `legal_hold_update`, `legal_hold_release`          |
| TypeScript | `client.call("knowledge.legal_hold.place", ...)`                                    | `client.call("knowledge.legal_hold.release", ...)` |
| CLI        | `loom holds place`, `loom holds list`, `loom holds show`                            | `loom holds update`, `loom holds release`          |
| Dashboard  | Admin, Legal holds                                                                  | the hold's panel, **Release…**                     |

**What waits on a hold.** A background deletion that meets a held document (a sync's
retirement of a document gone from its store, a removed source's documents, an assigned
source's retired copies, a privacy purge) leaves it live and waits on the hold. A hold's
`deferred_deletions` counts what waits by cause, and a source's counts those of its
documents; `get` with `waiting_only` lists the documents, each with its `deferred_cause`
and `also_held_by`, the other holds that keep it. The retired-version purge, the
old-tombstone purge and the original-blob GC leave a held namespace's rows too. A release
or a removed target lets them run: `would_run.deferred_deletions` counts them,
`still_held` counts those another hold keeps. Within 15 minutes the
`knowledge_source_governance` worker starts running them by their cause, up to 1,000 a
namespace every 30 seconds: a retirement deletes a document still as its source wrote it,
restorable for 89 days, and leaves one a person rewrote during the hold; a cause with no
rule to run it keeps waiting
([the release leg](../../architecture/legal-holds.md#the-release-leg)).

**Confirming a change.** When something waits on the hold, a dry run of `update` or
`release` answers `would_run.preview_sha256`, and the change applies only with `confirm`
set to the hold id and `preview_sha256` set to that hash. Without them it answers
`CONFIRM_REQUIRED`; when what would run changed since the preview, it answers 409
`PRECONDITION_FAILED`, `detail.reason` `preview_stale`, and the caller previews again. When
nothing waits, the change applies at once.

**Listing every namespace.** `list` with `namespaces: ["*"]` leaves out restricted
namespaces and collections the caller is not a member of, and answers `partial: true`
when it did.

**Who sees it.** `knowledge.get`, `knowledge.list`, `knowledge.source.list` and
`knowledge.source.inspect` answer `on_hold` and `hold_ids` (and a source's
`documents_on_hold`) to a namespace admin only. A writer's refused delete says a namespace
admin preserves the document, and nothing more.

```bash
loom holds list --namespace legal
loom holds show H-7 --namespace legal --documents
loom holds show H-7 --namespace legal --waiting
loom holds release H-7 --namespace legal --dry-run
```

**Erasures.** An erasure, of a namespace or of a user, skips every document a hold
covers and completes; its census leaves out what the holds keep. `erasure.status` and
`erasure.list` answer a namespace admin `held_skipped`, the documents it skipped, and
`waiting_on_holds`, per hold the documents not erased yet (`hold_id: null` once their
hold is released and the release leg has not erased them yet); `holds_partial: true` says
the scope reaches namespaces whose holds the caller may not read, and that both count only
the others. A hold's `waiting_erasures`, and a document's `waiting_erasure` in `get`, name
the erasures waiting on it; a release's `would_run.erasures` names those it lets finish.
Once no hold keeps a document, the `knowledge_source_governance` worker runs the rest of
its erasure for it within 15 minutes, and the erasure's `waiting_on_holds` empties. While
a hold may still be skipped by an older server during an upgrade, an `erasure.request`
whose scope holds a held document answers 503 `OVERLOADED`; a hold Loom cannot read
answers 503 `HOLDS_UNREADABLE`, with nothing recorded. An original no document names stays
in a held namespace through the erasure, and leaves with the first original-blob GC after
the last hold is released ([erasures and legal holds](../../architecture/legal-holds.md#erasures-and-legal-holds)).

**Removing a namespace.** A namespace with an active hold is not removed:
`namespace.delete`, `collection.delete` and `code.repo.remove` answer 423 `LEGAL_HOLD`
naming the holds. A hold placed while `code.repo.remove` runs keeps the namespace and its
held documents (`namespace_under_legal_hold: true`); `tracker.source.remove` retires the
other namespaces and names the held ones in `namespaces_under_legal_hold`.

A hold outlives its namespace's erasure; see
[erasure and a hold](../../architecture/legal-holds.md#erasure-and-a-hold).

## Prune what is never read

`memory.health` (viewer) reports how many live rows nobody has read. A row is
`silent` when it has no recall credit and no served read in the last
`silent_after_days` (default 30, from 1 to 3650). `silent_share` is `silent` divided
by `live`. `silent_older` counts the silent rows older than that window.
`recalled_ever` and `used_ever` are separate: a reported use does not clear `silent`.
`top_recalled` lists up to `top_k` keys (default 10) with the most recall credit. It
does not list the silent keys.

From a terminal, `loom memory health --namespace <ns>` prints the report, with
`--window-days <n>` for `silent_after_days`, and `--json` prints the whole answer.

A namespace whose rows had never been recalled or served answered `live` 9,
`recalled_ever` 0, `used_ever` 0, `silent` 9, `silent_older` 0, `silent_share` 1.0
and `top_recalled` `[]`.

Name the candidates with `memory.list`. Each entry has `recall_count`. A row at 0
has no recall credit. A served read that did not grant recall credit is not on that
field; the health count is the one that includes it. Which reads count is in
[cost and usage](../observability/cost-and-usage.md).

Remove a row with `memory.delete`. To keep the text but lower its rank after a
deadline, set `ttl_seconds` and `on_expire` `demote` on `memory.set`, or change only
the expiry with `memory.touch`. The sweep and the three endings are in
[writer-set expiry](#writer-set-expiry). A fact that should leave search on a date,
while a key read still returns it, uses `valid_to`. See
[short-lived facts](./writing.md#short-lived-facts).

`memory.outcome` (`outcome` `used`, `positive` or `negative`) and `run.complete`
`memories_used` record that a run relied on a row. That updates `used_ever` once the
totals catch up. It does not take the row out of `silent`.

## Limits

- **Not a compliance guarantee.** The saga, census and audit hashes are engineering
  primitives; whether they meet an obligation is your call.
- **An erasure is slow.** Each step waits for a mutation; budget minutes on a large scope.
  The TypeScript and Python SDKs wait up to 300 seconds for the first answer unless the
  caller set a timeout; poll `erasure.status` after that.
- **Writes the erasure may reach wait for it.** Until it completes or is abandoned, a
  memory write to an erased namespace answers a retryable 503; during a user erasure, so
  does every memory write in the org ([memory consent](../../architecture/memory-consent.md)).
- **There is no `org` scope.** Erase an org's namespaces with `namespace_list`.
- **Table TTLs cannot be restored from.** Use writer-set expiry with `on_expire` when an
  end of life should be reversible.
- **Backups are outside the saga**; see
  [backup and recovery](../../operations/backup-and-recovery.md).
- **The analytics export bucket is outside the saga.** Its files hold hashed org, namespace
  and agent names and usage counts, never memory content; see
  [hashed names](../../operations/analytics-export.md#hashed-names).

## Related

- [History and provenance](./history-and-provenance.md): `memory.history`, `memory.redact`.
- [Writing memory](./writing.md): `ttl_seconds`, `valid_to`, `on_expire` on a write.
- [Runs](../runs.md): `retain` on `run.complete`.
