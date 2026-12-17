---
description: Inspect state-changing operations and use row hashes and sealed hourly checkpoints to detect edits or deletions in the audit log.
seo:
  title: Tamper-evident audit log for agent memory
---

# Audit log

Audit rows, the `audit_verifier` worker and the checkpoint chain are on by default.

Loom writes one row to `loom.audit_log` for each operation that changes state in a way
someone may have to account for, plus some events the server raises itself. The goal is
to make tampering detectable. Each row carries a SHA-256 of its own content, and a worker
seals closed hourly windows into a hash chain. A ClickHouse administrator can still edit
the table; the next verifier pass shows the edit or deletion. This is an engineering
primitive, not a compliance certification.

![The dashboard's Audit log: saved memories, a deleted memory, a namespace join and a grant, newest first](../../assets/screenshots/audit-log.webp)

## What leaves an audit row

| Source                                                                        | `event_type`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | `subject` holds                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| ----------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Any operation declared `audit=True`                                           | the op name (`memory.delete`, `grants.create`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | the op's `audit_subject` when it declares one (no credential, or a hash for text an erasure must reach), else its validated input with every non-naming text value hashed, as JSON                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `memory.set` (point writes)                                                   | `memory.set`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | key, memory id, `content_sha256`, `source_class`, verdict, `pinned`. Never the value                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `memory.update`, `memory.update_by_id`                                        | the op name                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | key, memory id, `content_sha256`, `source_class`, version, and the conflict check's verdict before post-write marking (`duplicate` for a version written as one, empty when the revised row is not embedded: a type that is not, or a `high` value). Never the value                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `memory.bulk_set`                                                             | `memory.bulk_set`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | one hash-only row per write                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Every revision committed under Postgres                                       | `memory.revision`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | key, memory id, version, `content_sha256`, `source_class`, status, `pinned`, tombstoned, and as actor the token's principal, else the pipeline stage's, else `-` in a request and `process:loom` for Loom's own jobs. Stored with the revision, so not fail-open: retried until it lands or is parked ([storage authority](../../architecture/storage-authority.md#audit))                                                                                                                                                                                                                                                                                                                               |
| `memory.import`                                                               | `memory.bulk_set` for the facts it writes; `memory.import` for the category links it writes                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | the bulk write's hash-only row; for the links, `count` and `category_links` (key and category name). Never the text                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| A read of a `high` row, or of evidence held as `high`                         | `memory.sensitive_read` (from `memory.get`, `memory.get_by_id`, `memory.bulk_get`, `memory.history`, `memory.evidence`, `namespace.snapshot`, `erasure.export`, and `memory.export_evidence` with `include_high`)                                                                                                                                                                                                                                                                                                                                                                                                                                                | key and memory id (`memory.history` and `erasure.export` add the version); for released evidence, its kind, session, chunk index and linked keys; for a conversation turn `erasure.export` serves, its agent, thread id and message id; for a thread, its agent and thread id                                                                                                                                                                                                                                                                                                                                                                                                                            |
| An admitted request to a restricted namespace                                 | `namespace.restricted_access` (from an op naming it, an op addressed by the id of a row it holds, of those [tokens and grants](../../guides/tokens-and-grants.md#restricted-namespaces-classificationrestricted) lists, a code read of a repository whose trunk it is (`code.why`, `code.catch_up`, `code.draft_targets`), `code.draft_doc` into it, `extraction_policy.get` of its rules (transport `op` for the org's admin), an admin's `namespace.register` of it, `admin.users` naming it (transport `op`), the document download and upload, an inbox watch, `admin/claim_release`, `admin/namespace.adopt`, the delegated token mints and the MCP primer) | `op`, `transport`, the caller's `token_id` and `roles` (and `wielded_roles`, the roles the checks counted, when the token holds a `platform_admin` it does not wield); for a mint, `granted_to`, the new token's subject                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| Loom retiring memories on its own                                             | `memory.auto_supersede`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | `reason`, `count` and `retired`: up to 200 retired rows (id, key, agent, user and session, the row and key each retired behind, the judge's label, `judge_verdict`, `judge_confidence`, `judge_model` and `judge_prompt_version` for a conflict-resolver retirement, and `unconfirmed` (`"true"`) when the re-read could not confirm the retirement). Never the value. More rows split across several events                                                                                                                                                                                                                                                                                             |
| A retirement Loom refused for standing                                        | `memory.auto_supersede_refused`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | `reason` (`lower_standing_successor`), `path` (the retirement reason it would have recorded), `count` and `kept`: up to 200 rows left live (id, key, agent, user and session, and the row and key each would have retired behind). Never the value. More rows split across several events                                                                                                                                                                                                                                                                                                                                                                                                                |
| A replacement flagging the rows that restate the value it replaced            | `memory.restates_flagged`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | the replacing row's id, key and `content_sha256`, the replaced value's `retired_sha256`, `count`, and `flagged`: each row flagged (id, key, agent, user and session, its `value_sha256`, `was_conflicted`, and the `version` and `conflict_with` the flag wrote), and `already`: rows flagged against it before. Never a value                                                                                                                                                                                                                                                                                                                                                                           |
| `memory.copy_rule.run`                                                        | `memory.copy_rule.run`; `memory.copy_to` for each proposal a run writes                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | the rule id, `revision`, `conditions_sha256`, the source namespace, `dry_run`, the counts, `pending`, `reasons` and `truncated`; a run adds `applied_rows`, one entry a proposal written (the source's key, the copy's id and the `content_sha256` copied). The `memory.copy_to` row holds the source and copy ids, `proposed` and `copy_rule` (`<rule_id>@<revision>`). Never the value. A reader without the viewer role on the rule's source namespace gets the run row without `matched`, `would_apply`, `noop`, `refused`, `already_copied`, `truncated` and `reasons`, and with `source_counts: "withheld"` ([who reads a run's record](../../architecture/copy-rules.md#who-reads-a-runs-record)) |
| `memory.restore` of a superseded row                                          | `memory.unsupersede`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | key, memory id, `superseded_by`, the restored `content_sha256` and `version`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| A `grants.revoke` row taken under another spelling, or one of several         | `grants.revoke`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | `namespace`, the stored `subject`, `named` (the subject the call named), and `landed` (`"unknown"`) when the row's insert raised. Beside the op's own row, which holds the input                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `skill.delete`                                                                | `skill.delete`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | `name`, `revision` (0 for the whole skill), `deleted_revisions`, and `published_revision` and `published_content_sha256` when the delete took the served revision away. Never the text. Written before the delete and not fail-open: a delete whose row cannot be written answers 503 and deletes nothing                                                                                                                                                                                                                                                                                                                                                                                                |
| `skill.decide` that changes a skill                                           | `skill.decide`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | `name`, `revision`, `content_sha256`, `decision` (`publish`, `reject` or `archive`), the revision's `author` and `contributors`, and the note as `note_sha256` and `note_chars`. Never the text or the note. Written before the decision and not fail-open: a decision whose row cannot be written answers 503 and decides nothing. A decision the skill is already in writes no row                                                                                                                                                                                                                                                                                                                     |
| A `knowledge.suites.publish` that turns a suite's requirement on or lowers it | `knowledge.suites.requirement`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | `suite`, `revision_before`, `revision`, `required_before`, `required`, the `keys_removed`, `prefixes_removed`, `addresses_removed` and `address_prefixes_removed`, and `cases_removed`, a count. Written when a publish turns the requirement on or off, or removes a key, a prefix, a document address, an address prefix or a case from a required suite. Written before the revision and not fail-open: a publish whose row cannot be written answers 503 and publishes nothing                                                                                                                                                                                                                       |
| The server itself                                                             | `budget.violated`, `ratelimit.exceeded`, `worker.failed`, `audit.tamper_detected`, …                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | what the event is about                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |

The **Audit** column of the generated [operations reference](../../reference/operations.md)
lists the ops the transport audits (the `audit` flag on each `Operation`); the memory writes in
the table above write their own row and carry no mark there. No read op is declared
`audit=True`; a read of a `high` row writes `memory.sensitive_read` (above). `audit.list` is
`audit=False`: reading the trail adds only the restricted-access row for a restricted namespace.

The transport writes the row after the handler succeeds (`emit_op_audit` in
`server/transport/_common.py`, for HTTP and MCP), and the answer does not wait for the row
to land: a ClickHouse server answers the insert once the row is in its async insert queue
and writes it with the next flush, within about `ch_batched_insert_wait_max_ms` (50 ms by
default), and Loom Lite writes the row in a task after the answer. A read of the trail right
after the call can miss the row for that long. The write is **fail-open**: a failed insert
is logged, [counted](#limits-and-failure-modes) and loses the row; the operation still
succeeds. `skill.delete` and `skill.decide` are declared `audit=False` and write their row
themselves, before their first write to the skill (`audit.emit_strict`): the delete of
reviewed text, and the decision that serves a text to a namespace's readers, are never
without their record. `knowledge.suites.publish` writes `knowledge.suites.requirement` the
same way, before the revision, beside the row the transport writes after it: a
[required suite](../regression-suites.md#require-passing-results) is never turned on or
lowered without its record. A build a release behind writes no such row: a publish it serves
after a rollback is recorded by its `knowledge.suites.publish` row alone
([rule 102](../../architecture/rolling-upgrades.md#the-rules)).

For an `audit=True` op the subject is its `audit_subject` when it declares one, else the
validated input as `audit.input_subject` shapes it. Fields that name what the call acted
on or who acted (the identity fields, the principals `subject`, `actor`, `grantee`,
`owner_email`, `requester`, `approver` and `decision_maker`, `version`, and names ending
in an id, key, URI, name, org, agent, namespace or `_by` suffix) and fields typed as a
number, a boolean, a date or time, a Literal or an Enum stay as sent; a field whose name
marks a credential (`audit.is_credential` in `server/observability/audit.py`) is hashed
whatever its suffix. A field holding one nested model follows the same rule, and a list of
models is hashed whole. The principals and the `_by` fields kept as sent are personal data
that an erasure does not remove from `loom.audit_log`. Every other value (a memory value,
a decision's reasoning, a reason, a record's fields, the rows of a restored snapshot) is
stored as `{"sha256", "chars"}`, its SHA-256 and length (the hash a memory's
`content_sha256` would carry, so a moved value's matches it), since erasure does not reach
`loom.audit_log`. Three rows a handler writes itself store text in that shape under the
field's name: `memory.cross_promote`'s and `memory.copy_to`'s `rationale`,
`memory.proposal_accept`'s, `memory.proposal_reject`'s and `memory.proposal_reopen`'s
`reason` (a `memory.proposal_reject` row the owner's policy writes records the policy's
mode and thresholds instead; a `memory.proposal_accept` row of a key a regression suite
covers also holds `checks`, the suite, its revision and the state the acceptance read,
and one of a session memory its writer kept, `self_review: true`), and
`triple.follows_row_supersession`'s `closed`, whose actor is the writing principal or
`process:loom`. A hash of a short value can be recovered by guessing; the rule keeps long
text out of the trail, not every word. An op whose input carries a credential (a tracker
source's password, a repository's access token) declares an `audit_subject` that leaves it
out. Grant `loom.audit_log` like the data it describes.

## The row

`loom.audit_log` is a `MergeTree` partitioned by month and ordered by
`(org, namespace, event_type, ts)`, with a bloom-filter index on `request_id`.

| Column                                       | Meaning                                                                                                                                                                                           |
| -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ts`                                         | UTC, millisecond precision                                                                                                                                                                        |
| `event_type`                                 | op name or server event                                                                                                                                                                           |
| `org`, `namespace`                           | the tenant the gate authorized                                                                                                                                                                    |
| `actor`                                      | the token's subject (`anonymous` when auth is off); a memory write's own row (`memory.set`, `memory.bulk_set`, `memory.update`, `memory.update_by_id`) names it `kind:subject`, `-` with no token |
| `subject`                                    | JSON text; the caller decides whether to parse it                                                                                                                                                 |
| `request_id`                                 | joins to `loom.agent_events` and the `X-Request-Id` response header                                                                                                                               |
| `row_hash`                                   | SHA-256 over the canonical row                                                                                                                                                                    |
| `build_commit`, `instance`, `instance_label` | which build and process wrote the row                                                                                                                                                             |
| `consumer`                                   | the client the request spoke for                                                                                                                                                                  |
| `token_id`                                   | the credential that made the request (its `jti`, else a token hash prefix)                                                                                                                        |

The hash covers `ts`, `event_type`, `org`, `namespace`, `actor`, `subject` and
`request_id` as sorted-key ASCII JSON (`_canonical` in `server/observability/audit.py`).
The build, instance, consumer and token stamps are outside the hash, so adding a stamp
column does not invalidate old rows.

`audit.list`, `erasure.export` and `namespace.snapshot` return an `erasure.failed` or
`erasure.abandoned` row's subject with its failure reason cut to the step and the error's
kind, so a hash recomputed from those rows can differ from the stored one.
`dev/verify_audit_chain.py` checks the stored rows.

## Per-row hashes and checkpoints

Several server replicas write concurrently, so a row-to-row hash chain would fork. Each
row carries its own hash instead, and writes need no coordination. A per-row hash catches
a **modified** row but not a deleted one; the checkpoint chain covers deletions (the
design is in [security architecture](../../architecture/security.md)):

1. When a window of `LOOM_AUDIT_CHECKPOINT_WINDOW_SECONDS` (1 h) has been closed for
   `LOOM_AUDIT_CHECKPOINT_GRACE_SECONDS` (10 min), the `audit_verifier` worker seals it in
   `loom.audit_checkpoints`: the row count, a SHA-256 over the sorted row hashes, and a
   `checkpoint_hash` that includes the previous checkpoint's hash.
2. Every pass recounts the last `LOOM_AUDIT_CHECKPOINT_VERIFY_WINDOWS` (24) sealed windows
   and re-checks the links.

One worker seals, so the chain has a single writer and the request path pays nothing. A
deletion shows only after its window is sealed, and only while the window is recounted.

A recount is classified by `classify` in `server/insights/domain/audit_checkpoints.py`:

| Finding        | Means                                                                               | Tampering?              |
| -------------- | ----------------------------------------------------------------------------------- | ----------------------- |
| `deletion`     | fewer rows than sealed                                                              | yes                     |
| `modification` | same count, different digest                                                        | yes                     |
| `chain`        | a checkpoint's own hash does not recompute, or it does not point at its predecessor | yes                     |
| `late_insert`  | more rows than sealed: a backfill or a very late async insert                       | not by itself; reported |

An empty window is sealed too, with the digest of the empty string, so a row inserted
into it later is a mismatch.

## The verifier worker

`audit_verifier` (`server/insights/workers/audit_verifier.py`) runs every
`LOOM_AUDIT_VERIFIER_INTERVAL_SECONDS` (one hour) on the process holding the workers
lease, and every `LOOM_AUDIT_VERIFIER_BEHIND_INTERVAL_SECONDS` (one minute) while closed
windows wait to be verified. It re-hashes every row once its window has closed, the same
windows the checkpoints seal. A window is closed once it ended
`LOOM_AUDIT_CHECKPOINT_GRACE_SECONDS` ago and, under the Postgres authority, before the
oldest audit row Postgres still owes ClickHouse, so a row published late is verified with
its window.

Each pass:

1. Reads its progress, the newest `audit.verify_progress` row under org `-`: the
   watermark (every closed window before it is verified), the windows queued for a
   re-scan, and the span in progress with the key of the last row verified in it.
2. Recounts and seals windows as below, at most once per
   `LOOM_AUDIT_VERIFIER_INTERVAL_SECONDS`. A recount with more rows than the verifier
   hashed in that window queues the window again. An error here is logged as a partial
   failure and never blocks the walk.
3. Walks the oldest closed windows to verify in spans of up to
   `LOOM_AUDIT_VERIFY_SPAN_WINDOWS` (24) contiguous windows, each span one read in
   sort-key order across every org, 10,000 rows a page. It stops at
   `LOOM_AUDIT_VERIFY_MAX_ROWS_PER_PASS` (500,000) rows or half its deadline and the next
   pass resumes where it stopped.
4. Writes **one** `audit.tamper_detected` row for breaks not reported before
   (`subject.break_keys`, each row break naming its org), so a break is reported once.
   The walk stops at the row of the 1,000th row break, and the next pass goes on from
   there. Then it writes its progress. When the tamper row cannot be written, it writes no
   progress, and the next pass finds the break again.

Every read of a pass runs with `select_sequential_consistency = 1`, so a replica that has
not fetched an acknowledged part does not answer it. A row Postgres publishes after its
window closed, such as a parked row retried by hand or a row `loom reconcile` publishes
again after a ClickHouse restore, keeps the time of its first commit: before inserting
it, the publisher queues its window (`audit.verify_requeue`), so it is verified although
the watermark passed it.

The pass outcome (`rows_checked`, `breaks`, `windows_sealed`, `windows_verified`,
`windows_closed`, `checkpoint_breaks`, `new_breaks`, `behind`) is recorded in
`loom.worker_status` like every worker's, with `lag_seconds`, `pending_windows` and
`windows_closed` kept on a private pass too; see [workers](../../reference/workers.md).

### Verify lag

`loom.audit.verify_lag_seconds` is the time since the start of the oldest window the
verifier has yet to verify. Every process reads it from the progress row, so it keeps
growing when the process running the verifier stalls or none runs it. Above four hours
for 30 minutes it fires `LoomAuditVerifyBehind`; the runbook is in
[monitoring](../../operations/monitoring.md#audit-verifier-behind).

### Checkpoint lag

`loom.audit.checkpoint_lag_windows` counts the one-hour windows between the newest sealed
`window_end` and now. It is read from `loom.audit_checkpoints` directly, so it reports even
when the sealer is down.

| Reading               | Means                                                                            |
| --------------------- | -------------------------------------------------------------------------------- |
| 0 or 1                | healthy: the chain trails by the grace period                                    |
| rising steadily       | the sealer is stalled: the worker is disabled, failing, or not holding the lease |
| falling               | a backfill after a stall; each pass seals at most 48 windows                     |
| 0 with no checkpoints | nothing has ever been sealed (the gauge reads 0 on an empty table)               |

See [telemetry](./telemetry.md#backlogs-and-process-state) for the rest of the catalog.

## Reading the trail

`audit.list` pages the caller's rows newest first with an opaque keyset cursor. A page never ends
inside one write: the rows one request wrote in the same millisecond come on one page, so
a page can hold more than `limit` rows. A `memory.copy_rule.run` row's counts of the rule's
source namespace are answered only to a caller who reads that namespace; `erasure.export`
answers the same way, and the audit tail of `namespace.snapshot` withholds them for every
caller. A `code.repo_group.set` or `code.repo_group.delete` row names only the members
`code.repos` lists to the caller and counts the others in `hidden_members`
([repository groups](../../architecture/repository-groups.md#audit)).

| Field        | Meaning                                                              |
| ------------ | -------------------------------------------------------------------- |
| `org`        | required                                                             |
| `namespace`  | one namespace the caller can read (else an empty page); omit for all |
| `event_type` | exact match                                                          |
| `actor`      | 1 to 20 exact actors; a row of any of them matches                   |
| `since`      | rows with `ts >= since`                                              |
| `limit`      | 1–500, default 50                                                    |
| `cursor`     | `next_cursor` from the previous page; pass the filters again with it |
| `fields`     | project the output rows to these fields                              |

`actor` narrows the rows the caller already reads and widens nothing: with it, naming a
namespace you cannot read still returns an empty page. A principal has two spellings
in the log, the token's subject on the row of an audited op and `human:<subject>` or
`process:<subject>` on a memory write's own row, so a read of everything one principal
did names both. A server that does not know the field serves the page unfiltered and
names `actor` in `ignored_args`.

The op needs `viewer` and scopes itself. A named namespace passes the same gate as a read of
it; naming one you cannot read returns an empty page, not a 403. With no `namespace`, an org
admin of the org, on its own sign-in or with a token that claims `*`, reads the org except
the restricted namespaces and collections it cannot read, and a platform admin reads the
org except the restricted namespaces it cannot read, whatever its claim (a dashboard
session names only the person's own namespaces). Any other caller, an org admin's
third-party client session or delegated token included, reads the namespaces its token or
grants reach. A token scoped to namespaces (a bot's, or one minted
with `--namespace-role`) never reads the org as a whole. With no `namespace` it reads the
namespaces its token names that the gate admits at viewer, and its subject's grants add
none. Naming a namespace its token does not name returns the empty page, except a
repository, which it reads as any read of a repository does: one the org reads, or one its
subject holds a viewer grant on. An event that belongs to no namespace, such as
`auth.machine_token`, is filed under `-`, which is no namespace a token names: a token
scoped to namespaces reads no such row, and a call that names `-` names no namespace.

```bash
curl -s "$LOOM_BASE_URL/v1/audit.list" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org": "acme", "namespace": "support", "event_type": "memory.delete", "limit": 100}'
```

```python
from loom import Agent

async with Agent(org="acme", namespace="support", agent="auditor") as admin:
    page = await admin.audit.list(event_type="memory.delete", limit=100)
    while page.get("next_cursor"):
        page = await admin.audit.list(
            event_type="memory.delete", cursor=page["next_cursor"], limit=100
        )
```

The admin drawer's **Audit log** view reads the same op. It hides server events
(`budget.violated`, `ratelimit.exceeded`, `worker.failed`) behind a toggle and shows the
erasure roll-up beside the list.

To follow one request across the ledger and the audit trail:

```sql
SELECT ts, event_type, actor, subject FROM loom.audit_log WHERE request_id = '<id>';
SELECT * FROM loom.agent_events WHERE request_id = '<id>';
```

### Verifying offline

`dev/verify_audit_chain.py` recomputes every row hash in a window with the worker's
`row_matches_hash`. Exit 0 = all pass, 1 = mismatch, 2 = could not verify. A mismatch is
named by partition, `ts`, `request_id` and stored hash, never by actor, subject or
namespace.

```bash
python dev/verify_audit_chain.py --org acme --ts-since <YYYY-MM-DD> --json
```

## Erasure and the audit log

An erasure keeps the audit trail, including its own audit row; the residue census does not
require `loom.audit_log` to be empty. For a `user_id` scope the export matches `subject` by
substring, since the table has no `user_id` column. See
[retention and erasure](../memory/retention-and-erasure.md).

## Settings

| Setting                                   | Default | Effect                                                                  |
| ----------------------------------------- | ------- | ----------------------------------------------------------------------- |
| `LOOM_AUDIT_VERIFIER_ENABLED`             | `true`  | runs the verifier worker                                                |
| `LOOM_AUDIT_VERIFIER_INTERVAL_SECONDS`    | `3600`  | pass cadence                                                            |
| `LOOM_AUDIT_CHECKPOINT_WINDOW_SECONDS`    | `3600`  | window length                                                           |
| `LOOM_AUDIT_CHECKPOINT_GRACE_SECONDS`     | `600`   | how long a window must be closed before it is sealed                    |
| `LOOM_AUDIT_CHECKPOINT_VERIFY_WINDOWS`    | `24`    | sealed windows recounted each pass                                      |
| `LOOM_AUDIT_CHECKPOINT_MAX_SEAL_PER_PASS` | `48`    | cap on windows sealed per pass                                          |
| `LOOM_BUDGET_VIOLATION_AUDIT_INTERVAL_S`  | `60`    | at most one `budget.violated` row per op per interval (after the burst) |
| `LOOM_BUDGET_VIOLATION_AUDIT_BURST`       | `5`     | violations per window that still write their own row                    |

All settings are in the [configuration reference](../../reference/configuration.md).

## Limits and failure modes

- **Fail-open writes.** A failed audit insert loses the row and never fails the operation,
  except a `memory.restore` that undoes a retirement and a `namespace.restore`, which depend
  on their record. A row is inserted as its work runs: an op's row is in ClickHouse's async
  insert queue before its response, a detached erasure's is inserted as each step runs. A
  crash loses only the rows of work still in flight (on Loom Lite, also an op's row not yet
  written; with `LOOM_RESTRICTED_AUDIT_INLINE=false`, also a restricted-access row written
  after its answer), and a ClickHouse server that crashes loses the op rows still in its
  queue. Under the Postgres authority a memory write's audit row is durable in Postgres
  before the write answers ([audit](../../architecture/storage-authority.md#audit)).
- **A fail-open write that raised is counted.** Each process counts the rows of its
  fail-open writes whose insert raised since it started, in total and by event type:
  `GET /v1/health?include=events` reports them under `events.audit` (`dropped`,
  `by_event_type`), and the `loom.audit.dropped` counter carries the same numbers by
  `event_type` ([telemetry](./telemetry.md#backlogs-and-process-state)). While the count
  is above 0 the process lists the problem `audit_writes_dropped` (`warn`) in the
  `problems` of `/v1/health`, with the total and up to five event types, so the dashboard
  banner and `loom doctor --client` show it
  ([problem codes](../../operations/monitoring.md#v1health)). The count is the
  answering process's own, starts at 0 on a restart and names no org, namespace or actor.
  The verifier cannot report a row that was not inserted: no hash and no sealed count
  disagrees. The count is an upper bound on the rows missing from `loom.audit_log`, but for
  an op's row whose flush failed after ClickHouse queued it, which ClickHouse records in
  `system.asynchronous_insert_log`. A write that raised after it was sent (one cut at its
  write deadline, or one whose reply was lost) is counted though its row may be stored. A
  counted write is not repeated, except a `memory.auto_supersede` record: it is owed to the
  projection repair, which writes it later
  ([automatic retirements](../memory/conflicts-and-refusal.md#automatic-retirements)), so
  that event type's count is of failed attempts, the repair's included.
- **Detection, not prevention.** Anyone with write access to the ClickHouse table can
  alter it. The verifier shows the change; it cannot undo it.
- **Each row is hashed once.** The per-row check verifies each row once its window has
  closed, and again only when its window is queued (a recount above the rows it hashed, a
  row Postgres published late); the checkpoint recount covers the last 24 sealed windows.
  An edit made after both is not re-examined by the worker. Run
  `dev/verify_audit_chain.py` over the older partitions.
- **A late insert is not tampering.** A backfill into an old window is reported as
  `late_insert`.
- **No TTL by default.** Audit rows expire only under a retention window:
  `LOOM_RETENTION_AUDIT_LOG_DAYS` above 0 for the whole table, or a namespace's
  `retention_days` for that namespace's rows
  ([configured retention](../memory/retention-and-erasure.md#configured-retention)).

## Related

- [Telemetry](./telemetry.md): the ledger, metrics and query attribution.
- [Cost and usage](./cost-and-usage.md).
- [Security architecture](../../architecture/security.md).
- [History and provenance](../memory/history-and-provenance.md): the per-memory version
  history, which is a different mechanism.
