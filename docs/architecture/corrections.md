# Corrections

A correction is the record of one investigation of doubtful shared knowledge: what a host
was asked to look at, the revision of each input it read, under whose identity and within
which limits. A host, an agent or a client program, opens one with
`knowledge.corrections.open` and reads it with `knowledge.corrections.get`. A host that
stopped opens the same inputs again and gets the same record back.
The host records each stage of its work with `knowledge.corrections.checkpoint` and ends
the correction with a result through `knowledge.corrections.close`. A correction that
found something wrong ends with a [change plan](#change-plans): the rows to change, what
each would say and the evidence for it.
`knowledge.corrections.list` lists a namespace's corrections with the stopped ones
marked, `knowledge.corrections.cancel` ends an open one, or rejects a plan, with a
reason, and `knowledge.corrections.apply` accepts a plan.

A correction changes no memory and no document, and neither does its plan. A plan is
published when an independent admin [accepts it](#accepting-a-plan): each item is then an
ordinary memory write of that reviewer, which names the correction as its reason. It is
not a
[knowledge report](knowledge-reports.md) either: a report is one person's statement that
something is wrong, and a correction is the work that looks into reports, facts and
documents.

```mermaid
flowchart LR
    H["host"] -->|"knowledge.corrections.open"| C["loom.corrections"]
    H -->|"the same inputs again"| C
    H -->|"knowledge.corrections.checkpoint, close"| C
    C -->|"knowledge.corrections.get, list"| H
    C -->|"knowledge.corrections.get, list"| A["admins of the namespace"]
    H -->|"knowledge.corrections.cancel"| C
    A -->|"knowledge.corrections.cancel"| C
```

## References

Every input is a reference, `<kind>:<identifier>`. Nothing a reference points at is
copied: the record keeps the reference, the revision read and, where the kind has one,
the content hash.

| Reference               | Read under the caller's token as                                                              | Revision kept           | Hash kept                                   |
| ----------------------- | --------------------------------------------------------------------------------------------- | ----------------------- | ------------------------------------------- |
| `report:<report_id>`    | the knowledge report, for its filer or an admin of the namespace                              | the report's `version`  | none                                        |
| `memory:<memory_id>`    | the row `memory.get_by_id` would serve the caller, in this namespace                          | the row's `version`     | the `content_sha256` that op serves         |
| `document:<source URI>` | the namespace's own document at that address                                                  | the document's revision | the `content_sha256` `knowledge.get` serves |
| `gap:<id>`              | a gap of the namespace's latest gap build, for an admin, while `knowledge.gaps.list` shows it | 0                       | none                                        |
| `run:<id>`              | one of the namespace's runs                                                                   | 0                       | none                                        |
| `reflection:<id>`       | the reflection memory at that key under the correction's identity tuple                       | the row's `version`     | its `content_sha256`                        |

An identifier is at most 512 characters; a memory's is its id, a report's at most 64
characters, and a document's is its address whole, colons included. A per-reader copy of
a connected source is not a reference and reads as absent.

## Opening and resuming

`knowledge.corrections.open` takes 1 to 10 inputs, none twice, the identity tuple the
correction is stored under (`agent`, `user_id`, `session_id`), `limits` and an optional
`run_id`. The caller needs the writer role on the namespace and must be able to read every
input now. An input that is absent and one the caller may not read refuse the open with
the same 422: `reason: "input_not_found"` and the input's `index`.

The id is `cor-`, 20 hexadecimal characters, a dash and the attempt in two digits. The 20
characters are a hash of the org, the namespace, the opener and the sorted inputs, so the
same opener naming the same inputs in any order reaches the same corrections. A repeat of
the open returns the newest attempt as it is stored, with `resumed: true`, while that
attempt is `open` or its plan still waits for review or is applied in part. It keeps the
revisions read at the first open and ignores the repeat's `limits` and `run_id`. A retry of an open whose
answer was lost is such a repeat. Once the newest attempt is finished, the next open
creates the next attempt, up to 20; a twenty-first is refused with 409
`PRECONDITION_FAILED` and `reason: "attempts_exhausted"`.

The opener is the token's principal. On a single-user server that only its own machine
reaches ([the one user](security.md#the-one-user)), a call without a token opens for the
one user: as `human:you` over HTTP from this machine, and as the user's agent,
`process:you`, over MCP or from anywhere else. Any other server without sign-in has no
token that names a caller, so it opens no correction: the open answers 422 with
`reason: "signed_out"`.

The curator's scheduled pass opens corrections as the opener `process:curator`, each on
a report and the fact it names
([prepared corrections](curator.md#prepared-corrections)). It calls the functions behind
the ops, with an idle limit of 900 s and a spend limit of 1 USD, or what the curator's
share of the namespace's daily cost cap leaves when that is less. Each stage stores the
cost the server metered, and the close submits a plan of one `revise` item. A token whose
principal is spelled as a pipeline's actor opens no correction: the open answers it 422
with `reason: "signed_out"`, as it answers a call no token names. It reads as no opener,
so the namespace's admins are the readers of such a correction, and its plan is checked,
reviewed and accepted as any other plan is.

## Who reads a correction

The opener and the namespace's admins read a correction. Anyone else gets
`{"found": false}`, the answer for an id that does not exist. The opener reads each
input and each reference a stage inspected as it was stored. For any other reader each
reference is read again under that reader's token, and one the reader cannot read now is
served with its `kind`, and a stage's with its `state`, alone: `ref` empty, `revision` 0
and `sha256` empty. A stage's `outputs` are served as the host gave them to every reader
of the correction: Loom reads none of them, so one says nothing about whether a record
exists. A token narrowed to one user's rows reaches no op of the family.

`revision_text` carries `revision` as a decimal string: a memory version is above 2^53,
which a JavaScript number rounds.

## Stages

`knowledge.corrections.checkpoint` stores one stage of an open correction. Only the
opener calls it: a caller who may not read the correction gets 404
`RESOURCE_NOT_FOUND`, the answer for an id that does not exist, and an admin of the
namespace who did not open it gets 403 `AUTH_INSUFFICIENT`. The call is not audited: the
stage is its own record.

| Field       | Holds                                                                                                             |
| ----------- | ----------------------------------------------------------------------------------------------------------------- |
| `stage`     | a name unique in the correction: 1 to 64 letters, digits, `.`, `_`, `:` and `-`                                   |
| `outcome`   | `completed`, `skipped` or `failed`                                                                                |
| `reason`    | at most 500 characters once trimmed, required for `skipped` and `failed`, screened as a cancel's reason is        |
| `inspected` | references the stage read, none twice, each read under the caller's token                                         |
| `external`  | sources the host read under its own credentials: `label`, `address` and `state`                                   |
| `outputs`   | at most 10 references to what the stage produced, stored as given and never read                                  |
| `cost`      | `usd` (0 to 1000), `input_tokens`, `output_tokens` and `model` (at most 128 characters); each defaults to 0 or '' |

A body that breaks a bound is refused with 422 `VALIDATION_FAILED` and nothing is stored.

An inspected reference has the form of an input. A document may also name the revision
the host read, `document:<source URI>@<revision>`: when the text after `document:` ends
in `@` and 1 to 20 digits, those digits are the revision and the rest is the address. An
address that itself ends that way is written with its revision.

Each inspected reference is stored as `ref`, `kind`, `revision`, `sha256` and a `state`:

| `state`      | Means                                                                                                 | Revision and hash kept            |
| ------------ | ----------------------------------------------------------------------------------------------------- | --------------------------------- |
| `read`       | the caller read the record                                                                            | those the open keeps for the kind |
| `missing`    | no run or document is there                                                                           | none                              |
| `unreadable` | nothing was read for the caller: the record is absent or not the caller's to read, or its read failed | none                              |

`missing` and `unreadable` are the explicit gaps of the correction. `missing` is said
only for a run and a document, which every reader of the namespace reads, so it tells
the caller nothing they could not read; a per-reader copy of a connected source reads as
`missing` too. A report, a memory row, a reflection and a gap have readers of their own,
and telling an absent one from one the caller may not read would confirm that the record
exists, so both are `unreadable`. A read that fails is `unreadable`, never `read`.

A document named at a revision keeps that revision. Loom reads a document at its head
only: the hash is the head's when the head is that revision and empty when the head has
moved on, and a revision above the head's is `missing`.

An external source is a `label` (1 to 200 characters, screened), an optional `address`
(at most 500 characters) and a `state`: `read`, `unavailable` or `no_access`. The address
is kept as scheme, host, port and path: userinfo, query and fragment are dropped before
anything is stored, and an address with no scheme and host is refused with 422 and
`reason: "address_form"`. Loom reads no external source and does not check that its
address answers: each is served with `verified: false`.

Under the correction's claim the stored row is judged in this order:

| The correction                                                                   | The call                                                             |
| -------------------------------------------------------------------------------- | -------------------------------------------------------------------- |
| holds a stage of that name with the same content                                 | answers the stored correction and writes nothing, whatever its state |
| holds a stage of that name with other content                                    | is refused with 409 `PRECONDITION_FAILED`, `reason: "stage_differs"` |
| is not `open`                                                                    | is refused with 409, `reason: "state"` and `state`                   |
| holds `limits.max_stages` stages                                                 | is refused with 422, `reason: "stages_exhausted"`                    |
| would cite more than `limits.max_refs` inspected references and external sources | is refused with 422, `reason: "refs_exhausted"`                      |

The content compared is the outcome, the reason, the inspected references as sent, the
external sources with their stored addresses, the outputs and the cost as sent. A retry
of a checkpoint whose answer was lost is therefore answered without a second write, and
its cost is counted once. Two checkpoints of different stages sent at the same moment
both land: the second waits for the claim and is appended to the row the first wrote.

The answer is the correction. `knowledge.corrections.get` serves `stages` in the order
they were stored, each with `stage`, `outcome`, `reason`, `inspected`, `external`,
`outputs`, `cost` and `at`, the time it was stored.

### Cost and the spend limit

The server adds `source` to a stage's `cost`: `reported` for every stage the op stores,
because Loom did not measure it, and `metered` for a stage a server job stores after
making the model call itself. No request field sets it. `cost_usd` is the sum of the
stages' `cost.usd`.

When `cost_usd` is above `limits.max_usd`, the version that stores the stage also closes
the correction: `state` `closed`, `result` `budget_exhausted` and the reason "Reported
spend is above the limit of this correction; open the next attempt with a limit." Spend
up to the limit itself keeps the correction open: a sum that differs from the limit only
by the rounding of binary fractions, as three stages of 0.1 against 0.3 do, is at the
limit. The limit defaults to 0, so a correction opened without `max_usd` closes at the
first stage that reports spend: model-backed work is opt-in by setting the bound.
Recording a correction calls no model, and Loom adds none to any write or read.

### `changed_since`

Every input and every inspected reference is served with `changed_since`: whether the
record has another revision now than the one kept, read under the reader's token.

| `changed_since` | Means                                                                                                                                 |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| `false`         | the record is at the revision kept                                                                                                    |
| `true`          | the record was written again, or it is a run or a document that is gone                                                               |
| `null`          | the reference was stored `missing` or `unreadable`, or it is a report, a memory row, a reflection or a gap the reader cannot read now |

A revision moves on every write of a record, including one that leaves its text as it
was, such as a rechunk of a document or a pin of a fact. `true` therefore says that the
record was written again; compare the content to learn whether it differs.

A memory row's revision is read from the store its read by id reads: Postgres under the
Postgres memory authority, ClickHouse otherwise. A stage and a later reader of the
correction therefore compare versions from the same store.

A read issues one statement for the correction, one for all its reports, one for all its
memory rows and one for all its documents, and one read for each run, gap and reflection,
with at most 8 reads open at a time.

## Results

`knowledge.corrections.close` ends an open correction with a `result` and a `reason` of
1 to 500 characters, screened as a cancel's is. Only the opener calls it, with the
answers a checkpoint gives anyone else. The call is not audited.

| `result`               | Means                                    |
| ---------------------- | ---------------------------------------- |
| `no_correction_needed` | the investigation found nothing to fix   |
| `evidence_unavailable` | the evidence needed could not be read    |
| `budget_exhausted`     | the work or the spend allowed ran out    |
| `awaiting_review`      | the investigation proposes a change plan |

`awaiting_review` takes `plan`, and `plan` goes with no other result: either without the
other is refused with 422 `VALIDATION_FAILED`.

| The correction is               | The call                                                                           |
| ------------------------------- | ---------------------------------------------------------------------------------- |
| `open`                          | writes the next version: `state` `closed`, the result and the reason               |
| `closed` with the same `result` | answers the stored correction and writes nothing, whatever its reason              |
| `closed` with another `result`  | is refused with 409 `PRECONDITION_FAILED`, `reason: "state"`, `state` and `result` |
| `cancelled`                     | is refused with 409, `reason: "state"` and `state`                                 |

A close that carries a plan is the same result only when the plan is the stored one: the
same item names, actions, targets, values, `conflicting`, `supports` and `resolves`, and
for each item the same set of cited namespace, address and revision. A repeat of it
answers the stored correction with the stored `plan_sha256`, so a host whose reply was
lost sends the call again. Any other plan is another result.

A result is final: a closed correction takes no stage and no second result. A correction
closed without a plan takes no cancel, and the next open of its inputs is a new attempt.
A correction whose plan awaits review or is applied in part is still its opener's: the
next open of the same inputs returns it, with `resumed: true`, the same `correction_id`
and the same `plan_sha256`.

## Change plans

A plan is 1 to 10 items. Each item changes one memory row, one definition or one
procedure, and names the evidence for the change. A plan may mix the three kinds. The
plan is stored with the result in one version, and nothing in it is served to
a search, a context pack or a recall: it is a record for the opener and the namespace's
admins until a reviewer decides it.

| Field         | Holds                                                                                                                                                |
| ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `item`        | the item's name, unique in the plan: 1 to 64 letters, digits, `_`, `.` and `-`, starting with a letter or a digit                                    |
| `action`      | `revise`, a new version of a memory row; `add`, a row under a key that holds none; `procedure`, a revision of a procedure's graph                    |
| `target`      | `revise`: `memory_id`, `version` (an integer or its decimal text) and `content_sha256`, as `memory.get` or `memory.get_by_id` served them            |
|               | `add`: `memory_key`, and `memory_type` (default `semantic`), `agent`, `user_id` and `session_id` (each default `-`); `agent: "*"` is refused         |
|               | `procedure`: the procedure's `memory_key`, `agent`, `user_id` and `session_id` (each default `-`), and `graph_digest`                                |
| `value`       | the proposed content, as `memory.set` takes `value`; for a `procedure` the proposed graph, as `procedure.revise` takes `graph`                       |
| `citations`   | quotes from documents, each a reference and the quoted words, as [`knowledge.citations.check`](../features/knowledge.md#checking-a-quote) takes them |
| `conflicting` | up to 10 [references](#references) to what contradicts the change; a document may be named at a revision, `document:<source URI>@<revision>`         |
| `supports`    | up to 10 references to what supports it, in the same form                                                                                            |
| `resolves`    | up to 10 ids of the knowledge reports the change resolves; a plan names at most 10 distinct reports                                                  |

The plan cites at most 50 quotes in all, in at most 4 namespaces with the correction's
own counted, and keeps at most 16 KiB of references. Past a bound the call is refused
with 422 and `reason` `too_many_citations`, `too_many_namespaces` or
`references_too_large`. Two items that name the same row, the same key to add or the
same procedure are refused with `reason: "duplicate_target"`.

A definition and a procedure are each served in their own way, so an item for one is
published through that record's own path and held to its rules:

- **A definition item** is a `revise` of a row of type `definition`, or an `add` with
  `memory_type: "definition"`. It names the namespace-wide row the shared layer governs:
  `agent`, `user_id` and `session_id` all `-`, under a key that begins `definition/` and
  is longer than that prefix. Any other definition item, and a row of another type
  under `definition/`, is 422 `VALIDATION_FAILED` with `reason: "definition_scope"`: an
  agent's own definition row is not what the namespace is served.
- **A procedure item** has `action: "procedure"`. `graph_digest` is the digest of the
  graph the procedure serves, 16 hex characters: the item was written against that
  graph. `procedure.revise` answers it as `digest`; for a procedure that was never
  revised, a submission with another digest is refused 409 `target_changed` and names
  it as `current_digest`. A row of type `procedural` named by a `revise` or an `add` is
  422 `type_not_supported`.

### Checks at submission

The checks run under the author's token, in this order. The first one that fails refuses
the call, names the item in `item`, and stores nothing: the correction stays `open`.

1. **The target.** A `revise` reads the row as `memory.get_by_id` reads it, in the
   correction's namespace. A row that does not exist, is in another namespace or is not
   the author's to read is one answer: 409 `PRECONDITION_FAILED`,
   `reason: "target_not_found"`. A row at another version or hash is 409
   `target_changed`, and a proposal that awaits review 409 `target_not_served`. An `add`
   whose key holds a row under that identity is 409 `key_holds_row`. A `revise` whose
   value is what the row holds is 422 `no_change`. A `procedure` item reads the
   procedure with sequential consistency. A key that holds no procedure, or one the
   author cannot read, is 409 `target_not_found`. A procedure that serves a graph of
   another digest is 409 `target_changed` with `current_digest`. The proposed graph is
   held to the rules of `procedure.revise`: a graph they refuse is 422 with their text,
   the graph the procedure serves is 422 `no_change`, and a topology the procedure's
   evaluation rejected is 422 `rejected_topology` with the `revision` that rejected it.
   An accept never forces a rejected topology. A value that reads as a credential, a card or identity number or a stated PIN, and a
   `revise` of a row whose sensitivity is `high`, are 422 `sensitive_text`: a plan's
   value is served on each read of the correction with no audit of a sensitive read.
2. **Shared documents.** An item whose target is in the namespace-wide scope (`user_id`
   and `session_id` both `-`) is read by every reader of the namespace, so it cites only
   the namespace's own shared documents. A citation of another namespace's document, or
   of a document written for one user, is 422 `citation_not_shared` with its `index`.
3. **The citations.** One quote check covers every citation of the plan. A quote found
   in the cited revision is kept as a token. A quote that is not in the cited revision
   is counted and not kept. A citation the check could not compare is 422
   `citation_unchecked` with the check's reason in `check_reason` (`superseded`,
   `missing`, `unreadable`, `too_large`, `revision_not_recorded`, `quote_too_short`,
   `over_budget` or `kind_not_checked`) and its `index` in the item: the author has just
   read the document and can fix the citation.
4. **Support.** Every supporting and conflicting reference is read under the author's
   token. One that does not exist and one the author cannot read are one answer: 422
   `reference_not_found` with `field` and `index`. An item then needs a quote that was
   found, or a report among its `supports`; without either it is 422 `unsupported`.
5. **Reports to resolve.** Each `resolves` entry is a report among the correction's
   inputs or the item's `supports`, and the plan holds the item that fixes it. A report
   on a memory row is fixed by the `revise` item of the plan that revises that row, or
   the `procedure` item that revises that procedure: the report's identity tuple and
   `target_key` are that row's or that procedure's. A report with no target is fixed by
   an `add` item that lists it and writes a row for the whole namespace (`user_id` and
   `session_id` both `-`), the first such item in plan order: the report record names a
   memory row only where every reader of the namespace is served it, so an `add` in a
   user's scope fixes none. A report on a document, on another row, and one the author
   cannot read, is 422 `report_not_resolved_by_plan` with `item` and the entry's
   `index`. A plan names at most 10 distinct reports; more is 422 `too_many_reports`,
   refused before any read.
6. **The write.** Each item is judged by a dry run of the `memory.set` it would become. A
   `revise` writes under the row's identity, key and type with the row's own tags,
   entities, confidence, `char_limit`, pin and validity, on the condition that the row
   still holds the named content; an `add` writes only where the key holds no row. A
   refusal of the write (the blacklist, a lock, a value over the row's `char_limit`)
   refuses the plan with the write's own status and code. A text another key already
   states is 409 `already_stated` with that key, and a pinned row that holds or is close
   to the value is 409 `PINNED_CONFLICT`. The dry run writes nothing, and it is judged as
   the write of the person who will accept the plan: in a namespace whose
   [review rule](security.md#the-review-rule) is on, a service account's plan is not
   refused for revising a fact. A `procedure`
   item's dry run is the write a revision makes: the procedure's value with the proposed
   graph and its steps, under the row's hash, so the blacklist and the sensitivity gate
   judge the graph's texts before the plan is stored.
7. **A definition's promotion.** A definition item then passes the refusals its
   promotion makes before it writes: a value that is not a JSON object with a non-empty
   string `term` and an optional list of string `aliases` is 422 `VALIDATION_FAILED`; a
   namespace at its ceiling of shared definitions is 409 `DEFINITION_CEILING`; a term or
   an alias another shared definition holds is 409 `DEFINITION_NAME_TAKEN`; a value that
   reads as medium or high sensitivity is 422 `SENSITIVE_DEFINITION_REFUSED`.

A run, a reflection, a gap, a memory and a document among the `supports` are recorded
and never suffice: each is a hypothesis about what is wrong, not evidence of what is
right. A report is a person's statement, and a found quote is the cited document's own
words. A plan whose every quote missed is stored when it rests on a report.

### What is stored

The row keeps each item with its target as the server read it (the row's id, version,
hash, key, type and identity tuple), the proposed value, the three lists, and in place of
the citations one reference per cited document revision:
`{kind, namespace, key, version, sha256, doc_sha256, recheck, missed}`. `recheck` holds
the token of each quote that was found and `missed` counts the ones that were not. No
quoted text and no document text is stored, so erasing a document leaves none of it in a
plan.

`plan_sha256` is the SHA-256, in hex, of the UTF-8 bytes of the stored plan: the items
in their order as JSON with sorted keys and no spaces. It is what a reviewer approves.
`plan_state` is `awaiting_review`, `plan_items` the number of items and `applied_items` 0.

### What a reader is served

`knowledge.corrections.get` serves `plan`, `plan_sha256`, `plan_state`, `plan_items`,
`applied_items` and the [`outcomes`](#outcomes) of an accept. Everything below is
computed under the reader's token on each read and never stored.

| Field                             | Holds                                                                                                                                             |
| --------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| `item`, `action`, `target`        | as stored; `target.version_text` is the version as a decimal string                                                                               |
| `proposed`, `redacted`            | the item's value; `null` with `redacted: true` once the version it published was [redacted](#redacting-a-published-version)                       |
| `proposed_steps`                  | `procedure`: the steps a revision to the proposed graph serves, in order; empty for any other item                                                |
| `existing`                        | the row's `value`, `version`, `version_text` and `content_sha256` now; `null` for an `add` and for a reader who cannot read the row               |
|                                   | `procedure`: the `graph` the procedure serves now, its `revision`, its `digest` and its `steps`                                                   |
| `target_changed`                  | `revise`: whether the row is no longer at the item's version and hash; `add`: whether the key now holds a row; `null` when the row cannot be read |
|                                   | `procedure`: whether the procedure serves a graph of another digest than the item's `graph_digest`                                                |
| `citations`                       | one entry per kept token, then one per missed quote                                                                                               |
| `verdict_counts`, `reason_counts` | the item's citations by verdict, always the three verdicts, and by reason                                                                         |
| `note`                            | what the verdicts mean, the quote check's fixed text                                                                                              |
| `supports`, `conflicting`         | `{ref, kind, readable}` each; `ref` is `null` for a record the reader cannot read now                                                             |
| `resolves`                        | the report ids                                                                                                                                    |
| `readers`                         | `namespace` when the target's `user_id` and `session_id` are both `-`, else `user`                                                                |
| `affects`                         | a list of one `{kind: "memory", memory_id, memory_key, version_text}`; the id and version are empty for an `add`                                  |
|                                   | a definition item adds `{kind: "shared_definition", memory_key}`; a `procedure` item holds one `{kind: "procedure", memory_key, revision}`        |

A citation entry is `{namespace, key, version, verdict, reason, passage, quote_spans}`.
One quote check answers every stored token of the plan; the close that stores a plan
answers from the check it made at submission. `found` means the quoted words
are in the cited text, on whole words; it does not mean they support the change. A
document edited since reads `unchecked` with `superseded`. `passage` is the document's
text from up to 240 characters before the quote to up to 240 after it, cut back to a
word boundary at each end, in the form quotes are compared in, and `quote_spans` is the
quote's `[start, end]` in code points of it. Both are set only on a `found` entry: the
passage is cut from the text that verdict was reached on. A missed quote reads
`not_in_cited_revision`.

A document is named only when the reader's check read it: every kept token of that
revision reads `found`, `not_in_cited_revision`, or `unchecked` as `superseded` or
`too_large`. Otherwise `namespace`, `key` and `version` are `null`, so a reader who
cannot read a cited document gets a verdict and a reason and no address, revision or
hash. A revision none of whose quotes was found kept no token: no check reads it for the
reader, and its missed quotes name no document to anyone. No entry carries a token or a
hash.

A correction opened on a report about a document ends with a plan that resolves nothing,
or with `no_correction_needed` and the document named as a gap in a stage: a plan
changes memory rows, definitions and procedures, and a report is resolved only by a
`revise` of the row, or a `procedure` item on the procedure, it is about, or, with no
target, by an `add` for the whole namespace. A report on a document is resolved through
[the report's own op](knowledge-reports.md#maintainers-actions).

## Accepting a plan

`knowledge.corrections.apply` publishes a plan. It takes `correction_id` and
`approved_sha256`, the `plan_sha256` the reviewer read, so a reviewer approves exactly
that text. Each item becomes a memory write of the reviewer's own, a definition item
also its promotion, and a procedure item a revision of the procedure
([definition and procedure items](#definition-and-procedure-items)); the correction
itself writes no memory. The op is not served over MCP: a session that read a plan does not
publish it. It is called over HTTP, through an SDK, with `loom corrections accept`, or from
the dashboard's Review queue ([the Review queue](../features/dashboard.md#the-review-queue)).

### Who accepts

The rule of a [memory proposal](../features/memory/writing.md#proposals) applies, in
this order. A caller who fails it gets 403 `AUTH_INSUFFICIENT` with `reason`:

| `reason`          | The caller                                                       |
| ----------------- | ---------------------------------------------------------------- |
| `signed_out`      | carries no token that names a principal                          |
| `service_account` | is a service account, not a person                               |
| `role`            | does not administer the namespace                                |
| `actor`           | prepared the plan                                                |
| `filer`           | filed a report that an item with no kept citation token rests on |

`knowledge.corrections.get` serves the same answer before the call: `actions` names
`apply` only for a caller who passes the rule while the plan is `awaiting_review` or
`partly_applied`. Otherwise `action_reasons.apply` is the reason above, or `state` for a
plan that takes no decision.

On a single-user server only its own machine reaches, the one user accepts over HTTP
from this machine, as `human:you`, with no admin role read and with `actor` and `filer`
waived: one person has no second person to be independent of, so the plan's opener, the
filers of its reports and a report that cannot be read do not refuse it. Every other
step below applies, and each audit row of the accept (the op's own, a definition's
promotion and a report's resolution) says `single_user: true`
([the one user](security.md#the-one-user)).

### The order of an accept

1. **The fleet and the reviewer.** The fleet gate of every correction write, then the
   rule above.
2. **The plan.** The correction is read in the request's namespace; one that is not
   there answers 404 `RESOURCE_NOT_FOUND`. A plan that is `rejected`, `stale` or
   `applied`, and a correction with no plan, answer 409 `PRECONDITION_FAILED` with
   `reason: "state"`, `state`, `plan_state` and the stored `outcomes`, and write nothing.
   A hash that is not the plan's answers 409 with `reason: "plan_sha256"` and
   `current_sha256`.
3. **The claim.** Everything below runs under the correction's claim, held for at most
   120 seconds after a wait of at most 5. A claim that stays held answers 503
   `OVERLOADED`; send the same call again. The correction is read again under the claim
   and step 2 repeats. Under the Postgres authority each version the accept stores
   replaces the head only while it is still at the version the accept read, so an
   accept whose claim expired while another change landed stores nothing and is cut off
   as below.
4. **The resume read.** For every item without an `applied` outcome, the head at the
   item's key is read with sequential consistency. A served head under exactly the
   item's `agent`, `user_id` and `session_id` that carries the item's trace and the hash
   of the item's value is this plan's own write: the item is recorded `applied` with
   that head's `memory_id`, `version` and `content_sha256`. A definition item is
   recorded only when the shared layer also holds that content; when it does not, the
   promotion is made here and its outcome recorded
   ([after a stop](#definition-and-procedure-items)). A procedure item is recorded when
   the procedure serves the item's graph.
5. **The recheck** of the items still to publish, all of it before any of their writes.
   A `revise` needs its row at the item's `version` and `content_sha256`; an `add` needs
   its key free under the item's identity; a `procedure` needs the procedure serving the
   graph of the item's `graph_digest`. One quote check covers the plan's stored tokens
   under the reviewer's token, and each token of an item still to publish must read
   `found`.
6. **The writes**, one item at a time in plan order, each stored with its outcome
   before the next begins.
7. **The reports** the plan resolves, each resolved on what its item published or held
   open with a reason, and their lines stored in one row version
   ([reports](#reports)).

| The recheck finds                                                                              | The call                                                                                                            |
| ---------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| a citation the reviewer's check could not read                                                 | answers 403 `AUTH_INSUFFICIENT`, `reason: "citation_unreadable"` and `item`; the plan is as the resume read left it |
| a check that ran out of budget (`over_budget`)                                                 | answers 503 `OVERLOADED`; the plan is as the resume read left it                                                    |
| a moved target, or a citation that reads `superseded`, `missing`, `too_large` or was not found | stores the plan `stale` and answers 409 `PRECONDITION_FAILED`, `reason: "stale"`                                    |

The 403 names the item and never the document, so a reviewer who can read the document
accepts the plan. The 409 carries `plan_state: "stale"` and `items`, each
`{item, reason}` with `target_changed`, `key_holds_row`, `target_not_found` for a
procedure that is gone, or the check's reason
(`not_in_cited_revision` for a quote that is no longer in the cited revision).

A stale plan is final: each item's text was written against a revision that is no
longer the one served, so the host opens the next attempt. The accept stays available
while a target or a source has changed, and is what stores `stale`, so every surface
gives the same state for the same call.

### The published row

An item is published through the ordinary `memory.set`, with every check of that write:

| On the row              | Holds                                                                                               |
| ----------------------- | --------------------------------------------------------------------------------------------------- |
| identity, key and type  | the target row's, or the ones an `add` names                                                        |
| `actor`                 | the reviewer, stamped by the server                                                                 |
| `source_class`          | `derived`: the reviewer did not write the text                                                      |
| `source_trace`          | `correction:<correction_id>:<item>`, a prefix no caller may write                                   |
| `source_resource_id`    | the address of the item's first cited document; empty with none                                     |
| `grounding`, `evidence` | `cited` and the item's stored references, when it has any: no quoted text                           |
| a `revise`, also        | the row's own tags, entities, confidence, `char_limit`, pin and validity, on the item's target hash |

A `revise` writes only while the row holds the item's target hash, and an `add` only
while the key holds no row.

### Definition and procedure items

A plan that wrote a definition or a procedure as a plain memory row would publish it by
a second route and skip the rules of the first. So the accept calls the record's own
path, under the reviewer's token, and writes no shared row and no procedure row itself.

**A definition item.** The refusals of [check 7](#checks-at-submission) run again; one
that refuses records the item `refused` with its code and writes nothing. The item's row
is then written as any item's, with `agent: "-"`, type `definition` and no expiry. The
promotion follows: the `memory.promote` a reviewed definition draft makes, naming the
`content_sha256` of the row just written as the hash it approves, with the trace as its
`rationale`. The item is `applied`, with `promoted: true` and `promotion_event`, only
once the promotion answered: until then no reader of the namespace is served the text.
A promotion refused after the row was written (a name taken or the ceiling reached in
between) records the item `refused` with the promotion's code. The row stays, carrying
the trace, and the next accept promotes it.

**A procedure item.** The procedure is revised as `procedure.revise` revises it, never
with `force`, with the trace as the revision's `reason`. The revision compares the
item's `graph_digest` with the graph of the row it reads, and its write holds only
while that row is the newest, so another writer's revision that lands after the recheck
is never revised over. The row version the revision writes carries the trace as its
`source_trace` and the reviewer as its `actor`; a later write of the procedure carries
no trace, so only that version names the plan. A procedure that serves another graph by
then, and any refusal of the revision, records the item `refused` with the code; the
next accept finds the moved target and stores the plan `stale`.

A revision serves at once and stays under test until the procedure's own evaluation
accepts it or restores the graph before it. The outcome says so with `under_test: true`,
and the correction does not wait for that verdict: the plan is `applied` when the
revision serves. The outcome is not updated when that verdict lands. `under_test` is
`false` when the item proposed the accepted graph of a revision under test, which
withdraws that revision and leaves none.

**After a stop.** A definition item is found again by its trace and content hash, as
any item's row is. The accept then reads the key's shared row with sequential
consistency. When a live shared row holds that content the item is `applied`; its
`promotion_event` is empty, since the call that made the promotion stopped before it
stored the outcome. When none does, the promotion is made, with no recheck and no second
version of the row, before the plan's other items are judged: a stale item does not
leave a written definition unpromoted. A procedure item is found again by the digest of
the graph the procedure serves: when it is the digest of the item's graph, whoever
revised to it, the item is `applied` with the procedure's current `revision`, the row's
`version`, the `digest` and whether the row holds a revision under test. So an accept
stopped between a write and a promotion, between a promotion and its outcome, or
between a revision and its outcome ends with one row version, one served definition and
one revision.

### Outcomes

`outcomes` holds one entry per item an accept reached:
`{item, state, memory_id, version, version_text, content_sha256, code, reason}`, and for
an applied definition item `promoted` and `promotion_event`. An applied procedure item
holds `memory_key`, `version`, `revision`, `digest` and `under_test`, with no
`memory_id` and no `content_sha256`.

| `state`   | Means                                                                                              |
| --------- | -------------------------------------------------------------------------------------------------- |
| `applied` | the item is published as `memory_id` at `version`                                                  |
| `refused` | the write was refused with `code` (and `reason` when the write gives one); a repeat tries it again |
| `stale`   | why the plan is stale, in `reason`                                                                 |

A refusal of the write path (the blacklist, a lock, a pinned row, a precondition, a
sensitivity rule) is recorded and the next item goes on. A blacklist refusal is
recorded with its `code` alone: its reason is the pattern author's text. A write the store answers as
already stated under another key published no row with the trace: it is `refused` with
`PRECONDITION_FAILED` and `reason: "already_stated"`. An error that is no refusal, such
as a store failure, ends the call with that error; the outcomes stored so far stay.

| After the call                                                           | `plan_state`                                                            |
| ------------------------------------------------------------------------ | ----------------------------------------------------------------------- |
| every item is applied and every report line is `resolved` or `dismissed` | `applied`                                                               |
| some item is applied, and an item is not or a [report](#reports) is open | `partly_applied`; the same call tries the refused items and the reports |
| no item is applied                                                       | `awaiting_review`, with the refusals in `outcomes`                      |

`applied_items` is the count, and `decided_by` is the person behind the accept that
stored the latest outcome or line, as a cancel stores its person. The answer is the
correction, its `outcomes` and its `reports`. The call is audited.

### Reports

After the items, under the same claim, each report the plan names in `resolves` gets one
line, in the order the plan first names them. The accept never writes a report: a report
is resolved by `knowledge.reports.update`, called in process as the reviewer, and
[its rule](knowledge-reports.md#maintainers-actions) decides whether the revision named
is the one readers are served. For each report, in this order:

1. A stored line that is `resolved` or `dismissed` is kept, and nothing is read.
2. When an item that lists the report has no `applied` outcome, the line is `open` with
   `item_refused` and the first such item. The report is not read.
3. The report is read as the reviewer. One that is `resolved` gives a `resolved` line
   with the report's own revision, and one someone dismissed a `dismissed` line; neither
   is written to. One the read does not find stays `open` as `resolve_failed`.
4. The item that fixes the report ([check 5](#checks-at-submission)) must be applied:
   otherwise the line is `open` with `item_refused` and that item.
5. A report on a procedure waits for the procedure's own evaluation. The procedure is
   read: while it serves the item's graph with the revision under test, the line is
   `open` with `under_test`; when it serves another graph, the evaluation restored the
   graph before or someone revised the procedure, and the line is `open` with
   `revision_replaced`. Once the revision is accepted, the report is resolved on the
   version of the procedure's row read here: each evaluation rewrites the row, so the
   version the accept published is no longer the served one.
6. A report with no target is resolved with a reference to the added row
   (`resolution_kind: "memory"`, the row's key and agent); the report record reads the
   revision itself. The added row's head is read first: when it is not the `memory_id`
   and `version` the item's outcome holds, the line is `open` with
   `not_served_revision` and no call is made.
7. One `knowledge.reports.update` with `action: "resolve"` and `expected_version` the
   version read: for a report about a target, `resolution_revision` is the published
   `version` as decimal text.

A line is `{report_id, state, resolution_revision, reason, item}`:

| `state`     | Means                                                                                                        |
| ----------- | ------------------------------------------------------------------------------------------------------------ |
| `resolved`  | the report is resolved on `resolution_revision`, decimal text as the report serves it                        |
| `dismissed` | someone dismissed the report; it settles the line, or a plan could never read `applied`                      |
| `open`      | `reason` holds the code of what holds it, and `item` the item for `item_refused`; both are empty unless open |

| `reason` of an open line | The report stays open because                                                                                                                                                                         |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `item_refused`           | `item`, which lists the report or fixes it, is not applied                                                                                                                                            |
| `under_test`             | the procedure revision is not accepted yet                                                                                                                                                            |
| `revision_replaced`      | the procedure serves another graph than the item's                                                                                                                                                    |
| `not_served_revision`    | readers are served another revision than the published one                                                                                                                                            |
| a code of the report     | the report record refused the resolution: `target_gone`, `not_newer`, `not_accepted`, `awaits_promotion`, `reference_gone` and [its other codes](knowledge-reports.md#maintainers-actions), unchanged |
| `resolve_failed`         | anything else: the report changed since it was read, a claim was busy, a store error, a refusal with no code; it is logged                                                                            |

A line holds ids, a revision number and a code, never a refusal's words; a client words
the codes it knows and prints any other as it is. No failure of a resolve fails the
call or undoes a publication: the accept answers 200 with its lines.

While a line is open the plan is `partly_applied` and `apply` stays in `actions`. The
same call, with the same hash, publishes nothing for an applied item and settles the
open lines. A line the plan cannot settle (the target was deleted, readers are served a
later revision, the procedure revision was replaced) is closed on the report itself,
with a resolve or a dismissal; the next accept reads the report as settled.
`knowledge.corrections.cancel` rejects a `partly_applied` plan whether an item or a line
holds it open. `get` serves the stored lines as `reports`, empty until an accept ran; a
plan that names no report has none and is `applied` when its items are.

The lines are stored with the items' outcomes in the `outcomes` column, in one row
version after the last report, with the reviewer as its `actor`; a repeat that changes
no line stores no version. An accept that stopped
after a resolve and before that write loses nothing: the next accept reads the report's
own state first, so no report is resolved twice. No correction write is in progress
across a report's update, which writes the report as `knowledge.reports.update` does. Each
resolve the accept made leaves the audit row of `knowledge.reports.update`.

### Retries

Nothing is published twice. A reply lost after an item's write, a process that stopped
between a write and its outcome, and a second accept all reach the resume read, which
finds the item's row by its trace and content hash. A `memory.update` that keeps the
published text keeps the trace. A `memory.set` or `memory.pin` of the row stores the
trace its caller sends, which is never this one, and a revision that holds another text,
a copy of the row and a restored row carry no correction trace, so only the plan's own
write matches. An accept whose work passes the claim's share of its lifetime is cut off
and answers 503 `OVERLOADED`; the stored outcomes stay and the same call goes on from
the resume read, and through the reports from their first step. An erasure that reaches a person the correction names, or the reviewer,
refuses the accept before it publishes an item and refuses each outcome write, as it
refuses every correction write; the rows already published are ordinary memory rows.

### Redacting a published version

`memory.redact` of a version whose trace names a correction also removes that text from
the correction, and so does a redaction that scrubs such a version as a later copy of
the version it names. When the plan item's value has the redacted version's hash, or
the item is a `procedure` item (the redacted row holds the whole procedure and the item
only its graph, so no hash is compared), one version
of the correction stores the item with no value and `redacted: true`, and empties every
stage's `reason`, the closing `reason` and `decision_reason`, since each may quote the
text. `plan_sha256` keeps naming what was approved. That version keeps the `actor` and
`source_class` of the version before it: a redaction adds no name to the correction, so
an erasure finds everyone a version names in `people` or `decided_by`.
`knowledge.corrections.get` then
serves `proposed: null` and `redacted: true` for the item, and an empty
`decision_reason`. A redaction that cannot take
the correction's claim answers 503 `OVERLOADED`; send it again. While a live head of the
row still serves the same text, the redaction of an older version leaves the plan, as it
leaves a private draft of that text; a redaction made once the head holds another text,
or the key is deleted, removes it. Under the Postgres authority the redaction of a
correction the first boot copied rewrites its frozen ClickHouse versions first ([deletes
and mutations](clickhouse.md#deletes-and-mutations)).

## Listing

`knowledge.corrections.list` answers one page of the namespace's corrections, newest
change first. An admin of the namespace lists every correction of the namespace; any
other caller lists the ones they opened. The caller needs the writer role.

| Filter        | Keeps                                                               |
| ------------- | ------------------------------------------------------------------- |
| `states`      | corrections in one of the states `open`, `closed`, `cancelled`      |
| `plan_states` | corrections whose change plan is in one of the states listed        |
| `interrupted` | `true`: the interrupted ones; `false`: the others; omitted: both    |
| `report_id`   | corrections opened on that [knowledge report](knowledge-reports.md) |

The plan states are `awaiting_review`, `partly_applied`, `applied`, `rejected` and
`stale`. Every filter is part of the one statement that reads the page, so a page holds
`limit` rows while more match. `limit` is 1 to 100 and defaults to 50.

Under the Postgres authority a page reads at most `knowledge_corrections_scan_cap`
corrections (20,000 by default, live), walking one index in the list's order from the
cursor: the caller's own corrections for a caller below admin; the corrections that wait
(open, or with a plan `awaiting_review` or `partly_applied`) when every match waits, which
`plan_states` among those two, `states` of `open` alone and `interrupted: true` each say;
otherwise every correction of the namespace. The other filters keep some of the rows the
walk read, so a page can hold fewer than `limit` rows, or none, with a `next_cursor` that
goes on where the walk stopped: follow it until it is empty. The corrections opened on a
`report_id` that at most the cap's corrections name are read whole, through the index of
report ids.

Each row carries `correction_id`, `version`, `state`, `result`, `plan_state`,
`plan_items`, `applied_items`, `opened_by`, `report_ids`, `attempt`, `cost_usd`,
`interrupted`, `opened_at` and `updated_at`. `plan_state` is empty and the two counts are
0 while the correction has no plan. A row carries no input: read the correction for them.

`next_cursor` is empty on the last page. Otherwise pass it back as `cursor` for the next
page. A cursor reads back only for the org and the namespace it was issued for; any other
value is refused with 422 `VALIDATION_FAILED`. An empty namespace and a filter nothing
matches answer no items and an empty `next_cursor`.

A correction that is interrupted, or whose change plan is `awaiting_review` or
`partly_applied`, is also listed in
[the namespace's worklist](../features/namespaces-and-sharing.md#corrections-in-the-worklist),
to the same callers and oldest change first.

## States and `interrupted`

A correction is `open`, `closed` or `cancelled`. `interrupted` is true when it is `open`
and has had no write for longer than its `max_idle_s`: its host stopped. Nothing is
stored and no worker marks rows. `knowledge.corrections.get` computes it from the
server's clock, and the listing computes it in its statement from the store's clock, so a
correction within the two clocks' skew of its bound can read differently on the two for
that long. Opening the same inputs again resumes it.

`actions` lists the review calls the caller may make on the correction now, each named
by its op's last word, and `action_reasons` gives one reason code for each review call
that is not offered. `cancel` is offered while the correction is `open`, and on a closed
one while its plan is `awaiting_review` or `partly_applied`; on any other closed or
cancelled one `action_reasons.cancel` is `state`. `apply` is offered on such a plan to a
caller who [may accept it](#who-accepts). The host's own steps are never listed.

## Cancelling

`knowledge.corrections.cancel` ends an open correction, and rejects the plan of a closed
one. Its opener and the admins of the namespace may call it. Anyone else gets 404
`RESOURCE_NOT_FOUND`, the answer for an id that does not exist, before any claim is
taken.

`reason` is required: 1 to 500 characters once trimmed. Text that reads as a credential,
a card or identity number or a stated PIN is refused with 422 `VALIDATION_FAILED`,
`reason: "sensitive_text"` and `field: "reason"`, and nothing is stored.

| The correction is                                        | The call                                                                                             |
| -------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `open`                                                   | writes the next version: `state` `cancelled`, the reason and `decided_by`                            |
| `cancelled`                                              | answers the stored correction and writes nothing, whatever its reason                                |
| `closed`, its plan `awaiting_review` or `partly_applied` | writes the next version: `plan_state` `rejected`, `decided_by` and the reason                        |
| `closed`, its plan `rejected`                            | answers the stored correction and writes nothing, whatever its reason                                |
| `closed` with no plan, or its plan `applied` or `stale`  | is refused with 409 `PRECONDITION_FAILED`, `reason: "state"`, `state` and, with a plan, `plan_state` |

A rejection keeps the correction `closed` with its result, its `reason` and its plan; the
rejecter's reason is stored as `decision_reason`. Every answer that holds the correction
serves it under that name to the correction's readers, its opener and the admins of the
namespace; it is empty on a correction whose plan nobody rejected. After a rejection the
next open of the same inputs is a new attempt.

`decided_by` is the person behind the cancelling or rejecting token, folded onto one
spelling, also when the opener cancels. A token no person stands behind (an agent's own
account) stores its own subject. A call with no token stores `you` on a single-user server
(the person's own call and its agent's alike) and `-` on any other. The answer is the
correction as `knowledge.corrections.get` serves it to the caller. The call is audited.

A cancelled correction is not resumed: the next open of the same inputs by the same
opener creates the next attempt.

## Bounds

| Bound                     | Value                             |
| ------------------------- | --------------------------------- |
| Inputs of one correction  | 1 to 10                           |
| Attempts of one input set | 20 for one opener                 |
| `limits.max_stages`       | 1 to 20, default 20               |
| `limits.max_refs`         | 1 to 50, default 50               |
| `limits.max_usd`          | 0 to 1000, default 0              |
| `limits.max_idle_s`       | 60 to 86400 seconds, default 3600 |
| Outputs of one stage      | 10                                |
| A stage's name            | 64 characters                     |
| A reason                  | 500 characters                    |
| An external label         | 200 characters                    |
| An external address       | 500 characters                    |
| `cost.usd` of one stage   | 0 to 1000                         |
| Items of one plan         | 1 to 10                           |
| Reports one plan resolves | 10                                |
| Citations of one plan     | 50, in at most 4 namespaces       |
| References a plan keeps   | 16 KiB                            |
| References in one list    | 10                                |

`limits.max_refs` bounds the inspected references and the external sources of all stages
together, so the row stays bounded.

## Storage

`loom.corrections` is a `ReplacingMergeTree(version)` sorted by
`(org, namespace, correction_id)`. A correction is one row: the open writes version 1
and each change writes the next version of the whole row, so a read takes the latest
with `FINAL`. A get is a point read on the full sort key; the open reads the newest
attempt of its id base, a key range that holds at most 20 rows. A listing is one
statement over the namespace's key range that reads no JSON column (`inputs`, `limits`,
`stages`, `plan`, `outcomes`), ordered by `(updated_at, correction_id)` and cut at one
row more than the page, whose presence says another page follows. The table has no
partition and no TTL: a correction is the record of why a later revision exists.

Under the Postgres authority a correction is one row of the Postgres table
`loom.corrections`, its head (`server/knowledge/store/pg_corrections.py`), and every read
of `server/knowledge/store/corrections.py` answers from there with the same arguments and
rows ([listing](#listing) says how a page is bounded). The first boot under that authority
copies each correction's newest ClickHouse version to its head (step
`heads_copied:corrections`, `server/knowledge/app/corrections_boot.py`), a page at a time,
a correction larger than a page alone; a correction holding text Postgres cannot store
outside its words, or a version past bigint, gets no head and is logged by its key. The
ClickHouse rows stay, frozen: no build writes them there, and the corrections' ClickHouse
erasure steps still reach them.

Each version carries the identity tuple, `opened_by`, and the `actor` and `source_class`
the server stamped on the write; the version a redaction stores keeps those of the
version before it. `people` holds the persons the row rests on: the person
behind the opener's token, or `you` for a call without one on a single-user server, and
the filer of each report among the inputs, each folded onto
one spelling, and, as stored, the user of each memory row or reflection among the inputs
that is stored for one user and the row's own `user_id`. The version that stores a
stage adds the same persons for the records the stage read. A user erasure compares each
of them in lower case with every spelling of the user.

`stages` is a JSON list. A stage holds references with their revisions and hashes, the
external labels and addresses and the opener's reason: no document text and no memory
value.

`plan` is the JSON text `plan_sha256` is taken over. It holds references and the author's
proposed values: no document text and no quote. The version that stores a plan adds to
`people` the filer of each report among its `supports` and `resolves`, the user of each
record its references name and the `user_id` of each target, and adds those reports to
`report_ids`.

### Writes

One writer at a time opens an opener's input set: the open holds a claim on the id base
for the read of the newest attempt and the insert. A checkpoint, a close and a cancel hold the
same claim for their read of the correction and their insert, so two cancels at once
write one version and two stages at once are both kept. An accept holds it for all of
its items, so two accepts at once publish each item once and an accept and a cancel at
once leave one final state. A plan's checks run before the
claim is taken; the correction is read again under the claim, so a plan checked while a
cancel landed is refused as a close of a cancelled correction is, and a close and a
cancel at once leave one final state. A claim that stays held answers
503 `OVERLOADED` with `retry_after_s: 1`.

ClickHouse-only, every correction write of one organisation runs inside one write fence,
`corrections.writer/<org>`, which both correction erasure steps also take. The writes of
an organisation therefore run one at a time. A fence that stays contended answers 503
`BACKEND_UNAVAILABLE`; resend the same call, which is safe for every op of the family.

Under the Postgres authority the claim stays, a row of `loom.leases`, and a write takes no
fence. It runs in one transaction that takes the org's corrections lock shared, reads the
erasure ledger on its connection and writes (`record_writes.committed`): an open inserts
the head, and every change replaces it only while it is still at the version read under
the claim. A write whose claim expired while another change landed stores nothing and
answers 503 `OVERLOADED` with `retry_after_s: 1`. A wait for the lock, or for a head
another write holds, past `pg_commit_lock_timeout_ms` answers 503 with a retry.

## Erasure

Before it stores a version, inside the fence ClickHouse-only and in the write's
transaction under the Postgres authority, every write of a correction checks the erasure
ledger for the namespace and every person the row names, the canceller among them. An erasure that
reaches the row and is unfinished, or finished after the request began, refuses the call
with 409 `ERASURE_RUNNING`, and nothing is stored. A ledger that cannot be read counts as
an erasure. Under the Postgres authority, while a user erasure is open, the spellings of
the people the write names are read with no transaction open, as a report write reads them
([knowledge reports](knowledge-reports.md#erasure)).

- A namespace erasure deletes every version of the namespace's corrections
  (`corrections.delete`).
- A user erasure deletes every version of a correction that rests on the user in any
  version: one of the user's spellings in `people` or as `user_id`. A correction that
  came to rest on the user through a stage is deleted whole. On a correction the user
  only decided, it clears `decided_by`, `decision_reason` and that version's `actor`, and
  the `reason` of a cancelled correction, which is the canceller's words. A closed
  correction's `reason` is its opener's and stays.

ClickHouse-only, both steps run inside the write fence, after any write in flight, and the
residue census counts the table in both scopes. Under the Postgres authority they take no
fence: no build writes the ClickHouse table there, so the rows they reach are the frozen
ones the first boot copied.

Under the Postgres authority the step `pg_corrections.delete`
(`server/erasure/store/steps_pg.py`) does the same to the corrections' Postgres table after
the ClickHouse step, a page per transaction that holds the org's corrections lock
(`pg.CORRECTIONS_LOCK_KEY`) alone; a caller of the table's writes
(`server/knowledge/store/pg_corrections.py`) must hold it shared. A page stops at
`pg_erasure_page_rows` rows and at 16 MiB of the stored size of what it removes, plans
included, so such a writer waits for one bounded page. A user's pages read only the
corrections that name the user, through the GIN index on `person_keys`: `<org>/<name>` for
each person in `people`, the user id and `decided_by`, lower-cased, which every write of a
row sets. The Postgres row is the newest version alone, and a stage only adds to `people`,
so the row names everyone a correction rests on. A cleared correction keeps its version.

## Rolling upgrades

A build one release behind has no op, no reader and no erasure step for the table. While
any live replica of any deployment sharing the database has a schema version below the
table's migration, or no heartbeat has been read, `knowledge.corrections.open`,
`knowledge.corrections.checkpoint`, `knowledge.corrections.close`,
`knowledge.corrections.cancel` and `knowledge.corrections.apply` answer 503 `OVERLOADED`
with `retry_after_s: 30`. Before a rollback, delete the table's rows, and delete again
once every process of this build has exited and the send bound has passed since the last
one exited (`send_bound_s` in `server/core/rmt_carry.py`, 80 s by default): an erasure
the older build completes leaves the erased user's or namespace's rows in the table
([rolling upgrades](rolling-upgrades.md#the-rules)).

A build that does not know change plans refuses `result: "awaiting_review"` with 422 and
refuses a cancel of a closed correction with 409, so a plan is submitted and rejected
only through a build that knows them. It serves a correction that holds a plan without
the plan, and its open of the same inputs returns that correction while the plan awaits
review.

A build that does not serve `decision_reason` answers a rejected plan without it; the
dashboard then shows no reason and `loom corrections show` prints `-`.

A build that does not know the accept has no `knowledge.corrections.apply`, so a plan is
accepted only through a build that has it. It serves a published row as any row: the
grade `cited` and the trace are a grade and a trace to it. It does not refuse the
`correction:` prefix on a caller's write. Such a row carries its own writer as `actor`,
and the resume read counts a head only inside an accept by an independent admin who
named the plan's hash, so a forged trace publishes nothing a direct write would not.

A build that does not know the report lines stores a plan `applied` once every item is
applied and resolves no report: its reports are resolved with `knowledge.reports.update`.
It refuses a report with no target in `resolves`, and it reads every entry of `outcomes`
as an item's, so it cannot serve a correction that holds a line. While two such builds
serve, accept a plan that names a report through the build that knows the lines.

A build that does not know definition and procedure items refuses a plan with a
`procedure` action or a definition target with 422. It serves the rows such an item
published as any rows. Its accept does not know the two paths: it stores a plan that
holds a procedure item `stale` and revises nothing, and it publishes a definition item's
row with no promotion, which `memory.promote` then makes. So while two builds serve,
accept a plan that holds such an item through the build that stored it.

## Without the dashboard

The Review queue's Corrections tab lists corrections, opens one, cancels an open one and
accepts or rejects a plan ([the Review queue](../features/dashboard.md#the-review-queue)); a
host's own steps have no dashboard control. The generated SDKs carry the seven ops
(`agent.client.knowledge.corrections_open(...)`, `.corrections_checkpoint(...)`,
`.corrections_close(...)`, `.corrections_get(...)`, `.corrections_list(...)`,
`.corrections_cancel(...)` and `.corrections_apply(...)` in Python). `loom corrections`
lists, reads, cancels and accepts, and `loom call` sends a host's own steps, each with a
JSON body:

```console
$ loom call knowledge.corrections.open --namespace <ns> --data @open.json
$ loom call knowledge.corrections.checkpoint --namespace <ns> --data @stage.json
$ loom call knowledge.corrections.close --namespace <ns> --data @close.json
$ loom corrections list --namespace <ns> --state open --interrupted
$ loom corrections show <correction_id> --namespace <ns>
$ loom corrections cancel <correction_id> --namespace <ns> --reason "The host stopped." --apply
$ loom corrections accept <correction_id> --namespace <ns> --sha256 <plan_sha256> --apply
```

`list` prints one line per correction: its id, its state (`open, interrupted` for a
stopped one), its result, the plan state with the applied and planned counts, its opener
and the age of its last write, then the `--cursor` of the next page when there is one; a
page that holds no row but has a next page says no correction on the page matches.
`--state` and `--plan-state` repeat, and `--report <id>` keeps the corrections opened on
one report. `show` prints the correction with each input's kind, reference and revision
(an input the caller cannot read prints as its kind and "not readable by you"), one line
a stage, who cancelled it, for a rejected plan who rejected it and the reason, and each
review call with the reason for one that is not offered. For a plan it prints each
item's name, action, target key and version and who
reads the row, a unified diff of the row's content now and the proposed content (for a
definition also "served to every reader of the namespace after promotion"; for a
procedure its key, the digest it was written against and a diff of the steps it serves
and the proposed steps), one
line a citation with its verdict (and "a document not named to you" where the document
is withheld), the supporting and conflicting references and the reports it resolves, then
the plan's state and `Plan hash:`. A passage is printed only with `--json`. A stage's line holds its position and name, its outcome, how many references it
read and how many are gaps, how many external sources it names, its cost with who
measured it (`$0.42 reported`) and its reason. `cancel`
is a dry run that sends nothing unless it is given `--apply`, and prints `rejected` when
it rejected a plan. `accept` takes the `Plan hash:` that `show` printed as `--sha256`.
Without `--apply` it reads the correction and prints each item it would publish (name,
action and target key), says when `--sha256` is not the plan's hash, and prints the
reason when the caller may not accept; it sends nothing. With `--apply` it prints one
line an item, `applied` with the key and the version (`v<version> (promoted)` for a
definition, `revision <n> (under test)` for a procedure) or `refused` with the write's
code, one line a report (`report <id>: resolved on revision <n>`, `report <id>:
dismissed` or `report <id>: open (<reason>)`, with `, item <name>` after the reason
that names one),
then the plan's state, and exits 0 only when the plan reads `applied`. `show` prints the
same report lines after the items. A plan is
submitted as the `plan` of the close's JSON body. Each command takes `--json`
for the operation's answer and exits 1 when the server refuses the call or no correction
the caller can read has the id.
