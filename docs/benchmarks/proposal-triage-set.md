# Proposal triage on the labelled set

`tests/fixtures/proposal_triage_set.json` is a labelled set of pending proposals: each
case is one key, the writes that put it in the queue, the decision a script sends for it
and the code that decision answers.
[The labelled proposal set](../features/memory/writing.md#the-labelled-proposal-set)
lists the cases. The set is decided over HTTP with no model and no reviewer, on two
routes:

- **batch**: one listing of the whole queue, one full read of each text an acceptance
  or a `high` row needs, and one `memory.proposal_decide` for each reviewer and decision;
- **one key per call**: the same plan and the same decisions, with one listing and one
  `memory.proposal_decide` a key.

This page reports what the decide path costs a script on each route: the calls made, the
keys each decide call decided, and the undecided keys by code. The figures are those of
the plan and the first decision; the calls the set sends again, the calls after a
correction and the listings it reads to check what another person is served are not
counted.

## Reproducing the figures

Start a server from source with the fake providers (`LOOM_EMBEDDING_MODEL=fake-ngram-1024`,
`LOOM_LLM_PROVIDER=fake`) and `LOOM_AUTH_REQUIRED=false`, then run the set against it:

```bash
LOOM_BASE_URL=<server> .venv/bin/python -m pytest tests/integration/test_proposal_triage_set.py -q
```

The run prints the same figures and fails when they differ from the table of the set's
labels (`tests/fixtures/proposal_triage_table.py`).
`tests/unit/test_proposal_triage_fixture.py` fails when this page differs from that
table, so a case added to the set changes its row here in the same change.

## Calls per route

| Route            | Calls | List | Read | Decide | Keys decided |
| ---------------- | ----- | ---- | ---- | ------ | ------------ |
| batch            | 16    | 1    | 10   | 5      | 7            |
| one key per call | 46    | 18   | 10   | 18     | 7            |

## Keys decided per decide call

Each row is one `memory.proposal_decide` of the batch route, in the order the calls are
sent. A call refused whole decides none of its keys.

| Sent by        | Decision | Keys decided | Keys sent |
| -------------- | -------- | ------------ | --------- |
| `reviewer`     | accept   | 2            | 7         |
| `reviewer`     | reject   | 5            | 8         |
| `author_agent` | accept   | 0            | 1         |
| `triage_bot`   | accept   | 0            | 1         |
| `reviewer`     | reopen   | 0            | 1         |

On the other route every call sends one key: the row of that route above gives its
decide calls and how many of them decide their key.

## Undecided keys by code

A key is undecided when its result carries a `code`, as the table of results under
[deciding proposals from a script](../features/memory/writing.md#deciding-proposals-from-a-script)
names them, or when its call is refused whole, which counts under the code of the
refusal (such as `AUTH_INSUFFICIENT`).

| Code               | Keys |
| ------------------ | ---- |
| `ambiguous`        | 1    |
| `changed`          | 3    |
| `checks_required`  | 1    |
| `hash_required`    | 1    |
| `not_independent`  | 1    |
| `not_rejected`     | 1    |
| `not_writer`       | 1    |
| `proposer_unknown` | 1    |
| `value_refused`    | 1    |

## A recommendation follows its inputs

The set's `recommendations` are four cases of what a reviewer is served for one
proposal: the model's opinion in `curator.status` and the advice and the stated source
in `memory.proposals`. Each row is one case: what changes, what the answer says after
the change, and the model calls made after it. The model is a scripted one, so the
cases say when an opinion is served or withheld and what that costs; they do not
measure whether an opinion is right.

| Case                | What changes                                                       | What the answer says                                                                                         | Model calls after the change |
| ------------------- | ------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------ | ---------------------------- |
| `edit_withholds`    | the writer proposes other text under the key                       | no verdict, withheld as `proposal_changed`; advice empty; reason `proposal_changed`; 2 graded runs set aside | 0                            |
| `guide_withholds`   | the namespace's guide gets a new revision                          | no verdict, withheld as `evidence_changed`                                                                   | 0                            |
| `unchanged_reuses`  | nothing                                                            | the stored verdict                                                                                           | 0                            |
| `unreadable_source` | a person who cannot read the cited conversation lists the proposal | source `unavailable` with 0 references; reason `source_unavailable`                                          | 0                            |

The same run of `tests/integration/test_proposal_triage_set.py` checks the four cases,
with the curator's pass run in the test process on the server's store.
`tests/unit/test_proposal_triage_fixture.py` fails when this table differs from the
labels. The first three cases run against a server under the ClickHouse memory
authority and are skipped under the Postgres one.

## What this does not measure

- **A reviewer's time.** A call count says what a script sends, not how long a person
  takes to read a proposal.
- **Whether a decision was right.** A label says which code a call answers, not which
  decision is correct.
- **A model's opinion.** No model provider is called: the recommendation cases ask a
  scripted model, so the page says nothing about how often a model agrees with a label.
- **Latency.** No call is timed.

## A server that leaves a case out

One case of the set is a proposal written with no token, which a server that requires
one refuses. One is a service account's acceptance in a namespace that is its own, as
every namespace is on a server without sign-in; with sign-in on, the call is refused
whole. One records a contradiction by a write to ClickHouse, which the rows of the
Postgres memory authority lack. Against such a server the run leaves that case out,
prints which case it left out, and compares its figures with the table of the cases it
ran: those are the figures of the set without that case, not the ones on this page.

## Related

- [Writing memory](../features/memory/writing.md#proposals): proposals, the decide call
  and its codes.
- [Benchmark results](./results.md): the measurements made with a model.
