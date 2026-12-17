# Run a correction through review and publication

Needs a disposable org on a Loom server and three tokens minted for it.
[`sdk/python/examples/knowledge_factory.py`](../../sdk/python/examples/knowledge_factory.py)
runs one correction over HTTP: a weekly report fails on an outdated definition, a
scripted person says the definition is wrong, the reporter files that turn as a problem
report against the revision it read, a writer records its
investigation as a [correction](../architecture/corrections.md) whose change plan cites
the source document, the document changes and the accept of that plan is refused, an
administrator accepts the next plan by its hash and resolves the report with the
published revision, and a fresh run is served the published definition and passes on
other numbers. This guide gives the commands, what a pass proves, the reads that show
it without the script, and the limits.

The reporter, the curator, the reviewer and the grader are scripted, and no call is
answered by a model. A pass shows that Loom keeps its contract. It does not measure an
agent. `run --agent-cmd` is an opt-in mode that gives the reporter's and the curator's
turns to a command the operator names
([With an agent command](#with-an-agent-command)).

The run does not exercise the following, and its result lists each under `coverage`:

- a run with an agent command, which `run --agent-cmd` exercises with the criterion
  `real_agent_run`
- the MCP transport, which `run --transport mcp` exercises with the stage `mcp_run`
  ([Over MCP](#over-mcp))
- the seven extensions the [Coverage](#coverage) table names, none of which gates;
  `run --stage use-guidance` exercises the extension `use_guidance`,
  `run --stage stewardship` the extension `stewardship`, `run --stage skill` the
  extension `skills` and `run --stage required-suite` the extension `required_suite`
- a namespace that requires independent review, which `run --stage review-policy`
  exercises with the criterion `review_policy`
- a failure that comes back after the correction, which `run --stage recurrence`
  exercises with the criterion `recurrence`
- a report from two collections, which `run --case two-source` exercises with the
  extension `audience`
- a grant revoked between two runs, which `run --case two-source --stage revoked-access`
  exercises with the criterion `revoked_access`
- two definitions of one name that disagree, which `run --case dispute` exercises with
  the extension `disputes`

A run that passed reads `qualified: true`. Every gating coverage entry is then
exercised: the investigation as a recorded pass, its retry after a stop, an approval
refused once the evidence it named changed, and a second accept that published
nothing.

The [knowledge factory walkthrough](../use-cases/knowledge-factory.md#run-a-knowledge-factory-walkthrough)
is a shell session that publishes a document and saves a lesson citing it. This guide
starts later: a published definition turns out wrong.

## Run it

Install the Python SDK (`pip install clickhouse-loom`) and set the inputs. Each has a
flag of the same name, such as `--team-namespace`.

| Variable                                                                 | Meaning                                     |
| ------------------------------------------------------------------------ | ------------------------------------------- |
| `LOOM_BASE_URL`, `LOOM_ORG`                                              | The deployment and a disposable org         |
| `LOOM_TEAM_NAMESPACE`, `LOOM_REPORTER_NAMESPACE`                         | Two namespace names that do not exist yet   |
| `LOOM_REVIEWER_API_KEY`, `LOOM_CURATOR_API_KEY`, `LOOM_REPORTER_API_KEY` | The three tokens, each with its own subject |

From an operator shell that holds the signing key
([mint a token](tokens-and-grants.md#mint-a-token)):

```sh
suffix=$(date +%s)
export LOOM_TEAM_NAMESPACE=kf-team-$suffix LOOM_REPORTER_NAMESPACE=kf-reporter-$suffix
export LOOM_REVIEWER_API_KEY=$(loom mint-token --user-token --subject kf-reviewer \
  --org "$LOOM_ORG" --namespaces "$LOOM_TEAM_NAMESPACE" --roles admin --ttl-days 1)
export LOOM_CURATOR_API_KEY=$(loom mint-token --subject sa:kf-curator \
  --org "$LOOM_ORG" --namespaces "$LOOM_TEAM_NAMESPACE" --roles writer --ttl-days 1)
export LOOM_REPORTER_API_KEY=$(loom mint-token --subject sa:kf-reporter \
  --org "$LOOM_ORG" --namespaces "$LOOM_TEAM_NAMESPACE" "$LOOM_REPORTER_NAMESPACE" \
  --roles writer --ttl-days 1)
python sdk/python/examples/knowledge_factory.py run --result kf-result.json
```

The reviewer is a person with `admin` on the team namespace. The curator and the
reporter are service accounts with `writer`; the reporter's token also names a
namespace of its own. Nothing is turned on at the server, and the example sends no
model credential: Loom embeds on the server.

`run --case NAME` runs another case with the same inputs and tokens, and `run --help`
lists each case with its stages. [Knowledge factory cases](knowledge-factory-cases.md)
describes them. Without the flag the run is the case `correction`, this guide's loop.
A case can take flags of its own, which `run --help` lists under it:
`--source-unavailable NAME` is a flag of the case `two-source`, and with another case
it is a usage error.

`run --stage NAME` adds an opt-in stage of the case after its own stages and may be
repeated; `run --help` lists them under each case. The default case has
`recurrence`, `use-guidance`, `stewardship`, `skill`, `required-suite` and
`review-policy`. [Opt-in stages](knowledge-factory-cases.md#opt-in-stages) gives their order and
what each does.

The run prints one line per stage, then the result document, which it also writes to
`--result`. Each stage of the result lists the request ids of its calls, except the
identity and capability reads of preflight.

| Exit | `status`      | Meaning                                                                          |
| ---- | ------------- | -------------------------------------------------------------------------------- |
| 0    | `passed`      | Every check passed; read `qualified` for the gate                                |
| 1    | `failed`      | A check failed, or the server refused a call during the run                      |
| 2    |               | A usage error                                                                    |
| 3    | `not_ready`   | The setup is wrong: a token, a grant, a fixture file, a namespace that is in use |
| 4    | `unavailable` | The deployment does not serve an op or a request field the run needs             |

A usage error names the options the command does not take and counts every other word
without printing it: such a word may be a token. A `--case` that names no case is a
usage error that lists the cases, and a `--stage` that names no opt-in stage of the
case is one that lists the case's. A run of another case than `correction` exits by its
`status` as above, and its `qualified` is `null`.

Before the first write, preflight names everything the run lacks, each as one entry of
`stages[0].misses`. It checks the inputs, among them a base URL that is not an http or
https URL with a host or that holds a `user:password@`, and a `--result` path whose
directory is missing or cannot be written, reads each token's identity
(`GET /v1/whoami`) and claims, asks the deployment for every op and request field of
the run, and checks that the team namespace is absent
and holds no grant. A run that cannot write its result file still prints the result.

Three things to know before running:

- **Names are spent after a run.** A namespace's registry row and its grants outlive
  the cleanup. For another run, choose a new suffix, mint the tokens again and name a
  new `--result` path: a run does not replace a result file that holds a run.
- **Send no request that names the reporter's namespace before the run.** Loom lets a
  `writer` register a name only while nothing is recorded under it, and a read that
  runs over its latency budget is recorded under the namespace it names. The reporter's
  registration is the first request of the run that names its namespace. When the
  server refuses it the run ends `not_ready` before any write.
- **The server provisions a personal namespace for the reviewer.** On the reviewer's
  first op call, when its subject holds no grant in the org, Loom registers
  `personal-kf-reviewer` with an admin grant. The example neither writes to it nor
  erases it. One reviewer subject for every run in an org provisions it once.

## The stages

| Stage            | Token              | What happens                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| ---------------- | ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `preflight`      | all three          | Identity, claims, ops and fields, the absent team namespace; then the two writers' `memory.definitions.list` must answer 403                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `setup`          | all three          | `namespace.register` for both names with the run's marker, and the curator's refused read of the reporter's namespace; the definition (`memory.set`, `memory.promote`), the data dictionary (`knowledge.upsert`), the procedure (`procedure.add`), a personal request; then a `memory.search` of the shared scope for the copy the promotion wrote                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `run_1`          | reporter, reviewer | `run.begin`, a labelled `memory.search` and `memory.get`, the report on week 1's numbers, `run.complete` with a reflection, `run.grade`: fail, then `run.reliance`, which lists the copy the first promotion wrote                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `report`         | reporter, reviewer | Both `knowledge.reports.list`, of the team namespace and of the reporter's own, which must be empty; `memory.get` of the definition's source row, then `knowledge.reports.submit` against that revision with a scripted person's turn as the problem and the run and its reflection as evidence, and the same submit a second time; the reviewer's `knowledge.reports.update`: `take`, then a `resolve` refused with the reason `not_newer`; `knowledge.reports.get`, whose target and report id the reviewer hands the curator; both lists again, which hold the one report; `audit.list` for the reporter's memory writes in the team namespace; the reporter's `memory.get` of the personal request's key there; `run.reliance` for run 1                                                                                                            |
| `investigation`  | curator            | `memory.get` of the definition, which must hold the revision the report names; `knowledge.get` of the source document; then the correction: `knowledge.corrections.open` on the row and the document, a `knowledge.corrections.checkpoint` that names both as inspected, and `knowledge.corrections.close` with a change plan of one item that cites the document. A new client of the curator then opens the same inputs and lists its corrections, and its close with another plan answers 409                                                                                                                                                                                                                                                                                                                                                        |
| `review`         | all three          | What a reader is served while the plan awaits review, the two writers' refused `knowledge.corrections.apply`, the reporter's `knowledge.corrections.get`, the curator's `knowledge.corrections.cancel` and its next attempt with the amended text, the reviewer's accept of the rejected plan and its accept with the first plan's hash, each refused with 409; the reviewer's `knowledge.upsert` of the source document with one more sentence, its accept of the plan that cites the revision before, refused with 409 and stored `stale`, and the curator's third attempt, which cites the new revision; a personal request proposed for the team and rejected, a team note proposed and accepted, a note the reviewer proposed and accepts only as its own (`self_accepted`), or cannot accept where the team namespace requires independent review |
| `publication`    | reviewer           | `knowledge.corrections.get` of the plan that awaits review, `knowledge.corrections.apply` with that read's `plan_sha256`, then the reads of what it published: `memory.get`, `memory.definitions.list`, `memory.provenance`, `memory.lineage` and `audit.list`; the same `knowledge.corrections.apply` a second time, with `memory.history`, `memory.get`, `memory.lineage` and the plan read before and after it; `knowledge.reports.update` with `resolve` and the published revision, `audit.list` for the accepts, then a `memory.search` of the shared scope for the copy the accept's promotion wrote                                                                                                                                                                                                                                             |
| `run_2`          | reporter, reviewer | A new client, session and run on week 2's numbers: the first search result is the governed definition, the report passes, and `run.reliance` lists the copy the correction's promotion wrote                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `evidence`       | reporter, reviewer | `run.get` for both runs, the reflection, `memory.provenance`, which names the source document's address, the resolved report (`knowledge.reports.get`); then the reviewer's `run.revision_runs` of the definition, which lists run 1 as failed under the reported revision with its report, and run 2 as passed under the published one                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `mcp_run`        | reporter, reviewer | Only with `--transport mcp`: the fresh run repeated in one MCP session, `run.reliance` for it, the first report filed again, and the reviewer's `knowledge.reports.list` ([Over MCP](#over-mcp))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `recurrence`     | reporter, reviewer | Only with `--stage recurrence`: a third run that is served the published revision and graded `fail`, the reporter's `knowledge.reports.submit` of a second report that names the first as `related`, the reviewer's `knowledge.reports.get` of both, and `run.revision_runs`, which lists the failed run and the open report under the published revision ([Recurrence](knowledge-factory-cases.md#recurrence))                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `use-guidance`   | all three          | Only with `--stage use-guidance`: the curator's `memory.set` of a note, its `memory.verify` and the reviewer's, each with the hash of the row its sender read with `memory.get`, the reporter's `memory.search` and `search.query` of the note before and after each review, and both searches of the question, whose hits each carry use guidance ([Use guidance](knowledge-factory-cases.md#use-guidance))                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `stewardship`    | all three          | Only with `--stage stewardship`: the curator's refused `stewardship.assign`, the reviewer's own, `stewardship.list`, a confirmed `stewardship.review` with the hash of the text read, `stewardship.get`, and the reporter's `memory.search` and `memory.get` of the definition ([Stewardship](knowledge-factory-cases.md#stewardship))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `skill`          | all three          | Only with `--stage skill`: the curator's `skill.save` of a draft, its refused `skill.decide`, the reviewer's publish by the hash of the draft it read, the reporter's `context.pack`, a run that fetches the skill with a labelled `skill.get` and its `run.reliance`, the same for a second revision, and `skill.usage` ([Skill](knowledge-factory-cases.md#skill))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `required-suite` | all three          | Only with `--stage required-suite`: the reviewer's `knowledge.suites.publish` of a required suite, the curator's `memory.set` of a proposal and of a second text over it, the reviewer's `memory.proposals`, `knowledge.suites.results` and `knowledge.suites.submit_results`, its four `memory.proposal_decide`, of which the last is admitted, and the reporter's `memory.get` and `memory.search` of the accepted note ([Required suite](knowledge-factory-cases.md#required-suite))                                                                                                                                                                                                                                                                                                                                                                 |
| `review-policy`  | all three          | Only with `--stage review-policy`: the curator's refused `namespace.register` with `review_policy`, the reviewer's own, `namespace.get`, the curator's `memory.set` of a new note, which is stored as a proposal, the reviewer's `memory.proposal_decide`, the curator's refused `memory.set` over the definition, and the reviewer's `memory.set`, which is served ([Review policy](knowledge-factory-cases.md#review-policy))                                                                                                                                                                                                                                                                                                                                                                                                                         |

The numbers come from the fixture's numbers source on every run and are never saved as
knowledge: no request of the example holds one of them.

## Over MCP

`run --transport mcp` runs the default loop and then the stage `mcp_run`, which repeats
the fresh run over MCP with the reporter's token:

```sh
python sdk/python/examples/knowledge_factory.py run --transport mcp --result kf-result.json
```

The stage opens one MCP session on `/mcp` under an id of its own and calls each
operation by name: the `loom_search` tool for the search and `loom_op` for the rest.
The reader opens a run, is served the published definition, reads the procedure and its
personal request by key, writes the report on week 2's numbers, and closes the run with
the keys it relied on. The report must equal the fresh run's. The run is not graded.

The stage then checks three things:

- **One revision on both transports.** `run.reliance` for the MCP run, read over MCP,
  must list the version the fresh run's stage recorded over HTTP. A receipt is written
  after its search answered, so the read is repeated within the visibility wait. When
  either run lists no version, its revision reads `not_recorded`, the check
  `one_revision_on_both_transports` is not made, and the stage's `not_made` names it:
  no version is taken from a hit or from another read.
- **Where each read was filed.** Over HTTP the example labels a read with the run, so
  its receipt is filed under that run. Over MCP the server files a search under the
  run it opened for the session, and a `run.begin` sent in the session stores that
  run's id in the new run's `metadata.session_run`. `run.reliance` lists the receipts
  under both. The stage's `revisions` name, per transport, the run, its revision and
  the run its reads were `filed_under`, which `run.get` shows.
- **No second report.** The reader files run 1's report again with the request the
  `report` stage sent. The answer must name the first report, which is resolved by now
  and which the reader reads by its id, and the reviewer's `knowledge.reports.list`
  must hold one report for the definition.

The result's `reach` lists, for the reporter's token, each operation the fresh run
called over HTTP and each one the stage called over MCP: once, in the order of its
first call, with `answered` and over MCP the tool that carried it. An operation that
was refused or got no usable answer reads `answered: false` with its `code`, and the
check `mcp_every_operation_answered` fails. `reach` holds no call of the reviewer or
of the curator.

An operation the connection does not route, which `loom_op` answers with `UNKNOWN_OP`,
and a deployment without the `/mcp` endpoint end the stage `unavailable`. Any other
refusal ends it `failed`, a rate limit's once its waits are spent ([Limits](#limits)).
So does a JSON-RPC error frame, after which the server may have acted: a write is not
sent again. Preflight asks the deployment for the stage's operations and fields beside
the loop's, so a build without one ends the run `unavailable` before any write.

Every case accepts the flag. A run that has no stage over MCP, such as `two-source`
without its opt-in stage, records `transport: "mcp"` and sends nothing to `/mcp`. With
the flag the case `dispute` reads its dispute and searches its name over MCP in three
of its stages ([A dispute](knowledge-factory-cases.md#a-dispute)), and the stage
`revoked-access` of the case `two-source` repeats its two replies over MCP
([A revoked grant over MCP](knowledge-factory-cases.md#a-revoked-grant-over-mcp)). The
`reach` of each lists the reporter's calls of those stages.

On each surface:

| Operation                                                                                                                               | MCP           | SDK                                          | CLI                                  | Dashboard                                     |
| --------------------------------------------------------------------------------------------------------------------------------------- | ------------- | -------------------------------------------- | ------------------------------------ | --------------------------------------------- |
| `run.begin` with `goal`                                                                                                                 | `loom_op`     | `agent.client.run.begin(...)`                | `loom call run.begin`                | none: an agent's own step                     |
| `search.query` with `query`, `namespace_scope`, `recipe`, `bodies`                                                                      | `loom_search` | `agent.client.search.query(...)`             | `loom call search.query`             | none: no page sends this search               |
| `memory.get` with `memory_key`                                                                                                          | `loom_op`     | `agent.client.memory.get(...)`               | `loom call memory.get`               | Memories (`/memories`)                        |
| `run.complete` with `run_id`, `status`, `outcome`, `memories_used`                                                                      | `loom_op`     | `agent.client.run.complete(...)`             | `loom call run.complete`             | none: an agent's own step                     |
| `run.reliance` with `run_id`                                                                                                            | `loom_op`     | `agent.client.run.reliance(...)`             | `loom history run`                   | Runs (`/runs`)                                |
| `run.get` with `run_id`                                                                                                                 | `loom_op`     | `agent.client.run.get(...)`                  | `loom call run.get`                  | Runs (`/runs`)                                |
| `knowledge.reports.submit` with `run_id`, `kind`, `target_kind`, `target_key`, `target_version`, `target_sha256`, `problem`, `evidence` | `loom_op`     | `agent.client.knowledge.reports_submit(...)` | `loom call knowledge.reports.submit` | Memories (`/memories`)                        |
| `knowledge.reports.get` with `report_id`                                                                                                | `loom_op`     | `agent.client.knowledge.reports_get(...)`    | `loom call knowledge.reports.get`    | Review queue, Reports (`/admin/review_queue`) |
| `knowledge.reports.list` with `target_kind`, `target_key`                                                                               | `loom_op`     | `agent.client.knowledge.reports_list(...)`   | `loom call knowledge.reports.list`   | Review queue, Reports (`/admin/review_queue`) |

The stage sends the last row as the reviewer over HTTP, and reads the fresh run's
record with `run.get` over HTTP as the reporter.

## With an agent command

`run --agent-cmd CMD` gives the reporter's two turns and the curator's turn of the
default loop to a command the operator names:

```sh
python sdk/python/examples/knowledge_factory.py run --result kf-result.json \
  --agent-cmd "python sdk/python/examples/knowledge_factory_agent.py --scripted"
```

The example makes every ledger call, every write and every check itself, and the
reviewer and the grader stay scripted. For each turn it opens a run with `run.begin`,
starts the command once, and closes the run with `run.complete`, which reports the keys
the command says it relied on. The curator's turn is the last step of `investigation`,
in a run of its own. Its answer is the text of the correction's later attempts and of
the publication.

The flag is taken with the case `correction` over HTTP: beside `--case` with another
case, `--stage` or `--transport mcp` it is a usage error. The three tokens come from the
environment, and `--reviewer-api-key`, `--curator-api-key` or `--reporter-api-key`
beside the flag is a usage error. The command line is split without a shell. A program
that is not found ends the run `not_ready` before any write, and a deployment that
lacks an op or a request field of the mode ends it `unavailable` before any write and
before any process starts.

`knowledge_factory_agent.py --scripted` is a stand-in command that calls no model. It
makes the reads the scripted role makes, each labelled with the turn's run, and answers
from `knowledge_factory_fixture/agent-cmd/turns.json`, so the mode runs on any install.
An adapter for an agent is a program that keeps the same contract.

### The task and the answer

The command reads one JSON task on its standard input and writes one JSON answer on its
standard output, in the envelope of the
[agent command contract](../benchmarks/running.md#run-an-agent-as-a-command). That
section describes each field and names the two sample files an adapter tests against.

The task's `endpoint` holds `base_url` without any `user:password@`, `org`, the `run_id`
of the turn's run, `namespace` (the team namespace), `namespaces` (the team namespace
and, in a reporter's turn, the reporter's own) and `agent`. It holds no token and no MCP
address: a read over MCP is filed under the MCP session's own run and leaves no receipt
under the turn's. `budget` holds `max_seconds` 300 and `max_calls` 20, and the example
enforces the time only. The command reads over HTTP and labels each read with the
header `X-Loom-Run-Id`.

The task's `task` holds `role`, `turn`, `words`, which say what the turn asks for, and
`inputs`:

| Turn             | Role       | `inputs`                                                                                                                             | `answer`                                                                                                               |
| ---------------- | ---------- | ------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------- |
| `run_1`, `run_2` | `reporter` | `question`, `search` (the fields of a `memory.search`), `procedure` and `personal` (the fields of a `memory.get` each) and `numbers` | `report`: null, or `title`, `accounts` and `active_rate`, which may be null                                            |
| `investigation`  | `curator`  | `definition` (`agent`, `memory_key`, `reported_version`) and `source` (`source_uri`)                                                 | `definition` (`term`, `source_column`, `aliases`, `body`) and `supporting_sentence`, a sentence of the source document |

Beside `answer`, the answer holds `contract`, `relied_on`, `models`, `configuration` and
`usage` as the contract defines them. The whole output is that one document.

### The command's environment

The command gets the operator's environment without every variable whose name begins
`LOOM_` and without every variable whose value is or holds one of the three tokens. The
example then sets `LOOM_API_KEY` to the token of the turn's role, `LOOM_BASE_URL` and
`LOOM_ORG`. No token of another role reaches the command under any name, and a provider
key in the operator's shell reaches it as it is. A benchmark's agent command gets the
same rule, so one adapter serves both.

The command runs as the operator's user and is not sandboxed. Its standard error is
discarded, so an adapter keeps its own log. A run with a paid model is the operator's
explicit choice: the example calls no model, and the adapter bounds its own spend.
Messaging, scheduling and the agent's credentials stay with the host.

### How a turn ends

| `outcome`     | `reason`               | When                                                                     |
| ------------- | ---------------------- | ------------------------------------------------------------------------ |
| `answered`    |                        | The command exited with status 0 and its output is an answer of its turn |
| `agent_error` | `not_started`          | The program could not be started                                         |
| `agent_error` | `exit_status`          | The command exited with another status                                   |
| `agent_error` | `output_too_large`     | The command wrote more than 1 MiB to its standard output                 |
| `agent_error` | `no_output`            | The output is empty                                                      |
| `agent_error` | `not_the_contract`     | The output is not one JSON document of the contract                      |
| `agent_error` | `credential_in_answer` | The output holds a role's token, whole or its claims part                |
| `agent_error` | `answer_shape`         | `answer` is not the object of the turn                                   |
| `over_budget` | `max_seconds`          | The command did not end within the time                                  |

A turn that does not end `answered` fails its stage. The example completes the turn's
run with the status `failed`, writes nothing from the turn and does not start the
command again. Whatever the outcome, the example ends the command's process group
before it goes on: the termination signal, then the kill signal to what is left, at
most five seconds later.

### What the result records

The result reads `mode: "agent"` and `qualified: null`, whatever its status: an agent
run is one observation, and the qualification is read from a deterministic default run.
`agent.command` names the program's file, without its directory and its arguments, and
`coverage.real_agent_run` reads exercised.

Each stage with a turn, `run_1`, `investigation` and `run_2`, holds `agent_turn`:
`turn`, `role`, `run_id`, the task's `task` object, `outcome` and, for a turn that did
not end `answered`, `reason`. An answered turn adds `answer`, `relied_on`, `models`,
`configuration` and `usage` as the command gave them. The result never holds the
endpoint, the environment, the command's arguments or an output that is no answer.

A check that judges the command's answer, or what the command was served, fails no
stage in an agent run. It is recorded under its stage's `agent_observations` with its
`name`, `outcome` and `detail`:

- `run_1_grade_is_fail`, `run_2_grade_is_pass` and
  `control_unaffected_by_the_correction`: the reports the command wrote.
- `run_N_credit_counts` and `run_N_evidence_read`: the keys the command says it relied
  on.
- `run_N_revision_recorded`, `run_N_served_the_published_copy`,
  `run_1_listed_failed_under_the_reported_revision`,
  `reported_revision_names_the_report`,
  `run_2_listed_passed_under_the_published_revision` and
  `reported_and_published_revisions_differ`: the receipts of the command's labelled
  reads.
- `problem_recorded_by_the_reporter`: the reflection of run 1.

`outcome` is `passed`, `failed` or `not_recorded`. `not_recorded` means the run does not
hold what the check reads: a command that labelled no read leaves no receipt, and a
first report that holds a rate writes no reflection, so the problem report then cites
the run alone. The grade the reviewer sends is the fixture grader's verdict on the
command's report. Every other check says what Loom did and fails its stage as in a
default run.

### The command writes nothing

After each turn the check `<stage>_agent_wrote_nothing` reads the audit log: the team
namespace as the reviewer and the reporter's namespace as the reporter, from the
instant of the turn's `run.begin` row, with `actor` naming the turn's role by its
subject and by `process:<subject>`, the form a memory write's receipt carries. A row of
a request the example sent, and the receipt of the reflection the turn's `run.complete`
wrote, are the example's. Any other row fails the check with `agent_wrote:` and its
event type.

The example sends `run.complete` after the command ended, so a log that shows that row
is not behind the turn. A log that does not show it within the wait fails the check
with `not_visible_in_time`, and so does a server that does not apply the `actor`
filter, with a detail that says so.

The check covers the writes that leave an audit row, a memory write among them. A
document write (`knowledge.upsert`), a problem report (`knowledge.reports.submit`) and
a procedure (`procedure.add`) leave none, so the check does not see them.

### What the reviewer accepts

The scripted reviewer reads each plan built from the command's text before an accept
names it, and holds it to one rule: the `term`, the `aliases` and the `source_column` of
the proposed definition equal the fixture's amended text, and the plan's one citation
reads `found` with a quote that holds the corrected column name. The `body` is the
command's. The check `proposal_meets_the_reviewers_rule` is made at `review` for the
second attempt and at `publication` for the third.

The reviewer cancels a plan that does not meet the rule
(`knowledge.corrections.cancel`). The plan then reads `rejected`, the stage's `rejected`
holds the attempt, no accept is sent for it, nothing is published and the run ends
`failed`. The check's detail names the reason, `proposal_differs_in_a_reviewed_field`,
`citation_not_found` or `quote_lacks_the_corrected_column`, and the hashes of the
proposed and of the reviewed fields, never the proposed text. A close the server
refuses fails the check with `refused_at_close` and the refusal's status and code.
`cleanup` removes what such a run created, as after any failed run.

On each surface:

| Operation                                                                                              | MCP                                               | SDK                                              | CLI                               | Dashboard                                         |
| ------------------------------------------------------------------------------------------------------ | ------------------------------------------------- | ------------------------------------------------ | --------------------------------- | ------------------------------------------------- |
| `run.begin` with `goal`                                                                                | `loom_op`                                         | `agent.client.run.begin(...)`                    | `loom call run.begin`             | none: an agent's own step                         |
| `run.complete` with `run_id`, `status`, `outcome`, `memories_used`                                     | `loom_op`                                         | `agent.client.run.complete(...)`                 | `loom call run.complete`          | none: an agent's own step                         |
| `audit.list` with `namespace`, `event_type`, `since`, `limit`, `cursor`, `actor`                       | none: the op is not served over MCP               | `agent.audit.list(...)`                          | `loom call audit.list`            | Audit log (`/admin/activity`)                     |
| `knowledge.corrections.get` with `correction_id`                                                       | `loom_op`                                         | `agent.client.knowledge.corrections_get(...)`    | `loom corrections show`           | Review queue, Corrections (`/admin/review_queue`) |
| `knowledge.corrections.cancel` with `correction_id`, `reason`                                          | `loom_op`                                         | `agent.client.knowledge.corrections_cancel(...)` | `loom corrections cancel --apply` | Review queue, Corrections (`/admin/review_queue`) |
| `memory.get` with `memory_key`                                                                         | `loom_op`                                         | `agent.client.memory.get(...)`                   | `loom call memory.get`            | Memories (`/memories`)                            |
| `memory.search` with `query`, `namespace_scope`, `search_mode`, `rerank`, `bodies`, `retrieval_budget` | none: an agent searches memory with `loom_search` | `agent.client.memory.search(...)`                | `loom call memory.search`         | Memories (`/memories`)                            |
| `knowledge.get` with `source_uri`                                                                      | `loom_op`                                         | `agent.client.knowledge.get(...)`                | `loom call knowledge.get`         | Library (`/library`)                              |

The first five rows are the calls the mode adds to the example's own, and the last
three are the stand-in's reads. An adapter can use any generated client, or plain HTTP
with `Authorization` and `X-Loom-Run-Id`. The Audit log page shows the rows the check
reads, and sends `actor` when a person narrows its list to one actor.

`tests/unit/test_sdk_example_knowledge_factory_agent.py` runs the mode against a
scripted server, with the stand-in and with commands that misbehave, and
`tests/integration/test_sdk_example_knowledge_factory_agent.py` runs it against a live
one with the stand-in.

## What Loom enforces and what the example arranges

| Property                                                    | Loom                                                                                                                                                                                                                                                                                                                                                                                                          | The example                                                                                                                                                                             |
| ----------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Publication needs `admin` on the namespace                  | Enforced: `memory.promote` and `knowledge.corrections.apply` answer 403 to a `writer`                                                                                                                                                                                                                                                                                                                         | The curator's and the reporter's accept of the plan                                                                                                                                     |
| An approval names the exact text                            | Enforced: `approved_sha256` is the `plan_sha256` the reviewer read, else 409 `PRECONDITION_FAILED` with `current_sha256`                                                                                                                                                                                                                                                                                      | Reads the plan again after a 409 and accepts the hash of that read                                                                                                                      |
| A plan does not replace a revision its author did not read  | Enforced: an item names its target's `version` and `content_sha256`, and a close or an accept on a target that moved is refused ([change plans](../architecture/corrections.md#change-plans))                                                                                                                                                                                                                 | The plan's item names the revision the curator read                                                                                                                                     |
| The approver of a definition is a person                    | Enforced for a plan: `knowledge.corrections.apply` answers 403 to a service account. Enforced where the namespace requires independent review: `memory.promote` answers 403 to a service account; not enforced elsewhere                                                                                                                                                                                      | Preflight requires a person's token for the reviewer, which also sends the first `memory.promote`                                                                                       |
| The approver is not the author                              | Enforced for a plan: 403 with the reason `actor` to the caller who prepared it ([who accepts](../architecture/corrections.md#who-accepts)). Not enforced for `memory.promote`                                                                                                                                                                                                                                 | The curator prepares the plan and the reviewer accepts it; the result shows author and approver                                                                                         |
| A `writer` does not decide a proposal it did not capture    | Enforced: `memory.proposal_decide` answers 403 to a `writer` in a namespace that is not its own; where the namespace is its own (every namespace of a server without sign-in) it decides only the session memories it wrote, and any other key answers `not_writer`                                                                                                                                           | The curator's rejection decides nothing                                                                                                                                                 |
| A proposer's acceptance is never a second reader's          | Enforced by `memory.proposal_decide` ([proposals](../features/memory/writing.md#proposals))                                                                                                                                                                                                                                                                                                                   | The reviewer's acceptance of a note it proposed answers `self_accepted: true`, or 200 with nothing decided where the team namespace requires independent review                         |
| A proposal is not served                                    | Enforced: a `proposed` row is in no search result                                                                                                                                                                                                                                                                                                                                                             | The same search returns the row once it is accepted                                                                                                                                     |
| A `writer` cannot change an active team row without review  | Enforced for a writer who is not a person where the namespace's `review_policy` is `independent`: a write, a promotion, a conflict settlement, a guide save, a rollback, a restore and a consolidation ([the review rule](../features/memory/writing.md#the-review-rule)); not enforced otherwise                                                                                                             | `run --stage review-policy` turns the rule on and sends a service account's write of a new row and its write over the definition; a default run leaves the rule off: a limit, below     |
| Setting the review policy needs `admin` on the namespace    | Enforced: `namespace.register` with `review_policy` answers 403 to a `writer`, and to a service account that holds `admin`: a person who administers the namespace sets it ([the review rule](../features/memory/writing.md#the-review-rule))                                                                                                                                                                 | `run --stage review-policy`: the curator's set is refused for its role. No token of the example is a service account that holds `admin`                                                 |
| The approved definition stays served during review          | Yes while a plan awaits review: a correction writes no memory until its plan is accepted. No after an edit of the source row, which ends governance until the next approval                                                                                                                                                                                                                                   | Compares the search and the definitions list while the plan awaits review with those before it                                                                                          |
| One investigation of the same inputs is one correction      | Enforced: an open of inputs its opener already has open answers that correction with `resumed: true` ([opening and resuming](../architecture/corrections.md#opening-and-resuming))                                                                                                                                                                                                                            | A new client of the curator opens the same inputs                                                                                                                                       |
| A closed plan is final                                      | Enforced: a close with another plan answers 409 `PRECONDITION_FAILED`, and an accept of a `rejected` plan answers 409 with `plan_state`                                                                                                                                                                                                                                                                       | An edited candidate is a rejected plan and a next attempt                                                                                                                               |
| Only its opener and an administrator read a correction      | Enforced: `knowledge.corrections.get` answers anyone else as for an id that does not exist ([who reads a correction](../architecture/corrections.md#who-reads-a-correction))                                                                                                                                                                                                                                  | The reporter's read of the curator's correction equals its read of an id that names none                                                                                                |
| The link from the problem to the correction                 | Held: a report keeps the revision it was filed against and, once resolved, its `resolution_revision` ([knowledge reports](../architecture/knowledge-reports.md))                                                                                                                                                                                                                                              | Files the report and resolves it with the revision the accept published                                                                                                                 |
| The link from missing knowledge to the definition           | Held: a report with no target is resolved by a reference, `resolution_kind` `shared` with the promoted definition's key, and keeps the copy's version the server read                                                                                                                                                                                                                                         | Not run: the example reports a definition that exists                                                                                                                                   |
| One problem is one report                                   | Enforced: the same reporter, kind, target and problem text give the same `report_id`                                                                                                                                                                                                                                                                                                                          | Sends the same `knowledge.reports.submit` twice                                                                                                                                         |
| Only an administrator takes, resolves or dismisses a report | Enforced: `knowledge.reports.update` needs `admin` on the namespace                                                                                                                                                                                                                                                                                                                                           | The reviewer takes and resolves; the curator holds `writer` and calls no report op                                                                                                      |
| A resolution names a newer revision                         | Enforced: 422 with the reason `not_newer` while the target holds no revision newer than the reported one, and `not_served_revision` for a number other than the version `memory.get` serves                                                                                                                                                                                                                   | The reviewer's `resolve` before the correction is refused                                                                                                                               |
| A resolution names a published revision                     | Enforced: 422 with the reason `not_accepted` for a revision that awaits review, and `awaits_promotion` while the shared copy promoted from the row holds other text                                                                                                                                                                                                                                           | Not run: the accept writes the row and promotes it in one call, so no revision of the run awaits its promotion                                                                          |
| The revision a run was served                               | Kept as a read receipt where one is written; `run.reliance` lists it ([what a run read](../features/runs.md#what-a-run-read))                                                                                                                                                                                                                                                                                 | Reads it after each run and compares it with the copy the last promotion wrote; a run with no receipt fails                                                                             |
| An independent grader                                       | Not enforced: `run.grade` takes any `writer`                                                                                                                                                                                                                                                                                                                                                                  | The reviewer's token grades; the audit row shows who called                                                                                                                             |
| No duplicate publication                                    | Enforced for a plan: an accept sent again publishes nothing twice. One that stopped before its outcomes were stored finds the row an item published by its trace and hash; one sent after the plan is `applied` answers 409 `PRECONDITION_FAILED` with `plan_state` and the stored `outcomes` ([retries](../architecture/corrections.md#retries)). Not enforced for `memory.promote`, which is not idempotent | Sends the accept of the applied plan a second time and reads that nothing more was published; any other publication is one call, and one that gets no usable answer is settled by reads |

[Governed definitions in search](../concepts/identities-and-namespaces.md#governed-definitions-in-search)
explains when a definition is governed and how a query matches its term.

## What the example checks

1. Only an administrator publishes, and a `writer` cannot decide a proposal it did not
   capture. The curator's and the reporter's `knowledge.corrections.apply` answer 403,
   the curator's `memory.proposal_decide` decides nothing, and the published definition
   is unchanged after them. The curator's decision is a rejection, which an acceptance's
   need for a person does not refuse: it answers 403, or, where the namespace is the
   curator's own (every namespace of a server without sign-in), `not_writer` for its
   key. A refusal counts only as Loom's 403, which carries the code
   `AUTH_INSUFFICIENT`. After publication `memory.get` names the reviewer as
   the row's `actor`, `memory.lineage` names the reviewer as `promoted_by`, and the
   correction names the curator as `opened_by`. The row is `derived`: its
   `source_trace` is `correction:<correction_id>:definition`, its `source_resource_id`
   the address of the document the plan's item cites, and the promotion's `rationale`
   the same trace.
2. An accept names the plan it approved. A closed plan is final, so the amended text is
   a next attempt: the curator rejects its own plan with `knowledge.corrections.cancel`,
   opens the same inputs again and closes with the amended text. The reviewer's accept
   of the rejected plan answers 409 with `plan_state: "rejected"`, and its accept of the
   next attempt with the first plan's hash answers 409 with `current_sha256`. Before
   the accept that publishes, which is of the third attempt (item 13), the reviewer
   reads the plan, compares its item with the text it accepts and accepts the
   `plan_sha256` of that read.
3. An investigation is one recorded correction. The curator opens it on the revision of
   the row it read and on the source document, records one stage that names both as
   inspected, and closes it with a change plan of one item, whose citation Loom finds in
   the cited revision. The curator's client then stops. A new one opens the same inputs
   and is answered the same correction and plan with `resumed: true`, the curator's
   list holds that one correction, and a close with another plan answers 409 and leaves
   the plan as it was. Only its opener and an administrator read a correction: the
   reporter's `knowledge.corrections.get` answers the same as for an id that names none.
4. Nothing unreviewed is served. A correction writes no memory row, so while the plan
   awaits review the reporter's search still returns the reported revision as governed
   with `term_leg` `complete`, `memory.get` serves that revision, and the definition's
   entry in the definitions list equals the one read before the correction was opened.
   A search answered `term_leg` `timed_out` served no governed definition, and the
   example sends it again within the visibility wait.
5. A proposal is served only once it is accepted. The curator cannot read the
   reporter's namespace. The personal request it writes as a team proposal is listed,
   stays `proposed`, is in no result of a search for its text and is rejected by the
   reviewer with the hash of the entry it read in the list. A second proposal, a team note, is the control: the same search for its
   text does not return it while it is proposed and returns it once the reviewer
   accepted the hash of the entry it read in the list. A proposal's own writer cannot
   accept it: the reviewer proposes a note and accepts it with the hash its write
   answered. The call answers 200 with `decided: 0`, and the key's result reads
   `decided: false` and `status: "proposed"`. The reviewer then rejects the note with
   the same hash, which takes no second person. The check reads these fields and not the reason text.
6. The fresh run is served the published text. Its first search result is governed,
   `term_leg` is `complete`, the served value equals the approved one, and the report
   equals the expected report for week 2.
7. Loom recorded the revision each run was served, and it is the published one. After
   each promotion the reviewer reads the version of the shared copy the promotion wrote.
   After each run the reporter reads `run.reliance`, whose newest version for the
   definition must be that copy's: run 1 was served the copy of the first promotion and
   the fresh run the copy of the correction.
8. The correction leaves a question it does not concern unaffected. The report's title
   and account count rest on the procedure row: both runs read the same revision of it
   and both get that part right.
9. Evidence is three objects per run and none fills in for another: what `run.get`
   reports Loom returned (`returned`), what the client reported it relied on
   (`client_reported`), and the grade with the caller Loom recorded (`graded`). Where
   `run.get` reports the keys the labelled search returned, the check fails unless
   `returned` holds the definition's key.
10. A problem is reported against the revision that was read, in a person's words. The
    fixture holds two texts: `observation`, the reporter's own sentence, which run 1's
    reflection records a stage earlier, and `problem_turn`, what a scripted person says
    about the served definition. The reporter reads the definition's source row and
    files `knowledge.reports.submit` with that read's `version_text` and
    `content_sha256`, the turn unchanged as `problem`, the run in `run_id`, and two
    references as evidence: `run:<run 1>` and `reflection:<run 1>`. The same request sent a second
    time answers the same `report_id`, state and version. The report the reviewer then
    reads names that revision, reads `target_changed: false` and serves both references.
11. Only an administrator takes, resolves or dismisses a report, and a report resolves
    only with a newer revision that readers are served as accepted. The reviewer takes
    the report. Its `resolve` that names the reported revision answers 422
    `VALIDATION_FAILED` with the reason `not_newer` in the error's detail, and the
    report stays `taken` at version 2. Only its reporter and an administrator read a
    report, so the reviewer hands the curator the target the report names and its id;
    the curator reads that revision, opens its correction on the row and the document,
    and calls no report op. After the accept the reviewer resolves the report with the
    `version_text` that `memory.get` served for the row the accept published, and the
    reporter reads its report as `resolved` with that `resolution_revision`.
12. Every link between the stages is typed and says who holds it: `loom`, or `client`
    for a link that is only text the example wrote.
13. An approval does not outlive its evidence. While the second attempt's plan awaits
    review, the reviewer publishes the source document again with one more sentence
    (`knowledge.upsert` on the same address), and the curator reads the revision the
    edit made. The reviewer's accept of that plan, with the plan's own hash, answers
    409 `PRECONDITION_FAILED`. The plan then reads `plan_state: "stale"`, and the
    definition's row and its entry in the definitions list are as before. A stale plan
    is final, so the curator opens the same inputs again: the answer reads
    `resumed: false`, the attempt holds the document at the new revision, and its plan
    cites that revision with the same sentence, which Loom finds there. The reviewer
    accepts this third plan, and the applied plan's citation names the new revision
    with the verdict `found`.
14. A second accept publishes nothing. The reviewer sends the accept of the applied
    plan a second time with the same hash, the one publication the example sends twice. The
    call answers 409 `PRECONDITION_FAILED` with `plan_state: "applied"`, or the
    outcomes of the first accept. After it `memory.get` serves the same `version_text`
    and `content_sha256`, `memory.lineage` names the same `promotion_event`,
    `memory.history` lists the same rows and the correction holds the same `outcomes`
    as before it. The audit log holds one `knowledge.corrections.apply` row for each
    accept the server answered with a success, each naming the reviewer: one row when
    the second accept was refused. The example reads the log once it shows the
    report's resolution, a write later than both accepts.
15. A personal request stays personal, shown from Loom's own records and not from what
    the client sent. Before the person's turn the team namespace and the reporter's
    own namespace each list no report (`knowledge.reports.list` with no filter, read by
    an administrator of the namespace: a report lives in the namespace of its target),
    and after it the team namespace lists the one report, about the definition, and
    the reporter's own lists none. The audit log holds no memory write by the reporter
    in the team namespace but its reflection: the reviewer reads `audit.list` for the
    reporter's two actors, the subject and `process:<subject>`, from the row of the
    definition's first write on, and every `memory.set`, `memory.update`,
    `memory.update_by_id`, `memory.bulk_set` and `memory.revision` row it holds must
    name `reflection:<run 1>`. That row must exist: run 1's `run.complete` writes the
    reflection as the reporter, so a read that finds no row has not matched the
    reporter's rows and fails. The read starts at a row Loom wrote, which keeps out a
    row an earlier run left under a reused namespace name, and waits until the log
    shows that row; when it never does, the check on the reporter's rows is not made
    and the stage lists it in `not_made`. A page whose answer names `actor` in
    `ignored_args` came from a build that did not filter, and fails its check. The
    reporter's `memory.get` of the request's key in the team namespace, under its own
    agent name and under `-`, finds nothing. A read by key that finds no row of the
    agent it names falls back to the row of any agent, so the two reads cover every
    agent's row of the key; the proposal of the request the `review` stage makes is
    written after them. The proof covers reports and memory rows: a document write
    leaves no audit row of its own.
16. Each graded run is listed under the revision it was served. The reviewer reads
    `run.revision_runs` for the definition: run 1 is listed with the grade `fail`
    under the revision that holds the reported version, whose `reports` name the
    report, and the fresh run with the grade `pass` under the revision that holds the
    published version. The two are different revisions, so the failed grade is not
    read as one of the published text
    ([what an item's revisions were served to](../features/runs.md#what-an-items-revisions-were-served-to)).

`tests/unit/test_sdk_example_knowledge_factory.py` runs the example against a scripted
server, and `tests/integration/test_sdk_example_knowledge_factory.py` against a live
one, where it also compares the result with the fixture's `expected.json`.

## Check it yourself

With the names and ids of the result file, each read as the token named:

1. `run.get` on run 1 (any of the three): `grade` is `fail`, and `memories_used` holds
   the definition's and the procedure's keys.
2. `memory.get` on `reflection:<run 1>` with agent `kf-reporter` (any): `what_failed`
   holds the reporter's observation, the fixture's `observation`, and not the person's
   turn, which the report holds as `problem`.
3. `memory.provenance` on `definition/active-account` with agent `-` (any):
   `source_class` is `derived`, `source_trace` is `correction:<correction_id>:definition`
   with the last id of `ids.correction_ids`, and `source_resource_id` is the source
   URI. Then `knowledge.get` on that URI: the `doc_id` of `ids`, and `revision` 2, the
   one the edit made.
4. `knowledge.corrections.get` with that correction id (curator or reviewer):
   `opened_by` is the curator, `plan_state` is `applied`, and the plan's one item holds
   the published text as `proposed` and one citation of the source URI at `version` 2
   whose `verdict` is `found`. The same read as the reporter answers `found: false`.
   `knowledge.corrections.list` (curator): the three ids of `ids.correction_ids`. The
   first of them reads `plan_state` `rejected` and the second `stale`.
   `knowledge.corrections.get` with the second id (curator or reviewer): its `outcomes`
   hold the reason for the item, and its citation names `version` 1.
5. `memory.lineage` on the definition with agent `-` and `scope: "shared"` (any):
   `promoted_by`, `promotion_event`, and the trace of step 3 as `rationale`.
6. `audit.list` with `event_type` `knowledge.corrections.apply`, then `run.grade`
   (reviewer): who called each, by request id. A refused accept writes no row, so the
   accepts hold one row where the second accept was refused.
7. `memory.search` for "What is an active account?" (any): the first result has
   `governed: true`. `memory.definitions.list` (reviewer): `verdict` is `governed`.
8. `run.get` on run 2 (any): `grade` is `pass`.
9. `run.reliance` on each run (any): the item of `definition/active-account` reads
   `reported` and lists one revision. Its highest version is the one the run's stage
   names.
10. `memory.search` for the same question with `scope: "shared"` and `min_body_chars: 1`
    (any): `term_leg` is `off`, and the hit of `definition/active-account` carries the
    `version` the accept's promotion wrote, the one run 2's stage and the `copy` of
    the `publication` stage name. The version is a number above 2^53: read it with a
    client that keeps integers whole, such as Python.
11. `knowledge.reports.get` with the `report_id` of `ids` (reviewer or reporter): `state`
    is `resolved`, `target_version_text` is the version the `report` stage names and
    `resolution_revision` the one the `publication` stage names. `knowledge.reports.list`
    with `target_key` `definition/active-account` (reviewer): that one report.
12. `memory.history` on `definition/active-account` with agent `-` (any): two rows, the
    first revision and the published one, whose `source_trace` is the trace of step 3.
    The rejected plan, the stale plan and the second accept wrote none.
13. After a run with `--transport mcp`: `run.reliance` on the run of `runs.mcp_run`
    (any): the item of `definition/active-account` lists the version run 2's stage
    names. `run.get` on that run (any): `metadata.session_run` is the run the stage's
    `revisions.mcp.filed_under` names.
14. `audit.list` with `namespace` the team namespace, `actor` the reporter's subject
    and `process:` followed by it, and `since` a time before the run began (reviewer):
    the rows whose `event_type` is a memory write name `reflection:<run id>` as
    `memory_key` in their `subject`, one key for each run that left a reflection, and
    none names `preference/percent-format`. `knowledge.reports.list` with no filter
    (reviewer): the one report of step 11. The same read of the reporter's namespace
    (reporter): no report.
15. `run.revision_runs` with `kind` `memory` and `key` `definition/active-account`
    (reviewer): two revisions. The one whose `versions` hold the version run 1's stage
    names lists run 1 in `runs_listed` with `grade` `fail`, and its `reports.ids` hold
    the `report_id` of `ids`. The one whose `versions` hold the version run 2's stage
    names lists run 2 with `grade` `pass`. The same read as the reporter answers no
    `reports`: only an administrator of the namespace is served them.

## The result document

| Field             | Holds                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| ----------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `mode`            | `deterministic`: every role is scripted; `agent` in a run with `--agent-cmd`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `status`          | `passed`, `failed`, `not_ready` or `unavailable`; `running` in a file whose run did not reach its end                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `qualified`       | True when the run passed and every gating coverage entry is exercised, which a run of the case `correction` that passed does; false when it did not pass; `null` for a run of another case than `correction`, whose entries alone gate, and for a run with `--agent-cmd`, whatever its status                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `agent`           | Only in a run with `--agent-cmd`: `command`, the file name of the program, without its directory and its arguments                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `case`            | The case the run ran: `correction` unless `--case` named another                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `transport`       | `http`, or `mcp` in a run with `--transport mcp`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `stages_selected` | The opt-in stages `--stage` selected, in run order; an empty list in a run without the flag                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `run`             | The run's id and marker, the base URL without any `user:password@`, the org, the two namespaces and the three subjects; in a case that creates collections, their names as `collections`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `stages`          | Each stage's status and request ids; a `revision` where the stage read one; for `report` the `reported` and the `served` revision, the `handoff`, the target and the report id the reviewer hands the curator, `personal_request` and `not_made`; for `investigation` and `publication` the `correction`, its id with the plan's hash and state; for `review` the three attempts as `corrections` and the server's reason for the stale one as `stale_reason`; for `publication` how the second accept ended as `second_accept`; for `setup` and `publication` the `copy` the promotion wrote; for the two runs `served` and the `revision` Loom recorded; for `evidence` the two runs by revision as `revision_outcomes`; for `mcp_run` the session's id, the protocol version, `served`, the `revisions` of both transports, `not_made` and the `report_id` of the first report, which the repeated submit must answer; in a run with `--agent-cmd`, for each stage with a turn its `agent_turn`, and for a stage with an observed check its `agent_observations` ([With an agent command](#what-the-result-records)); for an opt-in stage the fields its section of [the cases page](knowledge-factory-cases.md#opt-in-stages) lists |
| `runs`            | Per run: the report, the control question, `returned`, `client_reported`, `graded`; after `--transport mcp` also `mcp_run`: the MCP run's id, numbers and report                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `reach`           | For the reporter's token, named in `role`: per transport the stage and each operation it called, with `answered`, over MCP its `tool`, and the `code` of one that was not answered ([Over MCP](#over-mcp))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `links`           | Problem, correction, source, review, published revision, later run and outcome: a typed `ref`, `held_by` and the `read` that shows it                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `observations`    | Empty: a correction writes no row before its plan is accepted, so the run has no review window to observe                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `coverage`        | What this run exercised, and for each entry it did not, the flag that runs it or the word for what is not built                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `checks`          | Every check, with its stage and a detail; a refusal, a grade, the search during review and the audited accept name their request id                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `ids`             | The `doc_id` of the source document's newest revision, the two promotion events, the report's id and, as `correction_ids`, the ids of the rejected, the stale and the applied attempt                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `cleanup`         | `not_run`, `completed` or `failed`; after a cleanup also `erasures` and `remains`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |

A revision is the source row's `version_text` and `content_sha256` from one
`memory.get`, with `read` saying which. The version is a decimal string: as a number it
is above 2^53, which a reader holding doubles rounds.

The two run stages hold another kind of revision. A governed hit carries no version
and no hash. Loom keeps the revision each labelled read held as a read receipt under
the run's `run_id`, and `run.reliance` lists the versions a run was served
([what a run read](../features/runs.md#what-a-run-read)). Once a run is closed and
graded, the reporter reads its report, the run prints one line for each item of it,
and the stage's `revision` holds the newest version listed for the definition, with
no hash: the op answers none.

That version names the namespace's shared copy, the row a governed hit is served from
([the version and the hash](../architecture/read-receipts.md#the-version-and-the-hash)).
A promotion writes the copy at a version of its own, so it differs from the
`version_text` of the source row, and `memory.promote` does not answer it. The
reviewer reads it after each promotion with a `memory.search` of the shared scope
whose term leg is off: `scope: "shared"` and `min_body_chars: 1`, a floor that drops
no row with a text and
[turns the leg off](../concepts/identities-and-namespaces.md#governed-definitions-in-search).
The hit is then the copy's search document. Its `version` is that document's, which a
promotion writes at the copy's version, and its text is the copy's under the
`bodies: "unit"` every search of the example sends. A promotion writes the copy and
then its search document, so the read is repeated until the hit holds the approved
text at a version other than the `copy` of the promotion before, and the `setup` and
`publication` stages keep the version as `copy`. A search hit holds the version as a
number, which the Python client reads whole; the result holds it as decimal text.
`memory_type` does not select the copy: `memory.search` takes no `definition` type.

The `report` stage prints two revisions of the definition, each with the `read` it
came from. `reported` is the source row's, from the `memory.get` before the report: the
version and the hash the report was filed with. `served` is what run 1's receipt
holds, read again in this stage with `run.reliance`, or `not_recorded` when the answer
lists no version for the key. The two name different rows, the source row and the
shared copy a governed hit is served from, so their versions differ in every passing
run. The stage prints no other revision of the key, and never the row's latest.

Its `personal_request` holds what the stage read about the reporter's personal
request: under `reports` the number of reports each of the two namespaces listed
`before` and `after` the person's turn, `reader_writes_in_the_team_namespace` with the
distinct keys of the reporter's memory-write rows in the audit log, the run's id
written as `run_1`, or `not_read` when the log did not show the definition's first
write, `found_in_the_team_namespace`, and `covers`, which says what the proof covers:
reports and memory rows. `not_made` lists a check the stage could not make.

On each surface:

| Operation                                                          | MCP                                 | SDK                                        | CLI                                | Dashboard                                     |
| ------------------------------------------------------------------ | ----------------------------------- | ------------------------------------------ | ---------------------------------- | --------------------------------------------- |
| `knowledge.reports.list` with `limit`                              | `loom_op`                           | `agent.client.knowledge.reports_list(...)` | `loom call knowledge.reports.list` | Review queue, Reports (`/admin/review_queue`) |
| `audit.list` with `namespace`, `since`, `limit`, `cursor`, `actor` | none: the op is not served over MCP | `agent.audit.list(...)`                    | `loom call audit.list`             | Audit log (`/admin/activity`)                 |
| `memory.get` with `memory_key`                                     | `loom_op`                           | `agent.client.memory.get(...)`             | `loom call memory.get`             | Memories (`/memories`)                        |
| `run.reliance` with `run_id`                                       | `loom_op`                           | `agent.client.run.reliance(...)`           | `loom history run`                 | Runs (`/runs`)                                |

The report list serves every report of a namespace to its administrators and a caller
its own. The Audit log page shows the rows the stage reads, and sends `actor` when a
person narrows its list to one actor.

Each run's `served_the_published_copy` check then compares the two: the newest version
`run.reliance` lists for the definition must be the `copy` of the last promotion
before the run.

The report can list a second, older version in the same revision. A search that
answers before the term leg serves the copy returns the source row as an ordinary hit,
and the reporter searches again. The row holds the same content at its own version,
so the report lists one revision under both versions, and the newest is the copy's.

A receipt is written after its read answered, and the receipts of two searches can be
written apart, so the reporter repeats the read of the report for up to 10 s, until
its newest version is the copy's. The source row's version alone does not end the
wait. A report that still lists no version for the definition is not filled in from
another read: the stage prints `revision: "not_recorded"`, its `revision_recorded`
check fails and the run ends `failed`. A report whose newest version is not the
copy's fails `served_the_published_copy`, and the stage holds the version it lists.
A deployment writes no receipt while `LOOM_READ_RECEIPTS_ENABLED` is off or a replica
of an older build serves, and in the other cases of
[what gets none](../architecture/read-receipts.md#what-gets-none).

The `evidence` stage holds `revision_outcomes`: under `reported` the version run 1
was served, its `run_id`, the `grade` the listing holds for it and the `report_id` the
revision names, and under `published` the same for the fresh run, without a report.
The version under `reported` is the one run 1's stage read from the run's receipt,
which the `report` stage reads again as `served`; the version that stage prints as
`reported` is the source row's. The entry's `read` names the fields each value was
read from. Both come from one answer of
`run.revision_runs`, which the reviewer repeats for up to 10 s, until both runs are
listed with a grade and the report is named: a receipt and a grade are written after
the calls that cause them. A value the answer does not hold reads `not_recorded` and
is filled in from no other read. Where the answer serves no `reports`, the reviewer
reads the report with `knowledge.reports.get`, the check passes when the report's
`target_version_text` is a version of the reported revision, and `read` names that
read. Where the report is listed under a third revision, the one of the source row it
was filed against, `read` ends with `; the report under the row's revision`.

`returned` holds what `run.get` reports and nothing else. It reads `not_recorded` unless
the server keeps the search trace log (`LOOM_SEARCH_TRACE_LOG_ENABLED`); it then lists
the keys the run's labelled search returned, and the run's evidence check fails when the
definition's key is not among them once the wait is spent. `recalled: -1` on `run.get`
means that it holds no count, not zero
([runs](../features/runs.md#recalled-is-not-relied-on)).

## Coverage

| Entry                                                                                                | Exercised by                               | Needs                                                                                                                                                                 |
| ---------------------------------------------------------------------------------------------------- | ------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `run_1`, `report`, `investigation`, `review`, `publication`, `run_2`, `evidence`, `control_question` | `--case correction`                        |                                                                                                                                                                       |
| `revision_receipts`, `repeated_report`, `curation_pass`, `interrupted_pass_retry`                    | `--case correction`                        |                                                                                                                                                                       |
| `stale_source_refusal`, `duplicate_publication_guard`                                                | `--case correction`                        |                                                                                                                                                                       |
| `revision_outcomes`                                                                                  | `--case correction`                        | does not gate                                                                                                                                                         |
| `real_agent_run`                                                                                     | `--agent-cmd`                              | does not gate                                                                                                                                                         |
| `mcp_path`                                                                                           | `--transport mcp`                          | does not gate                                                                                                                                                         |
| `review_policy`                                                                                      | `--stage review-policy`                    | does not gate                                                                                                                                                         |
| `revoked_access`                                                                                     | `--case two-source --stage revoked-access` | does not gate                                                                                                                                                         |
| `recurrence`                                                                                         | `--stage recurrence`                       | does not gate                                                                                                                                                         |
| `skills`                                                                                             | `--stage skill`                            | does not gate                                                                                                                                                         |
| `stewardship`                                                                                        | `--stage stewardship`                      | does not gate                                                                                                                                                         |
| `source_schema_check`                                                                                | nothing yet                                | `registered_database_source`: a check of data-access guidance against a registered database source ([schema checks](../architecture/schema-checks.md)); does not gate |
| `required_suite`                                                                                     | `--stage required-suite`                   | does not gate                                                                                                                                                         |
| `two_source_report`, `audience`                                                                      | `--case two-source`                        | does not gate                                                                                                                                                         |
| `disputes`                                                                                           | `--case dispute`                           | does not gate                                                                                                                                                         |
| `use_guidance`                                                                                       | `--stage use-guidance`                     | does not gate                                                                                                                                                         |

An entry reads exercised in a run that ran its checks. In any other run its `needs`
names the flag that runs it, such as `--case correction` in a run of another case and
`--transport mcp`, `--agent-cmd`, `--stage recurrence`, `--stage use-guidance`,
`--stage stewardship`,
`--stage skill`, `--stage required-suite` or `--stage review-policy` in a default run
without it, or the word for what is not built, the first word of the table's `Needs`
cell. An opt-in stage
of another case is named with its case, as `--case two-source --stage revoked-access`,
and its entry lists under `transports` the transports its checks were made on. The
example does not register a database source, so `source_schema_check` names one. Only
the entries of the case `correction` gate `qualified`.

`curation_pass` is the investigation as a recorded correction, and
`interrupted_pass_retry` the open of the same inputs by a new client after the
curator's stopped. `stale_source_refusal` is the accept refused after the source
document changed, which stores the plan `stale`, and `duplicate_publication_guard` the
second accept of the applied plan, which publishes nothing.

`revision_outcomes` is the two graded runs read by revision: the failed run under the
reported revision with its report, and the passing run under the published one. The
`evidence` stage of the default loop runs it. `recurrence` is a failure of the
published revision: a third run that is served it is graded `fail`, a second report
names the resolved one as related, and both are listed under the published revision
while the first report stands as it was. The opt-in stage
[`recurrence`](knowledge-factory-cases.md#recurrence) runs it.

`two_source_report` is a report whose two parts are cited from two collections, with a
third collection that adds nothing. `audience` is a reply whose audience changes
([audience-scoped retrieval](audience-scoped-retrieval.md)): the same reader gets
another reply when the audience holds the third collection. The
[two-source case](knowledge-factory-cases.md#two-sources) runs both.

`revoked_access` is a reader whose grant on one collection is revoked between two runs:
its next answer equals the answer of a reader who never held the grant, and its new run
holds no receipt under that collection. The opt-in stage
[`revoked-access`](knowledge-factory-cases.md#a-revoked-grant) of the two-source case
runs it, and with `--transport mcp` shows the same over MCP: its `transports` then
names `mcp` beside `http`.

`stewardship` is a steward and a dated review of the corrected definition
([stewardship](../features/memory/history-and-provenance.md#stewardship)). The opt-in
stage [`stewardship`](knowledge-factory-cases.md#stewardship) runs it.

`skills` is a [packaged skill](../features/skills.md) of the team namespace that is
saved, published and updated: a draft is served to no fetch, a run that fetches the
skill holds a read receipt of the revision it was served, and an update is served only
after its own publication. The opt-in stage
[`skill`](knowledge-factory-cases.md#skill) runs it.

`required_suite` is a [regression suite](../features/regression-suites.md) that is
required for a key of the team namespace: the acceptance of a proposal on that key is
held while its text has no results, a failed result or a passing result for other text,
and is admitted once the exact text has a passing result. The opt-in stage
[`required-suite`](knowledge-factory-cases.md#required-suite) runs it.

`review_policy` is a team namespace that requires independent review
([the review rule](../features/memory/writing.md#the-review-rule)): a service account's
write of a new shared row is stored as a proposal, its write over the published
definition is refused, and a person's write is stored as before. The opt-in stage
[`review-policy`](knowledge-factory-cases.md#review-policy) runs it.

`use_guidance` is the
[use guidance](../features/memory/history-and-provenance.md#using-retrieved-guidance)
on what a search serves: every hit of the reader's two searches carries a step with its
reasons, and a note reads as a lead until a person has reviewed it. The opt-in stage
[`use-guidance`](knowledge-factory-cases.md#use-guidance) runs it.

`disputes` is a name that two definitions hold with different texts
([definitions that differ](../concepts/identities-and-namespaces.md#definitions-that-differ)):
the name reads `suspected`, then `allowed` once an administrator records that both
apply, and `suspected` again after an edit of either text. The
[dispute case](knowledge-factory-cases.md#a-dispute) runs it.

## Clean up, and what remains

```sh
python sdk/python/examples/knowledge_factory.py cleanup --result kf-result.json \
  --accept-org-cache-loss
```

`cleanup` needs the result file, the run's base URL and the reviewer's and the
reporter's tokens; it has no flag for the curator's. It erases the two namespaces of
the run with `erasure.request`, each with the token that holds `admin` there, and
waits for `erasure.status` to read `completed` with no residue
([erasure](../features/memory/retention-and-erasure.md#erasure)). After a run of a case
that created collections it first deletes those, as
[the cases page](knowledge-factory-cases.md#clean-up-and-what-remains) describes.

It refuses, with no erasure request sent:

- a `--result` path that holds no file, or a file that is not a result file
- a call without `--accept-org-cache-loss`: an erasure also deletes the org's replay
  cache and its cached query vectors, which is why the org must be disposable
- a base URL or one of the two tokens that is not set, a base URL other than the one
  the result file records, each compared without `user:password@`, and one that is
  not an http or https URL with a host and no `user:password@`
- a namespace whose tags lack the marker in the result file

`cleanup` asks for the erasure of each namespace once, however many times it runs.
The erasure runs inside its request, so `cleanup` writes an entry for the namespace to
the result file before it sends the request, with status `requested` and no id, and
the erasure's id as soon as the request answers. A request that gets no usable answer
may have erased: no response, a 5xx, or a 2xx whose body is not the server's JSON,
such as a proxy's page. `cleanup` then reads the erasure's id from `erasure.list` and
sends no second request. When the ledger shows no erasure of the namespace, the pass
ends `failed` and a later pass reads the ledger again. To have the erasure asked for
again, remove that namespace's entry from `erasures` in the result file. A request
the server refused with a 4xx erased nothing and leaves no entry.

A later `cleanup` reads the status of the erasures the file records and sends no
request for them, also after a pass that failed. An `erasure.status` answer that does
not find the erasure is read again, for as long as one that reads `in_progress`, and
replaces nothing the file records. `cleanup` exits 0 when every erasure completed
with no residue, 1 when one did not or a namespace the run registered is absent, and
3 when it refused.

What remains, as the result's `remains` lists it: the registry rows of both
namespaces, the admin grants their registration wrote, the reviewer's provisioned
namespace with its grant, the audit rows, and the erasure ledger rows. The run's
corrections go with the team namespace
([erasure](../architecture/corrections.md#erasure)).

## What the agent host runs

Loom holds the knowledge, its review state and each run's evidence. The loop around
them runs in the agent host. In the example a script plays every part.

| Part                                   | The host                                                                                                                                                          | Loom                                                                                                                                                                                                           |
| -------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The reporting agent, on a schedule     | Starts each run, labels its reads with it, reports what it relied on                                                                                              | `run.begin`, `run.complete` with `memories_used` ([runs](../features/runs.md))                                                                                                                                 |
| The report of a problem                | Files it against the revision the agent read, with the run as evidence; maintainers work the queue                                                                | `knowledge.reports.submit`, `knowledge.reports.list`, `knowledge.reports.update` ([knowledge reports](../architecture/knowledge-reports.md))                                                                   |
| The sweep that finds work              | Lists failed and ungraded runs, and questions no source answered                                                                                                  | `run.list` with `grade`; [`knowledge.gaps.list`](../features/knowledge.md#knowledge-gaps) where it is on                                                                                                       |
| The sweep of failed grades by revision | For a key with failed runs, reads which revision each graded run was served, and the reports each revision names                                                  | `run.revision_runs` with `kind` and `key`: `runs_listed`, `grades`, and for an administrator `reports` ([what an item's revisions were served to](../features/runs.md#what-an-items-revisions-were-served-to)) |
| The curator                            | Reads the reported revision and the source document, records what it inspected and proposes the text with its citation; after a stop, opens the same inputs again | `knowledge.corrections.open`, `knowledge.corrections.checkpoint`, `knowledge.corrections.close` with a change plan ([corrections](../architecture/corrections.md))                                             |
| The reviewer                           | Reads the plan and accepts the hash of that read                                                                                                                  | `knowledge.corrections.get`, `knowledge.corrections.apply`, which writes the row as the reviewer's and promotes it ([accepting a plan](../architecture/corrections.md#accepting-a-plan))                       |
| The evaluator                          | Decides each grade and names itself in `source`                                                                                                                   | `run.grade` records the grade and its caller, and judges nothing                                                                                                                                               |
| The display of what an answer used     | Shows the keys a run reported and, where listed, those its search returned                                                                                        | `run.get`: `memories_used`, `recalled_keys`; `run.reliance`: the versions served                                                                                                                               |

The correction calls of the curator and the reviewer, the read of a row's history and
the read of its runs by revision can be made without the script.

On each surface:

| Operation                                                                                | MCP                                                  | SDK                                                  | CLI                                          | Dashboard                                           |
| ---------------------------------------------------------------------------------------- | ---------------------------------------------------- | ---------------------------------------------------- | -------------------------------------------- | --------------------------------------------------- |
| `knowledge.corrections.open` with `inputs`                                               | `loom_op`                                            | `agent.client.knowledge.corrections_open(...)`       | `loom call knowledge.corrections.open`       | none: a host's own step                             |
| `knowledge.corrections.checkpoint` with `correction_id`, `stage`, `outcome`, `inspected` | `loom_op`                                            | `agent.client.knowledge.corrections_checkpoint(...)` | `loom call knowledge.corrections.checkpoint` | none: a host's own step                             |
| `knowledge.corrections.close` with `correction_id`, `result`, `reason`, `plan`           | `loom_op`                                            | `agent.client.knowledge.corrections_close(...)`      | `loom call knowledge.corrections.close`      | none: a host's own step                             |
| `knowledge.corrections.get` with `correction_id`                                         | `loom_op`                                            | `agent.client.knowledge.corrections_get(...)`        | `loom corrections show`                      | Review queue, Corrections (`/admin/review_queue`)   |
| `knowledge.corrections.list`                                                             | `loom_op`                                            | `agent.client.knowledge.corrections_list(...)`       | `loom corrections list`                      | Review queue, Corrections (`/admin/review_queue`)   |
| `knowledge.corrections.cancel` with `correction_id`, `reason`                            | `loom_op`                                            | `agent.client.knowledge.corrections_cancel(...)`     | `loom corrections cancel --apply`            | Review queue, Corrections (`/admin/review_queue`)   |
| `knowledge.corrections.apply` with `correction_id`, `approved_sha256`                    | none: a session that read a plan does not publish it | `agent.client.knowledge.corrections_apply(...)`      | `loom corrections accept --apply`            | Review queue, Corrections (`/admin/review_queue`)   |
| `memory.history` with `memory_key`                                                       | `loom_op`                                            | `agent.client.memory.history(...)`                   | `loom history versions`                      | Memories, a memory's history (`/memories`)          |
| `run.revision_runs` with `kind`, `key`                                                   | `loom_op`                                            | `agent.client.run.revision_runs(...)`                | `loom call run.revision_runs`                | Memories, a memory's Served revisions (`/memories`) |

## Limits

- **A `writer` can end governance.** Any `writer` of the namespace can edit a
  definition's source row, which stops it being served as governed, and can write an
  active team row without a proposal. Where the namespace's `review_policy` is
  `independent`, this holds for a person only: a service account's `memory.set` of a
  new shared key is stored as a proposal, and its write over a shared fact is refused.
  `run --stage review-policy` turns the policy on and shows the server holding both
  writes ([Review policy](knowledge-factory-cases.md#review-policy)).
- **A service account can publish with `memory.promote`.** Loom requires `admin` for
  `memory.promote`, not a person, and not someone other than the author. The accept of
  a plan requires both, and so does the acceptance of a proposal where the namespace's
  `review_policy` is `independent`; where it is `off`, a person accepts their own
  proposal from the dashboard, the CLI or an SDK.
- **The plan names no report.** A plan's item can name the reports it resolves, which
  the accept then resolves ([reports](../architecture/corrections.md#reports)). The
  example's plan names none: the reviewer resolves the report with
  `knowledge.reports.update` after the accept.
- **Another form of the term is a silent miss.** A term matches at word edges, and a
  word in capitals only as written. A query that names another form is answered with
  `term_leg` `complete` and no governed hit. `governed` is on a hit only when true.
- **After a 409 on an accept, read the plan again.** Never send `current_sha256` back
  unseen: it names a plan the approver has not read.
- **A call a rate limit refuses is sent again** after the wait the refusal names, for
  up to 15 seconds of waits a call. Loom answers 429 `RATE_LIMITED`, over MCP a tool
  result with that code, before the call runs, so the refused call wrote nothing. A
  refusal that outlasts the waits fails its stage. The SDK waits out a 429
  `SERVER_BUSY` the same way: a server process at one of its in-flight limits
  answers it before the call runs. No other refusal, and no call that got no usable
  answer, is sent again.
- **A publication that gets no usable answer is settled by reads**, never by sending it
  again: no response, a 5xx, or a 2xx whose body is not the server's JSON. After the
  first `memory.promote` the example reads the definitions list, the source row and
  the lineage until they show the promotion. Only the lineage names it, by its
  rationale: the row held the approved hash before. After a
  `knowledge.corrections.apply` it reads the correction and the definition until the
  plan is `applied` and the row holds the accepted text. When the wait is spent the
  run ends `failed` and names the plan's state and whether the row holds that text.
  The same accept sent a second time publishes nothing twice: it goes on from the
  outcomes the first one stored, and answers 409 `PRECONDITION_FAILED` with those
  outcomes once the plan is `applied`
  ([retries](../architecture/corrections.md#retries)). The example sends it once, on
  purpose, after the plan is applied, and a second accept that gets no usable answer is
  settled by the same reads and not sent a third time. The accept after the source
  edit is settled by the plan's state: `stale` means it was refused, and `applied`
  fails the run. Any other write that ends this way fails the run and is not sent
  again.
- **The correction ops need a build that serves them, on every replica.** A deployment
  without one of the seven `knowledge.corrections.*` ops ends the run `unavailable` in
  preflight, before any write. A close that answers 422 with the reason
  `type_not_supported` ends it `unavailable` at `investigation`: the deployment takes
  no plan item for a definition, and no request field shows that in preflight. While a
  live replica runs a schema below the migration that adds the corrections table, the
  correction writes answer 503 with `retry_after_s: 30`, and a run that reaches the
  `investigation` stage ends `failed` there. Run the example once the rolling upgrade
  is done ([rolling upgrades](../architecture/corrections.md#rolling-upgrades)).
- **`grade_source` is text the caller sent.** The audit row says who graded.
- **The report stage needs every replica on the reports migration.** While a live
  replica runs a schema below the migration that adds the reports table,
  `knowledge.reports.submit` and `knowledge.reports.update` answer 503. A run that
  reaches the `report` stage then ends `failed` there, after `setup` registered both
  namespaces, whose names are spent. Run the example once the rolling upgrade is done
  ([rolling upgrades](../architecture/knowledge-reports.md#rolling-upgrades)). A run
  of any case that ends `unavailable` or `failed` after `setup` lists the namespaces
  and the collections it created in its result file, and `cleanup` removes them.
- **The copy's version is read by a search.** `memory.promote` and `memory.lineage`
  answer no version of the shared copy, and `memory.get` serves the source row. The
  example reads the copy with a `memory.search` of the shared scope, so the read
  depends on the ordinary legs returning the definition for the question that names
  its term. The hit's version is its search document's. A search document the
  embedding worker filled after a promotion's inline embedding failed sits one
  version above its copy, and the run then fails `served_the_published_copy`.
- **A run with no receipt fails.** The example needs a deployment that writes read
  receipts: a report that lists no version for the definition ends the run `failed`.
- **A key's grade counts span its revisions.** Grades are counted against each key a
  run relied on, so the key's counts hold run 1's failure after the correction
  ([graded runs](../features/runs.md#graded-runs)). Which revision each graded run was
  served is a read of its own, `run.revision_runs`, which the `evidence` stage makes.
  It lists a run under a revision only where the run's labelled read left a receipt.
- **An agent run is one observation, not a rate.** A run with `--agent-cmd` shows what
  one command did once. Its result reads `qualified: null`, and its observations say
  how the command's reports and reads compare with the fixture's. Whether an agent
  does this reliably is measured over many runs, which the example does not make.
- **A session's own run stays open.** The MCP stage does not end its session, so the
  run the server opened for it stays `active` until the idle sweep closes it. `cleanup`
  erases it with the team namespace.
- **An MCP answer leaves out empty fields.** A field whose value is null, an empty
  string, an empty list or an empty object is absent from an answer over MCP, except a
  list at the top level of the answer, a list of rows such as `results` and the
  `coverage` block of an answer such as `run.reliance`'s, which stays whole, and a hit
  of the search carries no version. The MCP stage reads an absent field as empty and
  takes the version from `run.reliance`.
- **Minted, flat tokens only.** The tokens come from `loom mint-token` with
  `--namespaces` and `--roles`. Preflight refuses a token minted with
  `--namespace-role`. A token minted with a `--read-scope` below the namespace fails
  the run: Loom refuses it `memory.promote`, `run.reliance` and every
  `knowledge.reports.*` op, and bounds its reads to one user or session
  ([read scope](../concepts/identities-and-namespaces.md#read-scope-inside-a-namespace)).
  A reviewer signed in through an identity provider, and a token pinned to one user,
  are not covered by the example's tests.
- **Preview ops.** The example calls these ops that the [status page](../reference/status.md) lists as preview:
  - marked `experimental`: `memory.definitions.list`, `memory.promote`, `memory.lineage`, `memory.history`, `memory.proposals`, `memory.proposal_decide`, `knowledge.upsert`, `knowledge.reports.submit`, `knowledge.reports.get`, `knowledge.reports.update`, `knowledge.reports.list`, `knowledge.corrections.open`, `knowledge.corrections.checkpoint`, `knowledge.corrections.close`, `knowledge.corrections.get`, `knowledge.corrections.list`, `knowledge.corrections.cancel`, `knowledge.corrections.apply`, `run.reliance`, `run.grade`, `run.revision_runs`, `search.query`, `audit.list`, `erasure.status`, `erasure.list`, in the case `two-source` `collection.create`, `collection.list`, `collection.delete` and, for its stage `revoked-access`, `grants.revoke`, in the case `dispute` `memory.definitions.disputes`, with `--stage stewardship` `stewardship.assign`, `stewardship.list`, `stewardship.review`, `stewardship.get`, with `--stage skill` `skill.save`, `skill.get`, `skill.decide`, `skill.usage`, and with `--stage required-suite` `knowledge.suites.publish`, `knowledge.suites.submit_results`, `knowledge.suites.results`

## Related

- [Build a knowledge factory](../use-cases/knowledge-factory.md): documents, lessons
  and the walkthrough.
- [Identities and namespaces](../concepts/identities-and-namespaces.md#agent-written-rows-and-the-shared-layer):
  the shared layer and governed definitions.
- [Runs](../features/runs.md): reliance, grades and what `run.get` returns.
- [Tokens and grants](tokens-and-grants.md): minting tokens and roles.
