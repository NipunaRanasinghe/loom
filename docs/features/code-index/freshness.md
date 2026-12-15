# Code index freshness

The index trails the repository: it indexes merged commits on a configured branch, pass
by pass, and each tier advances its own watermark. Check the answer's freshness metadata
when present and the relevant tier's status before relying on indexed code.

## The `as_of` block

Operations that return `as_of` expose the following freshness fields. Ordinary
`code.symbol` definitions do not include this block or a commit; inspect
`code.index_status` and verify the returned definition against the relevant source
revision instead.

| Field           | Meaning                                                                                                                                              |
| --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `commit`        | the fast tier's commit for this namespace (`git_head`), not every compiler tier's revision                                                           |
| `branch`        | the branch the namespace tracks                                                                                                                      |
| `indexed_at`    | when that commit landed                                                                                                                              |
| `lag_commits`   | first-parent commits between `commit` and the mirror's fetched tip; `-1` unknown                                                                     |
| `stale`         | `lag_commits` > `LOOM_CODE_STALE_AFTER_COMMITS` (default 5), the mirror fetch is overdue, or a shipped index is half applied or was while read       |
| `status`        | `fresh` (at the tip), `behind` (under the stale threshold), `stale`, `unknown` (lag `-1`)                                                            |
| `stale_reason`  | `mirror_not_fetched`: the lag is counted against a mirror that stopped fetching; `shipment_unfinished`: a shipped index is, or was, half applied     |
| `fetched_at`    | with `stale_reason`: when the mirror last fetched                                                                                                    |
| `failing_tiers` | present while a tier is failing on the entry: `tier`, `kind`, `failing_since`, `failed_passes`, `fix`, and for a tier with a watermark `lag_commits` |

The block is cached for 30 seconds per namespace; a pass that moves `git_head`
invalidates it. It is fail-open: when freshness cannot be read, the block is empty and
the answer still returns. Treat an empty or absent `as_of` as unknown.

A failing tier's facts may trail the head even while `stale` is false:
with `failing_tiers` naming a compiler tier, treat compiler-grade answers (exact call
graphs, references) as possibly behind and read the code you rely on.

**Check freshness, not only the build state.** A namespace whose first build finished
can still be commits behind. When `as_of` is returned, inspect `stale`; without it,
inspect the relevant watermark through `code.index_status`. When freshness is stale or
unknown, read files you are about to edit from your checkout.

## The mirror's own age

The lag is counted against Loom's local mirror, so it reads 0 while the mirror has
stopped fetching. `stale` therefore also turns true when the fetch is overdue, and the
status ops report the mirror's age. Every pass that fetches records the time. An index
with no fetch on record (a backfill that nothing polls or refreshes) is overdue once its
`git_head` is older than the same limit; `clone_fetched_at` and `fetched_at` are then
empty.

An entry another Loom instance indexes has no mirror here, and no host counts commits
for it. Its `lag_commits` (`fast_tier_lag` in the status ops) is how far the remote tip
was ahead of the indexed commit when its last shipment was built, and -1 (unknown) while
the next shipment is half applied, `clone_head` is that
tip, and `clone_fetched_at` is when the shipment was applied. It is never stale by age:
`fetch_overdue` is always false, and `stale` turns true with that lag
([repositories.md](repositories.md#operator-configured-repositories)). It is stale,
too, with `stale_reason: shipment_unfinished`, from a shipment's first write to the
index until that shipment is applied to its end, or for as long as one that failed part
way is not replaced by a complete snapshot: rows of that shipment's commit are then live
under `commit`. The block reads that state, the entry's head and its last shipment on
every call, cached or not: once a shipment is applied to its end, the next answer of
every replica is at that shipment's commit and carries its lag, also when the shipment
was a complete snapshot of the commit the index was at.

An answer reads its rows before it makes the block, so the same reason also covers a
shipment that was applied while the answer was read. The answer reads the entry's
shipment state before its first read of the index and again when it makes the block. It
is stale, with `stale_reason: shipment_unfinished`, when either read names an unfinished
shipment, or when the head or the shipment last applied differs between the two: a
shipment that began after the first read, one that reached its end before the second,
and one that did both inside the read. `commit` is the head as it is after the read. An
answer never says fresh over rows that were read while a shipment was written, at the
cost of one more small read for each answer of such an entry. An entry this deployment
indexes itself reads nothing more. `code.verify_citations` also reads the base namespace
of the one asked, for what the asked one does not resolve. Its block is the asked
namespace's, and it is stale with the same reason when a shipment was applied to the
base while the answer read it.

A search over several namespaces (`code.search` with `namespaces`) searches each one on
its own, and each search makes its block across its own reads. The answer's `as_of` is
the lead namespace's: the first that returned results, else the first that answered.
The block of every namespace that answered is under `fanout.per_namespace.<namespace>`:
`commit`, and `stale`, `status` and `stale_reason` as that block has them. A result
carries the `namespace` it came from; read its freshness there, not in `as_of`. A
namespace read while a shipment was applied says stale there, with the reason, also
when the lead's block is fresh.

What a search keeps for a later call follows the same state. The search memo of such an
entry is found only until its next shipment ends, and a continuation page says
`page_stale` when a shipment was applied since its pool was ranked, whatever commit that
shipment ended at and also when it ended while the page was read. So does what `code.ask` keeps: the abstain it caches for a question
is found only until the next shipment ends, and an answer synthesized while a shipment
was applied is not cached.

- `code.index_status` (one namespace) and `code.repos` (every readable entry) return
  `clone_head`, `clone_fetched_at` and `fetch_overdue` (older than
  `LOOM_CODE_FETCH_STALE_AFTER_SECONDS`, default 3600). Beside them: `git_head`,
  `fast_tier_lag`, `scip_lag` / `scip_py_lag`, the `compiler_tiers` list,
  `last_refresh_at` and `chunks_total` / `chunks_embedded` / `embedding_coverage`.
- Both return `tier_health`: each tier's last recorded outcome (fetch, ingest, the
  compiler tiers and the weekly C++ full run), with the error kind, `failing_since`,
  `failed_passes` and the fix while it fails. A Go tier that left out modules whose
  dependencies it cannot fetch on this host reads `state: "unavailable"` (kind
  `dependency_unavailable`, `failing_since` when first noted, no pass count) with its
  fix: not failing, and not in `as_of.failing_tiers`.
- `code.repos` rows carry `searchable`: `embedding_coverage` has reached
  `LOOM_CODE_READY_EMBED_COVERAGE`.
- The chunk counts and coverage are republished by an ingest pass that indexed a
  commit, and by the first `code_embed_recovery` pass that finds no stub left in
  a namespace it wrote vectors to, whatever other namespaces still have to embed;
  a long backlog in one namespace shows at its end. A pass that scanned from zero
  (the first after a restart, then every
  `LOOM_CODE_EMBED_RECOVERY_FULL_SCAN_SECONDS`) also has recovery republish a
  namespace whose published counts or coverage trail its chunks.

`compiler_tiers` has one card per tier the entry runs (`producer`, `tool`, `label`,
`commit`, `lag`, `workers`). `code.index_status` answers compactly over MCP and whenever
`commit` is set; `brief: false` returns the full answer.

## Is one commit in every tier?

A reviewer of a merged PR needs every tier to hold that merge. `code.index_status` with
`commit=<sha>` answers in `commit_coverage`:

| Field                   | Meaning                                                                                  |
| ----------------------- | ---------------------------------------------------------------------------------------- |
| `ready`                 | true once the fast tier and every compiler tier with a watermark have reached the commit |
| `waiting_on`            | the compiler tiers that have not, once the fast tier has                                 |
| `in_mirror`             | whether the mirror holds the commit inside the indexed head                              |
| `fast`, `tiers[]`       | per tier: `covered` (null until the fast tier reaches the commit) and `commits_since`    |
| `commits_since`         | how far the fast tier has moved past the commit                                          |
| `paths_changed_overlap` | with `paths=[…]`: which of those paths a later merge changed                             |

Paths in `paths_changed_overlap` differ in the index from the commit; read them from
your checkout.

A commit the fast tier has not reached answers as a commit the mirror does not hold:
`in_mirror` false, every `covered` null and one `waiting_on` entry that says so. A
namespace says nothing about a commit outside its indexed head
([the bound](history-and-prs.md#history-stays-inside-the-indexed-head)), so a poller
reads `ready` and nothing else until it turns true.

For an entry another Loom instance indexes, no commit is ready while a shipment is half
applied: `waiting_on` names the shipment alone, and a coverage watch posts nothing until
the shipment has reached its end. When such an entry's state cannot be read, the commit
is not checked: `ready` is false and `waiting_on` says why, since the cached heads cannot
say whether a shipment is half applied.

```python
st = await agent.code.index_status(namespace="code-myrepo", commit=merge_sha, paths=pr_files)
cov = st["commit_coverage"]
if not cov["ready"]:
    print("waiting on", cov["waiting_on"])
```

## Waiting for coverage without polling

`code.coverage.watch` posts an event on a task inbox once a commit is covered:

```bash
curl -fsS -X POST "$LOOM_BASE_URL/v1/code.coverage.watch" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"<org>","namespace":"code-myrepo","commit":"'"$MERGE_SHA"'","inbox":"<your-inbox>"}'
```

- `commit` is a full SHA, or an abbreviation of a commit the index has already
  reached; a commit still to come is named in full. `inbox` is a task
  inbox (`inbox.register`). The caller needs viewer on the code namespace and writer on
  the inbox's owner namespace.
- The `code_coverage_notify` worker (on by default, every
  `LOOM_CODE_COVERAGE_NOTIFY_INTERVAL_SECONDS`, 60) posts one `code.coverage.ready`
  event with `patch` `{namespace, commit, tiers: [{producer, label, watermark}]}`. It
  arrives through `/v1/task/watch?inbox=…`, `task.updates` and the inbox's signed
  webhook.
- An already-covered commit answers `ready=true`, `emitted=true` and posts the event in
  the same call.
- One event per (namespace, commit, inbox): its `task_id` is the answer's `event_id`, so
  a retry never posts twice. Deliveries of one event run one at a time under a lease on
  that id, so of two racing deliveries only the one that stored the event answers
  `emitted=true`. A `code.coverage.watch` that delivers in the same call and waits more
  than 10 s for another delivery answers 409 `PRECONDITION_FAILED`, and 503 when the
  lease store (Keeper) does not answer; retry either.
- `code.coverage.unwatch` (same fields) drops a pending watch; `removed: false` means
  none was live.

The Python SDK has `agent.code.coverage_watch(commit, inbox, namespace=…)` and
`agent.code.coverage_unwatch(...)`. The inbox is described in
[tasks and decisions](../tasks-and-decisions.md#task-inbox).

## Pushing freshness from CI

The `code_ingest` poller is on by default (`LOOM_CODE_INGEST_ENABLED`): once a
repository is configured it fetches every `LOOM_CODE_INGEST_INTERVAL_SECONDS` (120) and
catches every merge. With no repository configured its pass ends at once: no git job, no
sandbox probe and no model call. To index a merge at once, call `code.refresh` from the
post-merge job with a writer token scoped to the code namespace:

```bash
curl -fsS -X POST "$LOOM_BASE_URL/v1/code.refresh" \
  -H "Authorization: Bearer $LOOM_CI_TOKEN" -H 'Content-Type: application/json' \
  -d '{"org":"<org>","namespace":"code-myrepo","expected_head":"'"$GITHUB_SHA"'"}'
```

- The pass covers only the addressed namespace, which must be a configured entry (404
  otherwise), and indexes its configured branch to the fetched tip.
- `expected_head` is only logged. `wait=true` blocks until the pass ends (up to
  `wait_timeout_seconds`, default 300); the answer carries `triggered`,
  `already_running`, `head_before` and `head_after`. In Postgres mode a call that finds
  the namespace's lease held, by the poller's pass (which may have fetched before the
  merge) or another replica's refresh, waits for it first, then runs its own pass; only
  triggers on one replica coalesce. When the lease store does not answer, a call with
  `wait=true` fails with 503 and can be sent again. On a ClickHouse-only deployment a
  call that finds another replica's refresh running answers `already_running`.
- A pass that ran to its end is followed by a recheck of the
  [memories linked to the namespace's code](../../concepts/memory.md#memories-linked-to-code),
  so with `wait=true` their link state is that of `head_after` when the call returns. The
  recheck calls no model: a claim the `revise` policy has to judge stays due for the
  `memory_code_links` worker. A recheck that fails, that the link worker or another
  refresh is already running, or that the wait cuts short never fails the call; the
  worker's next pass finishes it.
- The call is best-effort; the poller heals a missed trigger.

As a GitHub Actions job, with `LOOM_BASE_URL` a repository variable and `LOOM_CI_TOKEN` a
repository secret:

```yaml
name: loom-refresh
on:
  push:
    branches: [main]
permissions: {}
jobs:
  refresh:
    runs-on: ubuntu-latest
    steps:
      - name: Index this push in Loom
        env:
          LOOM_BASE_URL: ${{ vars.LOOM_BASE_URL }}
          LOOM_CI_TOKEN: ${{ secrets.LOOM_CI_TOKEN }}
        run: |
          curl -fsS -X POST "$LOOM_BASE_URL/v1/code.refresh" \
            -H "Authorization: Bearer $LOOM_CI_TOKEN" -H 'Content-Type: application/json' \
            -d '{"org":"<org>","namespace":"code-myrepo","expected_head":"'"$GITHUB_SHA"'"}'
```

As a GitLab CI job, with both values as masked CI/CD variables:

```yaml
loom-refresh:
  stage: deploy
  image: curlimages/curl:latest
  rules:
    - if: $CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH
  script:
    - >-
      curl -fsS -X POST "$LOOM_BASE_URL/v1/code.refresh"
      -H "Authorization: Bearer $LOOM_CI_TOKEN" -H 'Content-Type: application/json'
      -d '{"org":"<org>","namespace":"code-myrepo","expected_head":"'"$CI_COMMIT_SHA"'"}'
```

### Trigger-only deployments

`LOOM_CODE_INGEST_ENABLED=false` switches the poller off: nothing fetches on a timer, and
`code.refresh` is the only thing that indexes a push. Every configured repository then
needs a CI job like the ones above. `/v1/health` reports `code_repos_untriggered` as an
error, with a count and no repository name, while a repository is configured, the poller
is off, the worker ledger holds no `code_ingest` pass from the last day and no
`code.refresh` was ever recorded for that repository (`last_refresh_at` in
`code.index_status`). A poller's pass counts whatever it did, so after the poller is
switched off the error can take a day to appear. The first `code.refresh` for the
repository clears it within `LOOM_CODE_REPOS_REFRESH_SECONDS`.

With the poller off no tier lag is counted, so `loom.code.tiers_behind` and
`loom.code.tiers_measured` export nothing: operators watch the `code_repos_untriggered`
error and `code.status` for one entry's lag; the lagging-tier runbook is in
[code index operations](../../operations/code-index-operations.md).

## Settings

| Setting                                      | Default | Effect                                                               |
| -------------------------------------------- | ------- | -------------------------------------------------------------------- |
| `LOOM_CODE_STALE_AFTER_COMMITS`              | 5       | commits behind before `as_of.stale` is true                          |
| `LOOM_CODE_FETCH_STALE_AFTER_SECONDS`        | 3600    | mirror age before `fetch_overdue` and `stale` (0 disables the check) |
| `LOOM_CODE_INGEST_ENABLED`                   | true    | the `code_ingest` poller; false leaves `code.refresh` as the trigger |
| `LOOM_CODE_INGEST_INTERVAL_SECONDS`          | 120     | how often `code_ingest` polls the mirror                             |
| `LOOM_CODE_READY_EMBED_COVERAGE`             | 0.95    | embedded share before `code.search` uses its vector leg              |
| `LOOM_CODE_COVERAGE_NOTIFY_INTERVAL_SECONDS` | 60      | how often coverage watches are checked                               |

## Limits

- Freshness is per branch namespace. A fix merged to `main` is not in a release-branch
  namespace until merged there; `code.grep mode=presence namespaces=[…]` checks several.
- Open pull requests and your working tree are never in the index.
- There is no push for "the index moved"; `code.coverage.watch` notifies per commit.
- For an entry another Loom instance indexes, an indexer that has stopped shipping does
  not show here: the lag stays what the last shipment carried. Watch the indexer
  instance.

## Related

- [overview.md](overview.md): reading an answer, troubleshooting
- [operations.md](operations.md): the status ops
- [code index architecture](../../architecture/code-index-architecture.md): watermarks, reconciliation, the extractor stamp
