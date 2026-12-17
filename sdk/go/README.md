# Loom Go client

The Go client for [ClickHouse Loom](https://loom.clickhouse.com/docs) uses
`github.com/google/uuid` to generate request IDs and idempotency keys.

This README describes the SDK in this source checkout. The module selected by
`go get` can have fewer methods and retry options.

```bash
go get github.com/ClickHouse/loom/sdk/go
```

To use the retry options and grouped methods from your local checkout:

```bash
go mod edit -replace=github.com/ClickHouse/loom/sdk/go=/path/to/loom/sdk/go
```

The [Go SDK guide](https://loom.clickhouse.com/docs/reference/go-sdk) covers
configuration, team access, and error handling.

Requests use up to three ordinary attempts by default, with separate
15-second budgets for backoff and HTTP 429 waiting. Replayable writes reuse
their idempotency key across attempts. An append whose outcome is unknown
is not automatically resent. See the guide for retry options and deadlines.

## Example

Against a
[single-user install](https://loom.clickhouse.com/docs/getting-started/quickstart)
on this machine (`http://localhost:7777`, org `dev`, namespace `local`, no token):

```go
package main

import (
	"context"
	"fmt"
	"log"

	loom "github.com/ClickHouse/loom/sdk/go"
)

func main() {
	ctx := context.Background()
	c := loom.New(loom.Config{BaseURL: "http://localhost:7777", Org: "dev", Namespace: "local", Agent: "assistant"})
	if _, err := c.Set(ctx, "deploy_window", "Deploys run Tue and Thu only.", nil); err != nil {
		log.Fatal(err)
	}
	m, err := c.Get(ctx, "deploy_window")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(m.Found, string(m.Value)) // true "Deploys run Tue and Thu only."
}
```

`Set`, `Get`, `Search` and `Delete` on the client take the common inputs:
`SetOptions{MemoryType, Tags}` and `SearchOptions{TopK, MemoryType, Tags, Agent}`.
`Search` returns the hits and `Degraded`, one note for each fallback the answer
was served from. Every other input is on the
[grouped method](#grouped-operations), the past-time inputs (`known_as_of`,
`as_of`, `as_of_basis`, `stated_dates_only`, `version`) and the review inputs
(`reviewed_only`, `include_proposed`, `proposed`, `citations`) among them:

```go
out, err := c.Memory.Search(ctx, "deploy window", loom.WithInput(loom.MemorySearchInput{
	KnownAsOf:    loom.Some("2030-01-01T09:00:00Z"),
	ReviewedOnly: loom.Ptr(true),
}))
```

## List code repositories

Run the [repository inventory example](examples/listrepos/main.go) from this
source checkout against a Loom server with code indexing configured. Set
`LOOM_BASE_URL` and `LOOM_API_KEY` for that server, and `LOOM_ORG` if you need to
select an organization explicitly.

```bash
cd sdk/go
go run ./examples/listrepos
go run ./examples/listrepos -repo owner/name
```

The example prints the repository, branch, and namespace for each visible
entry. Call `client.Code.Repos(ctx)` to list all visible repositories, or
`client.Code.Repos(ctx, loom.WithRepo("owner/name"))` to filter by repository.

## Grouped operations

The client in this source checkout groups methods by the first segment of
the operation name:
`context.pack` is `client.Context.Pack`, and `knowledge.source.list` is
`client.Knowledge.SourceList`. `search.query` is `client.LoomSearch.Query`.
See the [generated client](client.gen.go) for method signatures and the
[generated models](wire/models.gen.go) for request and response fields.
The `loom` package exports both.

`loom.Config` has two session protection fields. `SessionProtection` is a store
the application owns; with a store alone the client checks each answer for the
`mirrored` mark and sends no declaration. With `DeclareSessionProtection` set as
well, every request carries `X-Loom-Session-Protection: v1`, so a deployment
with mirrored sources on answers a session-content operation such as
`memory.set`, `knowledge.source.live` and the `knowledge.source.worker_*`
methods. Without the declaration that deployment refuses the session-content
operation with 409 `SESSION_PROTECTION_REQUIRED` and answers those methods
`denied`. `DeclareSessionProtection` without a store fails every call before a
request is sent. See
[Declare session protection](https://loom.clickhouse.com/docs/reference/go-sdk#declare-session-protection).

| What the operation needs     | Example                                                                            |
| ---------------------------- | ---------------------------------------------------------------------------------- |
| No required operation fields | `client.Code.Repos(ctx)`                                                           |
| One value                    | `client.Context.Pack(ctx, "What should I check before deploying?")`                |
| Several required fields      | `client.Knowledge.Add(ctx, loom.KnowledgeAddInput{SourceURI: uri, Content: text})` |

Set `Org`, `Namespace`, and `Agent` in `loom.Config` to supply caller identity.
A read whose `agent` defaults to every agent's rows (`Search`, `client.Memory.Search`,
`client.Memory.Ask`) is sent `"*"` there, not `Agent`, unless the call names one.
Management methods such as `client.Collection.Delete(ctx, "col-runbooks")`
require an explicit target namespace. `client.Memory.Update` searches
across agents in the namespace unless you set `MemoryUpdateInput.Agent`.
`client.Memory.Clear` uses only the selectors in `MemoryClearInput`.
Pass `NamespaceRollbackInput.Namespace` explicitly when applying a rollback
with `DryRun: loom.Ptr(false)`.
For optional fields, pass a helper such as
`loom.WithPackTokenBudget(800)` or `loom.WithInput(loom.ContextPackInput{Mode: loom.Ptr("debug")})`.
`loom.Ptr(false)` sends `false`; an unset field lets the server apply its default.
For optional nullable fields, use `loom.Some(value)` or `loom.Null[T]()`.

To restore a snapshot, use `snapshot.NamespaceSnapshotPayload` from
`client.Namespace.Snapshot` as `loom.NamespaceRestoreInput.Payload`.

The [runbook example](examples/runbook/main.go) writes a knowledge document,
updates a working memory block, and builds a context pack. Set `LOOM_BASE_URL`,
`LOOM_API_KEY`, `LOOM_ORG`, and `LOOM_NAMESPACE` for a test namespace where the
token has the writer role, then run:

```bash
cd sdk/go
go run ./examples/runbook
```

## Label calls with a run

`client.WithRun(runID)` returns a client that sends the `X-Loom-Run-Id` header
on every call it makes, each attempt of a retried call included, so Loom lists
what the run read. The header adds nothing to a request body and filters no
read. The returned client shares the original's HTTP client, settings, and
pacing state; the original stays unlabelled.

```go
run, err := client.Run.Begin(ctx, "triage issue 1234")
if err != nil {
	log.Fatal(err)
}
labelled := client.WithRun(run.RunID)
hits, err := labelled.Search(ctx, "deploy window", nil)
if err != nil {
	log.Fatal(err)
}
fmt.Println(len(hits.Results))
if _, err := labelled.Run.Complete(ctx, loom.RunCompleteInput{RunID: run.RunID, Status: "completed"}); err != nil {
	log.Fatal(err)
}
```

The id is trimmed with `strings.TrimSpace`. An id that is then empty, or that
contains a character outside printable ASCII, sends no header: the calls run
unlabelled, and none fails because of the label.

## Tests

```bash
cd sdk/go && go test ./...
```

The tests do not need a running Loom server. The session protection vector test
and the sign-in command test read `sdk/testdata/` of this repository and are
skipped where the module is used without it.
