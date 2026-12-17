---
title: Go SDK for AI agent memory
description: Connect a Go service to self-hosted Loom to save, retrieve, search, and delete agent memories over HTTP.
---

# Go SDK for AI agent memory

The Go SDK stores and retrieves agent memory from a running Loom server over HTTP. Use it to persist facts and decisions from a Go service and recall them in another session. It needs Go 1.26 or later and uses `github.com/google/uuid` to generate request IDs and idempotency keys.

This page describes the SDK in this source checkout. The module selected by `go get` can have fewer methods and retry options.

## Install

Run this from your application's Go module.

```bash
go get github.com/ClickHouse/loom/sdk/go
```

For the retry and grouped-method examples, replace the module with your local checkout:

```bash
go mod edit -replace=github.com/ClickHouse/loom/sdk/go=/path/to/loom/sdk/go
```

## Save and read a decision

Start the [local stack](../getting-started/quickstart.md#1-boot-the-stack) and run this program. It uses the local single-user identity. The same client can be reused by concurrent requests.

```go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	loom "github.com/ClickHouse/loom/sdk/go"
)

func main() {
	client := loom.New(loom.Config{
		Org: "dev", Namespace: "local", Agent: "release-assistant",
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const key = "release_window"
	if _, err := client.Set(ctx, key, map[string]string{"day": "Thursday"}, nil); err != nil {
		log.Fatal(err)
	}
	memory, err := client.Get(ctx, key)
	if err != nil {
		log.Fatal(err)
	}
	if !memory.Found {
		log.Fatal("release window was not found")
	}
	var decision map[string]string
	if err := json.Unmarshal(memory.Value, &decision); err != nil {
		log.Fatal(err)
	}
	fmt.Println(decision["day"])
}
```

| Method                          | Operation                                            | Result                                                                                              |
| ------------------------------- | ---------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| `Set(ctx, key, value, options)` | [`memory.set`](operations/memory.md#memoryset)       | Memory ID, version, and write status. Accepts JSON objects, arrays, strings, numbers, and booleans. |
| `Get(ctx, key)`                 | [`memory.get`](operations/memory.md#memoryget)       | `Found` and the current value as `json.RawMessage`. A missing key returns `Found: false`.           |
| `Search(ctx, query, options)`   | [`memory.search`](operations/memory.md#memorysearch) | Ranked excerpts of every agent's rows. `SearchOptions` limits them by count, type, tags or agent.   |
| `Delete(ctx, key)`              | [`memory.delete`](operations/memory.md#memorydelete) | `Found` and `Tombstoned` describe whether the operation found and retired a live value.             |

## Connect to a team server

Set `LOOM_BASE_URL` to the server URL and load the bearer token into `LOOM_API_KEY` from your secret store. Set `Org`, `Namespace`, and `Agent` for your application in `loom.Config`. Access comes from the token's [grants](../guides/tokens-and-grants.md). Use a writer grant on that namespace for the example's `Set` call. A read whose `agent` defaults to every agent's rows (`Search`, `client.Memory.Search`, `client.Memory.Ask`) is sent `"*"` there, not `Agent`, unless the call names one.

| `loom.Config` field         | When empty                                                                                                                            |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| `BaseURL`                   | Reads `LOOM_BASE_URL`, then uses `http://localhost:7777`.                                                                             |
| `APIKey`                    | Reads `LOOM_API_KEY`. With both empty, selects a matching stored session, otherwise sends no `Authorization` header.                  |
| `Profile`                   | Reads `LOOM_PROFILE`, then selects `default`. An explicit profile requires a stored session and takes precedence over `LOOM_API_KEY`. |
| `Org`, `Namespace`, `Agent` | The request omits the empty fields and Loom applies its defaults.                                                                     |
| `HTTPClient`                | Uses a copy of `http.DefaultClient`.                                                                                                  |
| `Retry`                     | Uses `loom.DefaultRetryPolicy()`.                                                                                                     |
| `DisablePacing`             | Proactive pacing and automatic HTTP 429 waiting are enabled.                                                                          |
| `SessionProtection`         | No store: the client observes nothing.                                                                                                |
| `DeclareSessionProtection`  | No header is sent.                                                                                                                    |

The SDK returns a redirect as `*loom.Error` when the HTTP client has no custom `CheckRedirect` policy. Use the server's final URL for a request carrying a token or memory body.

The server address is an `http` or `https` URL with a host. With any other address, every call returns an error before a request is sent. The error is not a `*loom.Error`; its text names `Config.BaseURL` and `LOOM_BASE_URL` and holds no part of the address. On an address with user information, a client with no key and no session sends that user information as `Authorization: Basic` credentials.

## Use a CLI session

Run `loom login` for the server, then select its profile:

```go
client := loom.New(loom.Config{Profile: "work"})
memory, err := client.Get(ctx, "release_window")
```

The SDK reads `~/.loom/credentials`. An explicit `Profile` uses the saved server and rejects a conflicting `APIKey` or `BaseURL`. Without an explicit profile, `APIKey` or `LOOM_API_KEY` takes precedence; otherwise the profile from `LOOM_PROFILE` or `default` is selected only when its server matches the effective `BaseURL`. Matching compares origin and base path, ignoring query strings and trailing slashes. Stored sessions send requests without the server URL's query string.

A missing or mismatched implicit profile leaves the client anonymous. An unavailable home directory also permits anonymous or explicit-key requests, but an explicit profile fails. Malformed credentials fail rather than silently selecting another identity. The SDK never reads `~/.loom/token`; to use that legacy token, load it yourself and pass it as `APIKey`.

A credential error that tells you to sign in names the whole command in its text, such as `loom login --server https://loom.example.com --profile work`: the server of the session, or the one the client is built for, and the profile the client reads. A client built with `Profile` and no `BaseURL` that finds no session it can read when it is built holds no server, and the command names the profile alone. The address is shown as every other error shows one, and `<server-url>` stands for one that cannot be shown that way or that is no `http` or `https` address. Match on `Code` (`AUTH_INVALID`, `AUTH_UNAVAILABLE`), not on the text.

Sessions refresh when their access token has less than 60 seconds remaining or a request receives HTTP 401. JSON calls, uploads, downloads, and clients returned by `WithRun` use the same credential handling. Concurrent refreshes take the credentials-file lock and reread the selected profile. Credential replacements preserve other profiles, unknown fields, and restrictive file permissions.

Before sending a refresh, the SDK clears the stored refresh token. A valid response replaces both tokens. A connection failure proven to occur before sending, a marked HTTP 503 session response with `temporarily_unavailable`, a marked HTTP 403 `access_denied`, or a previous build's refusal restores the old refresh token. A renewal the server refuses with `access_denied`, as for a suspended org, returns `AUTH_INVALID` with the server's reason and names no sign-in, since a new sign-in is refused too; the session renews once the refusal ends. Once a session has received `Loom-Sessions`, a later HTTP 4xx refresh response without that header identifies a previous build and permits retry. A lost, incomplete, invalid, or ambiguous response leaves the profile requiring `loom login`; later calls cannot reuse the old refresh token or access token. This protects against process exit after sending; file replacement does not guarantee durability across a host power failure. A marked `invalid_grant` removes only the selected profile.

Caller cancellation returns promptly. An exchange already started continues with a bounded deadline so it can save rotated credentials. A request retried after HTTP 401 retains its caller-supplied request ID.

## Handle errors and deadlines

The SDK automatically retries selected transient errors. For an HTTP error, use `errors.As` to read `*loom.Error` and match on `Code`. When present, `RequestID` identifies the request in server logs.

An operation request that got no answer while the caller's context is live returns `*loom.Error` with `Status` 0 and `Code` `NETWORK`, and `errors.As` also reaches the HTTP client's `*url.Error`. Both name the request address by scheme, host, port, and path, without user information, query, or fragment. `<server-url>` stands for an address that cannot be shown that way. A call that fails because a session renewal got no answer returns `*loom.Error` with `Code` `AUTH_UNAVAILABLE`, and the `*url.Error` under it names the renewal endpoint the same way.

The default policy permits three ordinary attempts, with jittered backoff starting at 100 ms and capped at 5 seconds. Ordinary retry waits and HTTP 429 waits have separate 15-second total budgets. A 429 does not consume an ordinary attempt. Each 429 wait is at most 5 seconds. These budgets exclude request execution time; a context deadline bounds the whole call.

Failed connections can be retried before a request is sent. After an ambiguous failure, automatic retries are limited to replayable writes such as `Set`. Each such call generates one idempotency key and reuses its body and request ID across attempts. Reads and append operations are not resent after an ambiguous failure by default. `RetryTimeoutAlways` explicitly permits these resends and can duplicate writes.

Start with `loom.DefaultRetryPolicy()` and pass a modified policy in `loom.Config.Retry`, or use `loom.WithRetryPolicy(ctx, policy)` for one call:

```go
policy := loom.DefaultRetryPolicy()
policy.MaxAttempts = 1
policy.RateLimitMaxWait = 0
ctx = loom.WithRetryPolicy(ctx, policy)
memory, err := client.Get(ctx, "release_window")
```

Both fields are needed to disable ordinary retries and automatic 429 waiting. Proactive pacing uses rate-limit headers before a request and waits at most 5 seconds per call. `DisablePacing: true` disables pacing and automatic 429 waiting.

A timeout does not tell you whether a write took effect. To recover across separate calls, supply and reuse a key with `loom.WithIdempotencyKey(ctx, key)` on an operation covered by the [HTTP idempotency contract](http-api.md#idempotency). When a call with an automatically generated key returns `*loom.Error` after an uncertain write result, that error has `Retryable: false`: another call would generate a different key and might repeat the write. Context cancellation and deadline errors wrap `context.Canceled` or `context.DeadlineExceeded` and have no SDK retry metadata. `Retryable` describes whether another call can recover; it does not mean the SDK has more attempts left.

The client also exposes grouped methods for the operation registry, such as `client.Context.Pack` and `client.Code.Repos`. See the [Go source](https://github.com/ClickHouse/loom/tree/main/sdk/go) for method signatures, request types, and tests.

## Declare session protection

A deployment with mirrored sources on answers a session-content operation, such as `memory.set`, `memory.search` or `context.pack`, and the worker source methods only to a client that sends one `X-Loom-Session-Protection: v1` header. The header is a promise: text of a private source reaches nothing the client sends later on its own ([the session rule](../architecture/document-sources.md#the-session-rule)). The Go client makes the promise when the application gives it a store that keeps it:

```go
client := loom.New(loom.Config{
	Org: "acme", Namespace: "support", Agent: "assistant",
	SessionProtection:        store,
	DeclareSessionProtection: true,
})
```

`SessionProtection` is a `loom.SessionProtectionStore`, the durable state of one logical conversation:

```go
type SessionProtectionStore interface {
	Read() (SessionProtectionState, error)
	Mark() error
}
```

- The application owns the store and shares one store among every client of the conversation.
- `Read` returns `loom.SessionClean` or `loom.SessionProtected`. It returns an error for a missing, damaged or unreadable state and never reads such a state as clean.
- `Mark` returns only after the protected state is durably stored.
- The state only moves from clean to protected. The interface has no reset.
- Neither method calls a client that holds the store: the client holds a lock while it calls the store, so such a call never returns.

This store keeps the state in the application's own database. The application inserts the row when the conversation starts, and a missing row is an error:

```go
type conversationStore struct {
	db *sql.DB
	id string
}

func (s conversationStore) Read() (loom.SessionProtectionState, error) {
	var protected bool
	// A missing row returns sql.ErrNoRows: it is never read as clean.
	err := s.db.QueryRow(`SELECT protected FROM conversations WHERE id = $1`, s.id).Scan(&protected)
	if err != nil {
		return "", err
	}
	if protected {
		return loom.SessionProtected, nil
	}
	return loom.SessionClean, nil
}

func (s conversationStore) Mark() error {
	result, err := s.db.Exec(`UPDATE conversations SET protected = TRUE WHERE id = $1`, s.id)
	if err != nil {
		return err
	}
	// A missing row is an error here too: nothing was stored.
	if rows, err := result.RowsAffected(); err != nil || rows == 0 {
		return sql.ErrNoRows
	}
	return nil
}
```

What the client does with a store:

- **The header.** With `DeclareSessionProtection` also set, each attempt of every operation call, upload and download carries the header. A store alone sends no header.
- **Marked answers.** The client checks each answer for `"mirrored": true` before it returns it. A marked answer is returned only after `Mark` returned and `Read` then answered `loom.SessionProtected`. The bytes that `Knowledge.Download` saves and `Knowledge.DownloadBytes` returns are a document, not an answer: they carry no mark, the client does not check them and the store stays as it was.
- **Answers it cannot check.** A body that is not one JSON object (a proxy's page, a body cut short), a body that is not UTF-8 or starts with a byte order mark, one whose arrays and objects nest more than 512 deep or a mark that is not a Boolean is withheld. The client marks the store and does not retry the call. The depth is counted in the decoded answer, where a key written twice holds its last value. An escape for half of a surrogate pair is read as U+FFFD, and a number of any length is read.
- **Calls the application sends on its own.** `loom.WithAutomaticCapture(ctx)` marks the calls made with the returned context as sent by the application on its own (a hook, a callback, a background flush), not chosen by an agent. Before each attempt of such a call of a session-content operation or a file route the client reads the store, and it refuses the send once the store reads anything but clean, and always on a client with no store. A call without the mark is sent whatever the store reads, and its answer is still checked.

```go
automatic := loom.WithAutomaticCapture(ctx)
_, err := client.Set(automatic, "last_topic", topic, nil)
if errors.Is(err, loom.ErrAutomaticCaptureSuppressed) {
	// The conversation is protected: nothing was sent.
}
```

The two errors are `loom.ErrSessionProtectionUnavailable`, for an answer that was withheld and for a marked call on a client with no store, and `loom.ErrAutomaticCaptureSuppressed`, for a marked call that was not sent. Match them with `errors.Is`. They are not `*loom.Error`: they carry no status, code or response text, and the SDK does not retry them.

`DeclareSessionProtection` without a store fails every call of the client, and of the clients `WithRun` returns from it, before a request is sent.

The store is bound when the client is built. A service that serves several conversations builds one client for each, with that conversation's store; clients built with one `HTTPClient` share its connections.

## Label calls with a run

`client.WithRun(runID)` returns a client that sends the `X-Loom-Run-Id` header on every call it makes, each attempt of a retried call included. Loom lists each labelled read under the [run](../features/runs.md#what-a-run-read). The header adds nothing to a request body, so it does not filter a read: a `run_id` in the body of `memory.search` returns only the run's own rows.

The returned client shares the original client's HTTP client, settings, and pacing state. The original client stays unlabelled, so two runs in one process each use their own bound client.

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

`WithRun` trims the id with `strings.TrimSpace`. An id that is then empty, or that contains a character outside printable ASCII (U+0020 to U+007E), cannot be a header value: the returned client sends no header and its calls run unlabelled. A label never fails the call it is on.
