# @clickhouse/loom — TypeScript SDK

Typed client for [ClickHouse Loom](https://loom.clickhouse.com/docs/), memory for coding agents, linked to your code. The server is self-hosted and stores shared memory, a code index, document search, decision records, and run history. Every wire operation the server declares is a typed method here; the types are generated from the server's operation registry, so what the deployment serves is what the SDK types.

> **This is not an officially supported ClickHouse product.** [Details](https://github.com/ClickHouse/loom/blob/main/README.md#support)

```bash
npm install @clickhouse/loom
```

Node ≥ 22.13.0 (uses the platform `fetch`). Zero runtime dependencies.

The SDK's version is the server release's; which servers it works with is in
[supported versions](https://github.com/ClickHouse/loom/blob/main/docs/operations/supported-versions.md).
A release not yet on npm installs from its assets
([installing from a GitHub Release](https://github.com/ClickHouse/loom/blob/main/docs/development/release-process.md#installing-from-a-github-release)).
Check the [Node version required to build from source](https://loom.clickhouse.com/docs/reference/typescript-sdk#install).
For a clone at `<clone>`, build it with
`npm --prefix <clone>/sdk/typescript ci && npm --prefix <clone>/sdk/typescript run build`,
then run `npm install <clone>/sdk/typescript` in your project.

## Quick start — an agent that remembers

Against a [single-user install](https://github.com/ClickHouse/loom/blob/main/docs/getting-started/quickstart.md)
on this machine (`http://localhost:7777`, `dev/local`, no token); for a team server, pass
`baseUrl`, a credential and your org and namespace ([The credential](#the-credential)).
Save it as an ES module (`quickstart.mjs`, or `.js` in a package with `"type": "module"`):
it uses top-level `await`.

```ts
import { Datapack } from "@clickhouse/loom";

const pack = new Datapack("dev", "local", {
  consumer: "support-bot", // the label every ledger row carries
});
const bot = pack.agent("assistant");

// write: dedup, conflict detection and bitemporal validity are the server's job
await bot.remember("seat_pref", "Prefers an aisle seat on long flights.", {
  userId: "u-42",
  tags: ["travel"],
});

// read: semantic search over every agent's memories in the namespace
const hits = await bot.recall("which seat should I book?", { userId: "u-42", top_k: 5 });

// answer: grounded synthesis with citations, or an abstention when the memories do not say
const answer = await bot.ask("Which seat does the user prefer?", { userId: "u-42" });
if (!answer.abstain) console.log(answer.answer, answer.memory_keys);

// close the loop: tell loom which memory the agent actually used
for (const key of answer.memory_keys ?? []) await bot.outcome(key, "used", { userId: "u-42" });
```

`Agent` holds the identity tuple loom addresses memories by — `(org, namespace, agent)` from the constructor, `user_id` / `session_id` / `run_id` per call (the wire's sentinel `"-"` when omitted) — and stamps it on every request. `Datapack` holds `(org, namespace)` plus the platform defaults so `.agent(name)` spawns agents without repeating them. The server and credential the options leave out come from the environment and your `loom login` session ([The credential](#the-credential)).

## Every operation, typed

```ts
import { LoomClient } from "@clickhouse/loom";

const loom = new LoomClient({ baseUrl, apiKey });

// the dotted name, as it appears in the server's ledger
const out = await loom.call("memory.search", { org, namespace, query: "deploy window", top_k: 10 });
//    ^ MemorySearchOutput

// or the group accessor — the same call, camelCase
const same = await loom.memory.search({ org, namespace, query: "deploy window" });
await loom.knowledge.bulkAdd({
  org,
  namespace,
  entries: [{ source_uri: "kb://runbook.md", content: "…" }],
});
await loom.code.search({ query: "where is the parser?", path_prefix: "src/Parsers/" });
```

A file goes to the server's extractor as its bytes, and the job is followed until it ends:

```ts
const status = await loom.knowledge.ingestFile({
  org,
  namespace,
  data: new TextEncoder().encode("# Runbook\n\nRestart the worker after a config change."),
  filename: "runbook.md",
  source_uri: "repo://runbook.md",
});
// status.state: ready | partial | failed | cancelled; status.revision, status.chunks
```

`loom.knowledge.upload`, `loom.knowledge.ingest` and `loom.knowledge.waitForIngest` are its steps on their own.

`OpMap` binds every operation name (`GENERATED_OP_COUNT` of them) to its input and output interface; `OPS` is the table of specs (group, method, required role, idempotency, maturity, latency budget, audit, read-only, client timeout, `everyAgent` for a read whose `agent` defaults to every agent's rows, and the time and coverage fields of an op that answers for another time). An op the SDK does not know yet (a newer server) is reachable through `loom.callRaw(name, body)`. An op name is two or more parts joined by a dot, each an ASCII letter followed by ASCII letters, digits and underscores: `call`, `callWithResponse` and `callRaw` reject any other name with a `LoomError` of category `input` and send nothing, and the message repeats the name only when it is 1 to 64 characters of printable ASCII. A route under `/v1/` that is no op goes through `loom.transport.get(path)` or `loom.transport.post(path, body)`, where `path` is the part after `/v1/`.

## Application-owned session protection

`LoomClient` and `Transport` accept a `sessionProtection` handle backed by an
application-owned `SessionProtectionStore`. Every client and concurrent callback
participating in one logical conversation in the same process must reuse the same
handle, including its pending-mark latch. Across restarts, restore the same durable
authority. The application provisions
the record and restores the same authority after restart; the SDK never creates,
resets or repairs a missing record. `read()` must reject missing, damaged or
inaccessible state. `mark()` resolves only after committing a monotonic protected
state. An in-memory store does not meet this contract.

For an automatic invocation, pass `capture: new SessionCapture(roots)` in its call
options, outside the operation's wire arguments. Include every contributing
conversation handle; `capture.with(root)` retains existing handles. The transport
checks them after credential waits and immediately before sending each attempt.
Protection suppresses automatic invocations with `AutomaticCaptureSuppressed`;
explicit calls remain available and still observe their responses.

Bound JSON responses are observed before status handling, retry, hints or typed
return. A mirrored response waits for every contributing record's durable mark
and readback before returning content. Invalid envelopes or an unconfirmed store
produce `SessionProtectionUnavailable` and protect all known handles. A body or
frame that is not UTF-8, a body that starts with a byte order mark and one whose
arrays and objects nest more than 512 deep are invalid. The depth is counted in
the parsed answer, where a key written twice holds its last value. An escape for
half of a surrogate pair is read as that half, and a number of any length is read
as a JavaScript number: an integer past the double range is `Infinity`. A local
monotonic latch suppresses concurrent automatic calls while persistence is
pending; it never substitutes for durable acknowledgement before content returns.

Bound event streams observe complete SSE frames before exposing their original
bytes. Readers, body methods and clones share that guarded body; a marked frame
waits for every contributing record's durable acknowledgement. CR, LF, CRLF,
multiline data and split UTF-8 are supported. An unfinished frame is limited to
4 MiB. Invalid frames, incomplete EOF, unsupported media types and compressed
responses protect the retained handles and refuse. Early cancellation and read
failures also protect them and join bounded owned cleanup. Verified ordinary EOF
leaves clean handles unchanged. BYOB readers are unsupported and refuse; use the
default reader or a standard body method. Native clone queues follow the platform's
tee behavior and are separate from the observer's unfinished-frame limit.

`loom.assistant.stream` accepts `capture` alongside its question for an automatic
invocation. It retains all contributing handles, preserves protection failures and
requires the completion marker before returning an answer. It keeps draining after
that marker so later response metadata is observed.

`Session` retains its constructor's optional `capture` and every transport handle
that later contributes to it. Automatic resume, transcript and extraction calls
check their retained authority before dispatch. A first marked recall can return;
optional history is then omitted. Protection discards pending and carry-over turns
instead of retrying them. The synchronous `buffered` getter discards known local
taint; asynchronous owner boundaries also perform bounded durable checks.
Explicit offload, fetch and note remain available and observe all retained handles.
For an explicit call outside Session, `observe: new SessionCapture(roots)` retains
response observers without making the call automatic.

This control covers JSON/SSE transport observation and Session buffer ownership.
It does not qualify framework callbacks, restored host lineage or a concrete storage
backend. Binding a handle alone sends no session protection declaration and does not
enable mirrored-source creation.

`declareSessionProtection: true` sends `X-Loom-Session-Protection: v1` with every
request of the client. The declaration is the promise that text of a private source
reaches nothing the client sends later on its own, and the handle is what keeps it:
the option without `sessionProtection` throws a `LoomError` of category `input` from
the constructor. A deployment with mirrored sources on answers a client that sends no
declaration with 409 `SESSION_PROTECTION_REQUIRED` on a session-content operation and
with `status: "denied"` on `knowledge.source.live` and the `knowledge.source.worker_*`
operations.

## Errors

Server and network failures use `LoomError`, with `status`, `code` (the server's `detail.code`), `message`, `requestId` (echoed by the server, findable in its ledger), the raw `detail`, and the server's `category` and `retryable`, the SDK's own when the body names none ([the error envelope](https://github.com/ClickHouse/loom/blob/main/docs/reference/errors.md#the-error-envelope-over-http)). Subclasses mirror the Python SDK:

| class                                                   | when                                                                                                                                                                                                                                                 |
| ------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValidationError`                                       | 400 / 422                                                                                                                                                                                                                                            |
| `AuthError`                                             | 401 / 403 — no or insufficient authorization for the op or namespace                                                                                                                                                                                 |
| `NotFound`                                              | 404                                                                                                                                                                                                                                                  |
| `PreconditionFailed`, `IdempotentConflict`, `WrongCell` | 409 / 412 — a version, lifecycle or idempotency precondition; `WrongCell` (code `WRONG_CELL`): the org lives in another cell, named in `cell` when known                                                                                             |
| `Locked`                                                | 423 — nothing was stored (code `LOCKED`); `reason`, `repo` and `repoPath` name a mirrored document's file to edit and commit, `refusedAction` a locked memory's act                                                                                  |
| `RateLimited`                                           | 429 past the pacing budget; `retryAfterS` is the server's hint                                                                                                                                                                                       |
| `BackendUnavailable`                                    | 5xx after the retries, or a connection that never got a response — then the message reads `cannot reach <baseUrl>: …` (or `no response from <baseUrl>: …`, or `response from <baseUrl> cut off: …`) and `code` is `NETWORK_ERROR_CODE` (`"NETWORK"`) |
| `TimeoutError`                                          | the per-call timeout elapsed; retried only for idempotent non-read-only ops (`retryTimeouts`), since the server may still be processing                                                                                                              |

For an unbound client, a 2xx whose body is not JSON (a proxy or gateway page) is a `LoomError` with `code` `INVALID_RESPONSE_CODE` (`"INVALID_RESPONSE"`); it is not retried, and `detail.message` holds the start of the body. Bound clients withhold the body and raise `SessionProtectionUnavailable`.

```ts
import { NotFound, RateLimited } from "@clickhouse/loom";
try {
  await loom.memory.get({ org, namespace, agent, memory_key: "k" });
} catch (e) {
  if (e instanceof RateLimited) schedule(e.retryAfterS);
  else if (e instanceof NotFound) {
    /* … */
  } else throw e;
}
```

## Retries, pacing, idempotency

The transport does what the Python SDK's does: a failed connection is retried with exponential backoff (3 attempts, 250 ms base; the fetch named a connect-phase error, so the server did not process the request), and so are 5xx for registry-idempotent ops — any other op only on a 408 or a 503 `AUTH_UNAVAILABLE`, which the server answers before running it — except an answer the server classes `configuration`; a 429 is retried after the server's `Retry-After` (seconds or an HTTP-date, honoured up to 60 s) for up to `ratelimitMaxWaitS` (15 s) per call; `X-RateLimit-*` headers are read so a client at the floor waits for the refill before the next request instead of taking a 429. Idempotent operations (the registry says which) get an `Idempotency-Key` automatically, so a retry after a dropped response cannot double-write; pass your own key to make two deliberate calls one. Every request carries `X-Request-Id` (the server echoes it; a `requestId` that is not 1 to 64 letters, digits, `.`, `_` or `-` is replaced by a generated one before sending, with a warning; every error has `requestId`), `User-Agent` / `X-Loom-SDK` (`loom-ts/<version>`), `X-Loom-Runtime` and `X-Loom-Retry-Count`.

A response cut off mid-body, a socket dropped after the request went out, and an op request whose fetch failure names no connect error (a browser's bare `TypeError`, and Bun, Deno or Workers) are resent as a timeout is (`retryTimeouts`), since the server may have run the call; a token the sign-in could not fetch is asked for again either way.

```ts
const loom = new LoomClient({
  baseUrl,
  apiKey,
  timeoutMs: 30_000,
  retry: { maxAttempts: 4 },
  ratelimitMaxWaitS: 30,
});
await loom.memory.set(input, { idempotencyKey: "order-1234-confirmed", timeoutMs: 5_000 });
```

A client-wide `timeoutMs` applies to every op. Left unset, each attempt waits 60 s, and 300 s for the ops the server declares a longer client timeout for: `memory.redact`, `erasure.request`, `collection.delete`, `knowledge.move`, `knowledge.restore`, `knowledge.source.worker_preview` and `erasure.export`. Under the Postgres storage authority each of the first five can wait until no server process can still be copying what it removes into ClickHouse; the preview runs a selection proof inline, and an export runs its section reads one after another. With a client-wide value set, give them a longer per-call `timeoutMs`.

The policy is one object, set on the client and overridable per call; every field is optional and validated by name:

```ts
const loom = new LoomClient({
  baseUrl,
  apiKey,
  retry: {
    maxAttempts: 5,
    backoffMs: 500,
    backoffMaxMs: 10_000,
    statuses: [408, 500, 502, 503, 504],
    totalBackoffBudgetMs: 30_000,
  },
});
await loom.memory.get(input, { retry: { maxAttempts: 1 } }); // this call: no retries
await loom.memory.setFromMessages(input, { retry: { retryTimeouts: "always" } });
```

| field                                        | default        | meaning                                                                                                                                                                    |
| -------------------------------------------- | -------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `maxAttempts`                                | 3              | total attempts including the first                                                                                                                                         |
| `backoffMs`, `backoffMaxMs`, `backoffJitter` | 250, 5000, 0.5 | exponential backoff between attempts, ±25 % jitter                                                                                                                         |
| `statuses`                                   | 408 + 5xx      | statuses retried (a 429 is paced, not retried; a redirect status is never retried)                                                                                         |
| `retryConnectionErrors`                      | true           | the connection failed, so the server never saw the request                                                                                                                 |
| `retryTimeouts`                              | `"idempotent"` | retry a timeout, a cut-off response or a socket dropped after sending: never, only for idempotent non-read-only ops (the server dedups their `Idempotency-Key`), or always |
| `respectRetryAfter`, `maxRetryAfterS`        | true, 60       | honour a `Retry-After` on a retried status (a 503 OVERLOADED sends one) up to the cap                                                                                      |
| `totalBackoffBudgetMs`                       | ∞              | total time one call may sleep between attempts                                                                                                                             |

## Logging

Pass a `logger` (four methods: debug/info/warn/error) and a `logLevel` (`debug | info | warn | error | off`; default `LOOM_LOG_LEVEL`, which also takes Python's names such as `warning` and `critical` and warns on a value it cannot read, or `warn`). The SDK writes one line per completed call at info (`memory.get 200 12 ms attempts=2 rid=…`), retries and rate-limit waits at warn, the final failure at error, and the request line with headers at debug. A credential header is one whose name ends in `Authorization`, `Cookie`, `Key`, `Secret` or `Token` in any letter case (`X-Api-Key`, `Proxy-Authorization`, `X-Auth-Token`), `Idempotency-Key` excepted; a header whose name is not an HTTP token (ASCII letters, digits and ``!#$%&'*+-.^_`|~``), such as a name that holds a space, a colon or a character outside ASCII, is a credential header too; a name is read as given, its ends not trimmed. A credential header is logged as `…` followed by the last four characters of the last word of its value, and by none when that word is eight characters or fewer; a name that ends in `Authorization` keeps its scheme word when it is `Bearer`, `Basic` or `Token` in any letter case (`Bearer …1234`), and a `Basic` credential shows no character under any credential header; a credential header's value that is not text is logged as `…` alone; any other header is logged as given, so a credential under another name belongs at a level above debug. Credential headers are redacted before they reach the sink: the key never appears at any level.

```ts
const loom = new LoomClient({ baseUrl, apiKey, logger: myPinoAdapter, logLevel: "info" });
```

## Give your agent the guide

`await bot.guide()` returns how to use Loom, written for a model: the loop,
where each kind of state goes and how to read what comes back
(the experimental `mentor.guide`, the `loom` skill in `skills/loom/`). Put it in the system
prompt of an agent that has no plugin to carry it; `guide("reference")` returns
every plane with its ops.

```ts
const systemPrompt = `You triage support tickets.\n\n${await bot.guide()}`;
```

## Ask the mentor

The store reads what your agent actually calls and names the planes it never
uses — the code index, the tracker source, documents, records, offload, the
entity graph — with the counts behind each hint. Every successful response may
carry one `X-Loom-Hint`, which the transport logs at INFO once per distinct text
and returns as `hint` / `hintCode` on `callWithResponse`; a bot that never renders a
context pack asks once at startup:

```ts
const brief = await bot.mentor(); // logs up to three hints; returns the brief
for (const h of brief.hints ?? []) console.log(h.code, h.severity, h.text, h.evidence);
```

`LOOM_MENTOR_BRIEF=on` runs it in the background on the first call instead.
Name your agent: `""`, `"-"` and `"*"` default to `sdk-ts:<script>` with a
warning, because an anonymous agent is every other anonymous caller to the
ledger, the mentor and the cost views.

## Ask the assistant

The Loom assistant answers a question about a namespace as your token: it reads
only what you may read, and each answer spends from the namespace's daily model
cost cap. `loom.assistant.stream` yields the text as it is written, then the answer
with the citations the server checked against Loom; `loom.assistant.ask`, the op,
returns one whole:

```ts
for await (const event of loom.assistant.stream({
  namespace: "support",
  question: "When are deploys frozen?",
})) {
  if (event.type === "text") process.stdout.write(event.text);
  else if (!event.answer.citations.some((c) => c.verified)) console.log("\n(no verified citation)");
}
```

An answer that began is never resent, nor one refused with a 429: asking again is a new
answer with its own spend. Abort it with `signal`; the server stops the answer too.

## The response, not just the body

`callWithResponse` returns the body with what the server said about the call: the `requestId` that finds it in the server's ledger, the `schemaVersion` it answered with, its own `serverTimingMs`, the `rateLimit` reading and how many `attempts` the call took.

```ts
const r = await loom.callWithResponse("memory.search", {
  org,
  namespace,
  agent,
  query: "deploy window",
});
console.log(r.data.results.length, r.requestId, r.serverTimingMs, r.rateLimit?.remaining);
```

## The credential

A client picks its server and credential as the Python SDK does. `profile` names a `loom login` session and uses it on the server it signed in to; it cannot be combined with `apiKey` or another `baseUrl`. Otherwise the server is `baseUrl`, else `LOOM_BASE_URL`, else `http://localhost:7777`, and the credential is the first of:

1. `tokenProvider` or `apiKey`
2. `LOOM_API_KEY`
3. a bot's `LOOM_CLIENT_ID` ([Bots and CI jobs](#bots-and-ci-jobs))
4. the session stored in `~/.loom/credentials` for that server, under the profile `LOOM_PROFILE` (default `default`)
5. the first line of `~/.loom/token`, which `loom mint-token --save` writes

Steps 4 and 5 run in Node only, on the client's first request; a browser skips them. With no credential found, requests go out without an `Authorization` header.

### Signing in

```ts
import { LoomClient, login, logout, whoami } from "@clickhouse/loom";

await login("https://loom.example.com"); // prints a URL and a code; approve on any browser
const loom = new LoomClient({ baseUrl: "https://loom.example.com" }); // uses the stored session
console.log(await whoami());
await logout();
```

`login(server?, { profile, openBrowser, echo })` runs the OAuth device authorization grant (RFC 8628): it prints a URL and a short code, opens the page when stdout is a terminal, and resolves once you approve with your password or single sign-on. The access and refresh tokens go to `~/.loom/credentials` (mode 0600), the file `loom login` and the Python SDK's `loom.login()` use, so a session made by any of them serves all three. A client refreshes the hour-long access token a minute before it expires and once more on a 401, and sends a session only to the server it signed in to. `profile: "staging"` (or `LOOM_PROFILE=staging`) keeps a second server's session beside the first, and `new LoomClient({ profile: "staging" })` uses it (the constructor reads the profile's server synchronously). `logout(profile?)` revokes the session on the server and forgets it here; `accessToken(profile?)` returns a live token for requests of your own.

`login()` takes the server's address alone, an `@` in its path written `%40`, and refuses any other before it sends a request: one that holds a `user:password@`, a query or a fragment. A client refuses such a `baseUrl` when it is built. A session stored under an address that holds an `@` is sent nothing: reading its token, renewing it, `whoami()` and `new LoomClient({ profile })` throw an `AuthError` that names the `loom login` to run, a client built on the address alone does not use it, and `logout()` forgets it here and returns `false`.

A refresh holds the lock directory `~/.loom/.credentials.lock.d`, which the Python SDK takes too, and re-reads the file first, so two processes never spend the same refresh token. A process takes the lock by renaming a private directory that holds an owner file (its pid and host) onto that path, so a lock always names its holder, and touches it every 10 s by its own clock while it holds it. A waiter breaks a lock untouched for 60 s, or one untouched for 20 s whose holder on this machine is no longer running; a Python waiter on Windows does not check the pid and waits the 60 s. Breaking a lock and releasing one both rename it away under the claim directory `~/.loom/.credentials.lock.d.breaking`, so a break never renames a lock taken after a release. Signing in is Node-only.

### The key

`headers` is an object of header names and values or is left out (`undefined` or `null`): an array of pairs, a `Headers` object, a `Map`, another iterable or a value that is not an object is refused when the client is built. `apiKey` (or `LOOM_API_KEY`) and the headers of the `headers` option are held in private fields: `JSON.stringify(loom)` shows `apiKey: "…1234"` and no header, and `util.inspect(loom)` shows neither. A blank or whitespace value is no key, so an exported-but-empty variable does not turn into `Authorization: Bearer ` and a puzzling 401: the client goes on down the list above, and with nothing found the request carries no `Authorization` header.

An error message, `JSON.stringify` and `util.inspect` of a client, its transport or a login, a log line, the lines `login()` prints and the `server` of `whoami()` name a server without any `user:password@`, query or fragment. A client follows no redirect: every request asks `fetch` for `redirect: "manual"`, and a function given as `fetch` must honour it. An op's answer with status 301, 302, 303, 307 or 308 throws a `LoomError` that is not retryable, holds nothing of the answer's `Location` header or body and says that the server answered a redirect, which the client does not follow, and to set `baseUrl` to the address the server redirects to. A sign-in request answered a redirect is not followed either: `login()`, the renewal of a stored session and `whoami()` throw that sign-in's `LoomError` with the same sentence about the redirect, and a bot login throws an `AuthError` that says the server answered one. A client bound to a session protection store withholds a redirect whose body is empty or no JSON object and raises `SessionProtectionUnavailable`.

### Bots and CI jobs

A bot registered with `loom bot create` needs no long-lived secret. With `LOOM_CLIENT_ID` set and no `apiKey` / `LOOM_API_KEY`, the client gets its own token from `/oauth/token` (an hour, less when the bot's maximum is shorter), keeps it in memory only, renews it before it runs out and retries a 401 once with a fresh one. It proves itself with one of:

- a key, set by exactly one of `LOOM_CLIENT_KEY_FILE` (a PEM file), `LOOM_CLIENT_KEY` (the PEM itself) or `LOOM_CLIENT_KEY_SECRET` (an AWS Secrets Manager id or ARN; install `@aws-sdk/client-secrets-manager`). The key is read again for each token, so rotation is picked up. P-256, Ed25519 and RSA keys sign as ES256, EdDSA and RS256.
- a workload token: `LOOM_WORKLOAD_TOKEN`, or the file `LOOM_WORKLOAD_TOKEN_FILE` (re-read for each token), or, in GitHub Actions (`permissions: id-token: write`), one asked for `LOOM_WORKLOAD_AUDIENCE`.

Bot sign-in is Node-only. `transport.apiKeyHint` reads `bot:<client id>`; pass `tokenProvider: new MachineLogin({...})`, or any `{ token(refused?) }`, to choose it in code.

### Your tokens

`loom.account` (and `bot.account` on an `Agent`) makes, lists and revokes your own tokens, as the dashboard's Settings → Tokens does. A new token is never wider than your own grants. `namespaces` is `"*"` by default: every namespace you belong to, now and later. A list without `"*"` reads exactly those, in read order, each a bare name or `{ namespace, role }`. `ttlDays` defaults to 90, `0` never expires. The token is in the answer once, with `saves_to` and each MCP client's setup in `clients`.

```ts
const loom = new LoomClient({ baseUrl, apiKey });
const mine = await loom.account.createToken(); // everything you belong to
const ci = await loom.account.createToken(["support", { namespace: "docs", role: "viewer" }], {
  name: "ci",
  role: "writer",
  ttlDays: 30,
});
console.log(ci.token, ci.saves_to, ci.expires_at);
for (const t of await loom.account.tokens()) console.log(t.name, t.namespaces, t.revoked_at);
await loom.account.revokeToken("ci");
```

A name a live token already holds is a `PreconditionFailed` with code `TOKEN_NAME_TAKEN`.

## Sessions and tools: what an agent framework holds

An agent framework wants a few things from its store: resume a session after a restart, append turns as they happen, park a large tool result behind a pointer, keep notes the next turn sees, scope everything to a tenant. Loom has an op for each; `Session` binds them to one (user, session) scope, and `AgentTools` hands the same verbs to the model.

| what the framework needs                    | loom, through the SDK                                                                                                                                       |
| ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| a new process resumes the session           | `bot.session(id, { userId }).resume({ query })` → `context.pack` as the system prompt + the transcript tail                                                 |
| turns persisted as they happen              | `session.append(...turns)` → `conversation.append` now, `memory.set_from_messages` every `flushEvery` turns (extraction, with `carryOver` turns of context) |
| a large tool result parked behind a pointer | `session.offload(text, { summary })` → `context.offload` (ZSTD, TTL, content-addressed); `session.fetch(blobKey, { pattern })` reads it back                |
| parked results that expire                  | `offload(..., { ttlSeconds })`; memory retention is the namespace's (`retention_days`)                                                                      |
| one store, many tenants                     | `new Datapack(org, namespace)`; `userId` / `sessionId` per call                                                                                             |
| semantic memory `search()`                  | `bot.recall()` / `bot.ask()`, or the model's `loom_recall` / `loom_ask` tools                                                                               |

```ts
const bot = new Datapack("acme", "support", { baseUrl, apiKey }).agent("assistant");
const session = bot.session("thread-42", { userId: "u1", flushEvery: 8 });

const { system, messages } = await session.resume({ query: "resume the billing migration" });
// … run the model with `system` and `messages` …
await session.append({ role: "user", content: userText }, { role: "assistant", content: reply });
const blob = await session.offload(buildLog, { summary: "pytest run 812" });
await session.note(blob.pointer); // the next turn's pack carries the pointer, not the log
await session.close(); // flush → extraction
```

If the namespace has conversation logging off (the default; an admin of the namespace, or a writer in a namespace of their own, turns it on with `conversation.set_logging`), the session warns once, sets `transcriptStored = false` and keeps extracting.

`bot.tools(scope)` gives a model six loom verbs — `loom_remember`, `loom_recall`, `loom_ask`, `loom_offload`, `loom_fetch`, `loom_note` — as tool definitions in the shape each provider expects, and one dispatcher:

```ts
const tools = bot.tools({ userId: "u1", sessionId: "thread-42" });
const completion = await openai.chat.completions.create({
  model,
  messages,
  tools: tools.definitions("openai"),
});
for (const call of completion.choices[0].message.tool_calls ?? []) {
  messages.push({
    role: "tool",
    tool_call_id: call.id,
    content: await tools.execute(call.function.name, call.function.arguments),
  });
}
// Anthropic: tools.definitions("anthropic"); anything that takes JSON schema: tools.definitions()
```

`execute()` returns the string the model reads (compact JSON, or a line it can act on:
"no parked text under blob_key=…") and validates required arguments with messages a model
can correct. `loom_remember` preserves the server receipt, including no-op merges,
canonical keys and conflict peers; `stored` confirms a persisted row. `loom_recall`
preserves abstention, code freshness, row status, provenance and verification metadata
when supplied. `retrieval_risk` and `retrieval_confidence` score non-governed hits;
`governed` identifies authoritative definitions and `term_leg` reports the definition
lookup status. Memory results remain valid JSON under `maxResultChars`: whole omitted
memories are counted in `omitted`, and metadata that cannot fit returns `insufficient`
and `metadata_omitted`. A budget too small for that marker is rejected before the call.
Other tools truncate oversized text.
[`examples/session-resume`](https://github.com/ClickHouse/loom/tree/main/sdk/typescript/examples/session-resume/)
is the two-process run with a real `gpt-4o-mini` tool-use turn.

The compact `loom_remember` schema does not expose file or repository association. The
application can pass `files` and `tags` through `bot.remember(key, value, options)` or
`bot.call("memory.set", body)`. Use the matching `repo:<id>` tag established by the
integration, or a configured code namespace. `code.repos` reports `primary_namespace`
for shared file rules. Do not infer a repository from the enabled lookup tools. Linking runs
asynchronously, and provenance does not attest that code is unchanged. See
[memories linked to code](https://github.com/ClickHouse/loom/blob/main/docs/concepts/memory.md#memories-linked-to-code).

An explicit code namespace offers a read-only lookup before the memory tools. Use
`only` for a code-only loop; memory tools keep the Agent's memory namespace:

```ts
const tools = bot.tools(
  { userId: "u1", sessionId: "thread-42" },
  { codeNamespace: "code-repo", only: ["loom_code_lookup"], maxResultChars: 12000 },
);
const definitions = tools.definitions("openai");
const result = await tools.execute("loom_code_lookup", {
  kind: "callers",
  target: "pkg.Reader.read",
  depth: 2,
});
```

The model selects `symbol`, `search`, `callers` or `impact`; the application fixes scope
and request budgets. Code results fit the configured cap as valid JSON with explicit
whole-body or row omissions. Honor abstention, ambiguity, citations and graph lower
bounds. See the [code tools guide](https://loom.clickhouse.com/docs/guides/code-tools/)
and [`examples/code-lookup`](https://github.com/ClickHouse/loom/tree/main/sdk/typescript/examples/code-lookup/).

A pipeline that writes a coding agent's prompt itself can put the code index's pointers
above the task before the agent starts:

```ts
const block = await bot.pointerBlock(issueText, { namespace: "code-repo" });
const taskPrompt = block ? `${block}\n\n${issueText}` : issueText;
```

It is built by the coding-agent plugins' rule (the same query, and the same gate and
text for the same answer), or `""` when the index does not stand behind its answer. One
`code.search` with no reranker and no model-backed leg, unless `serverDefaults: true`
leaves both to the deployment's settings; of the prompt it sends at most 2,000 characters of the request inside it, with
credentials replaced. See the
[code pointers guide](https://loom.clickhouse.com/docs/guides/issue-code-pointers/).

## Probe before you rely

```ts
import { probe } from "@clickhouse/loom";
const p = await probe(loom, {
  ops: ["memory.ask", "context.pack"],
  fields: { "memory.search": ["exclude_keys"] },
});
if (!p.ok) console.warn(p.missingOps, p.missingFields);
```

`ops.capabilities` lists what the deployment serves, with request fields, so a client learns about a missing op or field once instead of at a 404 or 422 mid-session. `p.unknownToSdk` names ops the server has that this SDK version does not.

`loom.capabilities()` pairs that list with what the bearer token itself says (its `roles` / `ns_roles`, decoded, not verified) so an integration does not poll ops its token cannot call. `canCall` is three-valued: `true` / `false` when both the op's required role and the token's role are known, `undefined` when the SDK cannot tell — then make the call and let the server decide.

```ts
const caps = await loom.capabilities();               // cached 60 s
if (caps.canCall("conflicts.list", namespace) !== false) await loom.conflicts.list({ org, namespace });
if (await bot.canCall("cost.budget_status")) …        // the Agent's own namespace
caps.callable(namespace);                             // every served op this token may call there
```

## Pagination

```ts
import { collect, paginate } from "@clickhouse/loom";
for await (const doc of paginate((cursor) =>
  loom.knowledge.list({ org, namespace, limit: 100, cursor }),
)) {
  /* … */
}
const recentAudit = await collect(
  paginate((cursor) => loom.audit.list({ org, namespace, cursor })),
  50,
);
```

## AI SDK

```ts
import { loomTools } from "@clickhouse/loom/integrations/ai-sdk";
const tools = loomTools(bot, { userId: "u-42" }); // generateText({ model, tools, prompt }) from ai
```

Loom's agent verbs (`AgentTools`) as an AI SDK `ToolSet` built with `tool()` and `jsonSchema()` from `ai`, an optional peer dependency (7.x).

## Claude API memory tool

```ts
import { loomMemoryTool } from "@clickhouse/loom/integrations/claude-memory";
const memory = loomMemoryTool(bot, { store: "u-42" }); // client.beta.messages.toolRunner({ tools: [memory], ... })
```

The Claude API memory tool's commands (`view`, `create`, `str_replace`, `insert`, `delete`, `rename`) over Loom documents: each file under `/memories` is the document `loom-memory://<store>/memories/<path>`, the same documents the Python `loom.integrations.claude_memory` tools read. Built with `betaMemoryTool` from `@anthropic-ai/sdk`, an optional peer dependency (1.8.x or 1.11.x). `loomMemoryHandlers(bot, { store })` returns the command handlers alone, for a loop that dispatches the calls itself.

## LangChain.js

```ts
import {
  LoomKnowledgeRetriever,
  LoomMemoryRetriever,
} from "@clickhouse/loom/integrations/langchain";
const docs = await new LoomKnowledgeRetriever(bot, { k: 3 }).invoke("refund policy");
const memories = await new LoomMemoryRetriever(bot, { scope: { userId: "u-42" } }).invoke(
  "which seat?",
);
```

Both extend `BaseRetriever` from `@langchain/core` (install it next to the SDK; it is an optional peer dependency) and return one `Document` per document chunk (`knowledge.search`) or memory (`memory.search`). The memory retriever returns nothing when loom abstains, and leaves out memories below the floor, unless `honourAbstain: false`.

## LangGraph.js

```ts
import { Annotation, END, START, StateGraph } from "@langchain/langgraph";
import { LoomStore } from "@clickhouse/loom/integrations/langgraph";
const State = Annotation.Root({ seat: Annotation<string> });
const graph = new StateGraph(State)
  .addNode("prefs", async (state, config) => {
    const saved = await config.store?.get(["users", "alice"], "prefs");
    if (saved) return { seat: saved.value.seat };
    await config.store?.put(["users", "alice"], "prefs", { seat: state.seat });
    return {};
  })
  .addEdge(START, "prefs")
  .addEdge("prefs", END)
  .compile({ store: new LoomStore(bot, { tags: ["support"] }) });
```

Nodes read and write the store through `config.store`. `LoomStore` extends `BaseStore` from `@langchain/langgraph-checkpoint` (install it next to the SDK; it is an optional peer dependency). It stores each item as a Loom memory, so graphs written in Python and TypeScript read each other's items under the same org and namespace.

The compiled-graph store wrapper forwards neither `index` nor `ttl`, so puts from graph nodes are always semantic and never expire. A direct `batch()` call keeps both:

```ts
import { LoomStore } from "@clickhouse/loom/integrations/langgraph";
const store = new LoomStore(bot);
await store.batch([
  { namespace: ["users", "alice"], key: "prefs", value: { seat: "aisle" }, index: false, ttl: 30 },
]);
const [item] = await store.batch([{ namespace: ["users", "alice"], key: "prefs" }]);
const names = await store.listNamespaces({ prefix: ["users"], maxDepth: 2 });
```

`ttl` is in minutes and `index: false` stores an episodic memory that search does not rank. Writes need a nonempty namespace. A ranked search reads at most 50 candidates (`searchTopKCap`, 1 to 500). `listNamespaces` works on the store but not from graph nodes, because the wrapper inherits upstream's method, which throws. See [the memory mapping and limits](https://github.com/ClickHouse/loom/blob/main/docs/features/integrations/frameworks.md#langgraph).

## Mastra

```ts
import { loomTools } from "@clickhouse/loom/integrations/mastra";
const tools = loomTools(bot, { userId: "u-42" }); // new Agent({ id, name, model, instructions, tools }) from @mastra/core/agent
```

Loom's agent verbs (`AgentTools`) as Mastra tools keyed by name, built with `createTool` from `@mastra/core`, an optional peer dependency (1.83.x, whose dependencies need Node 22.22 or later).

`LoomMemoryStorage` implements Mastra's native memory storage domain for one resource:

```ts
import { MastraCompositeStore } from "@mastra/core/storage";
import { Memory } from "@mastra/memory";
import { LoomMemoryStorage } from "@clickhouse/loom/integrations/mastra";

const memory = new Memory({
  storage: new MastraCompositeStore({
    id: "loom",
    domains: { memory: new LoomMemoryStorage(bot, { resourceId: "u-42" }) },
  }),
  options: {
    semanticRecall: false,
    observationalMemory: false,
    workingMemory: { enabled: true, scope: "resource" },
  },
});
```

Run `npm install --save-exact @mastra/memory@1.41.2`. Construct a separate storage and `Memory`
instance for each end-user: `resourceId` is the actual Loom `user_id`, so user erasure
includes all threads, messages and working memory. Keep the same Loom agent and optional
`storeId` when resuming in another process. Resource reassignment, observational memory,
run fencing, atomic working-memory merges and cloning are unsupported. Data stays in
your Loom deployment; the adapter adds no database, vector store or cache. First
resource patches require server support for `memory.set.if_match_sha256="absent"`;
older servers refuse creation without an unconditional fallback. Deletion targets the
exact observed version and rejects concurrent rewrites. See
[the memory contract and limits](https://github.com/ClickHouse/loom/blob/main/docs/features/integrations/frameworks.md#mastra).

## OpenAI Agents SDK

```ts
import { loomTools } from "@clickhouse/loom/integrations/openai-agents";
const tools = loomTools(bot, { userId: "u-42" }); // new Agent({ name: "assistant", tools }) from @openai/agents
```

Loom's agent verbs (`AgentTools`: `loom_remember`, `loom_recall`, `loom_ask`, `loom_offload`, `loom_fetch`, `loom_note`) as function tools built with `tool()` from `@openai/agents`, an optional peer dependency, bound to one user, session or run.

```ts
import { LoomSession } from "@clickhouse/loom/integrations/openai-agents";
const session = new LoomSession(bot, "trip-42", { userId: "u-42" }); // run(assistant, input, { session })
```

`LoomSession` is the SDK's `Session` over loom: the conversation history of one session, as episodic memories of the user's loom session, separate rows from Python because the SDKs use different native item formats.

## Strands Agents

```ts
import { LoomMemoryStore } from "@clickhouse/loom/integrations/strands";
const store = new LoomMemoryStore(bot, { tags: ["customer"], scope: { userId: "u-42" } });
// new MemoryManager({ stores: [store] }) from @strands-agents/sdk
await store.add("Prefers an aisle seat", { source: "chat" });
const entries = await store.search("which seat?", { maxSearchResults: 3 });
```

No dependency on the Strands package: the `MemoryStore` shape (`name`, `writable`, `add(content, metadata)`, `search(query, { maxSearchResults })`) is structural, and the store behaves like the Python adapter. A write is one `memory.set` keyed `strands/<sha256 prefix>` of the content, so re-adding a fact is idempotent and both SDKs write the same key. The metadata's short `kind`, `source`, `topic` and `category` strings become `key:value` tags. A search is limited to the store's tags and `memoryType` (default `semantic`); it returns nothing when loom abstains and leaves out hits below the floor, unless `honourAbstain: false`; each entry carries `memory_key`, `memory_type`, `similarity` and, when known, `source` and `valid_at`.

## How the types stay true

`src/generated/ops.ts` is produced by `python scripts/codegen/sdk_ts_gen.py` from `server.operations.registry.ALL_OPERATIONS` (one TypeScript interface per Pydantic input/output model, shared definitions hoisted once). CI runs it with `--check`, so a server change that alters a request or response shape cannot merge without regenerating the SDK's types. Dates ride the wire as ISO-8601 strings; unconstrained `Any` fields are `unknown`.

## Examples

[`examples/`](https://github.com/ClickHouse/loom/tree/main/sdk/typescript/examples/) holds runnable, self-contained scripts whose READMEs show the actual run: start with [agent-memory](https://github.com/ClickHouse/loom/tree/main/sdk/typescript/examples/agent-memory/) (probe → remember → recall → ask with citations → outcome; typed errors), then [session-resume](https://github.com/ClickHouse/loom/tree/main/sdk/typescript/examples/session-resume/) (a session resumed in a new process, a parked tool result, a real model calling loom's tools).

## Development

```bash
npm install
npm run check                 # biome lint + tsc --noEmit + version check + README examples + vitest
npm run check:dist            # tsdown build (ESM + CJS) + dist tests + publint + arethetypeswrong
npm run docs                  # typedoc → docs/api
LOOM_BASE_URL=… LOOM_API_KEY=… LOOM_ORG=dev npm run test:integ   # against a live loom
python ../../scripts/codegen/sdk_ts_gen.py     # regenerate the types after a server change
```

The package ships ESM (`dist/index.mjs`) and CommonJS (`dist/index.cjs`) with their own declaration files, has no side effects, and imports no Node built-in (it runs on `fetch`). `test/package/root-exports.json` lists every runtime export and `test/package/exports.test.ts` checks both bundles against it; adding one is a deliberate API change. `src/types.test-d.ts` holds the type-level contract (what `call`, the group accessors and `Body<K>` infer and reject), checked by `vitest --typecheck` inside `npm test`. `prepublishOnly` runs both check scripts.
