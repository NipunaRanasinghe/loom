/**
 * The wire: `POST {baseUrl}/v1/{op}` with a JSON body.
 *
 * Mirrors the Python SDK's `Transport`: a failed connection is retried with
 * exponential backoff (the server did not process the request), and a 5xx only for an
 * idempotent op or a code the server answers before running it; a 429 is
 * retried after the server's `Retry-After` for at most `ratelimitMaxWaitS` per
 * call before `RateLimited` surfaces; a timeout, a cut-off response or a socket
 * dropped after sending is retried only for an op the server dedups (the server
 * may still be processing). The per-call timeout and the caller's `signal`
 * cover the whole exchange, body included, and every sleep between attempts:
 * an aborted signal sends nothing more. Idempotent ops that are not read-only
 * get an `Idempotency-Key` unless the caller supplied one (the server keeps no
 * replay of a read-only op); every call carries `X-Request-Id` so a failure can be
 * found in the server's ledger. Response `X-RateLimit-*` headers are read so
 * a client at the floor paces itself before the next request.
 *
 * The credential lives in an ECMAScript private field, so
 * `JSON.stringify(transport)` and `util.inspect` never carry it and a blank
 * key is no key; every request identifies the SDK (`User-Agent`,
 * `X-Loom-SDK`, `X-Loom-Runtime`, `X-Loom-Retry-Count`); `Retry-After` is
 * parsed as seconds or an HTTP-date; `postWithMeta` returns the response
 * metadata (`CallResult`) alongside the body.
 *
 * `get` reads a path outside the op registry (`me/service_accounts`) the same
 * way: same credential, retries and errors, no body and no Idempotency-Key.
 *
 * Instead of a static `apiKey`, a `tokenProvider` (a bot's `MachineLogin`, a
 * `loom login` session's `StoredLogin`) hands over the token for each
 * request; a 401 is sent once more with a fresh one, and the token never goes
 * to an origin other than the provider's. A provider's empty token sends no
 * Authorization header.
 *
 * A key, or a provider's token, that is not printable ASCII once its ends are
 * trimmed is refused before a request is built on it, and a request whose headers
 * the runtime's `Headers` refuses is not sent: neither error holds a header value.
 *
 * No redirect is followed: every request asks `fetch` for `redirect: "manual"`, which a
 * function given as `fetch` must honour, so a request's body, its headers and its token go
 * to `baseUrl` alone. An answer with status 301, 302, 303, 307 or 308, or one that came
 * through a redirect, is an error, never the op's answer, and is not asked again.
 */

import { checkBaseUrl } from "./address.js";
import {
  AuthError,
  BackendUnavailable,
  classed,
  connectFailed,
  errorFromResponse,
  INVALID_RESPONSE_CODE,
  LoomError,
  NETWORK_ERROR_CODE,
  NEVER_RETRIED,
  PastTimeNotAnswered,
  RateLimited,
  TimeoutError,
} from "./errors.js";
import { OP_BY_NAME, type OpName } from "./generated/ops.js";
import {
  consoleLogger,
  DEFAULT_LOG_LEVEL,
  type Logger,
  type LogLevel,
  NOOP_LOGGER,
  parseLogLevel,
  redactHeaders,
  redactSecret,
  withLevel,
  writesDebug,
} from "./logging.js";
import type { TokenProvider } from "./machine.js";
import { checkApplied } from "./not-applied.js";
import { protectEventStream } from "./protected-stream.js";
import {
  backoffDelayMs,
  DEFAULT_RETRY_POLICY,
  type RetryOverride,
  type RetryPolicy,
  resolveRetryPolicy,
} from "./retry.js";
import { retryAfterFrom, retryHint } from "./retry-after.js";
import { envVar, HEADER_TEXT, isBrowser, runtimeIdent } from "./runtime.js";
import {
  boundProtection,
  decodeAnswer,
  observeJsonResponse,
  refuseResponse,
  requireAutomaticAllowed,
  requireAutomaticLocallyAllowed,
  responseRoots,
  type SessionCapture,
  type SessionProtection,
} from "./session-protection.js";
import { trimTrailingSlashes } from "./slashes.js";
import { decodeTokenClaims, type TokenClaims } from "./token.js";
import { SDK_IDENT } from "./version.js";

export type FetchLike = (input: string, init: RequestInit) => Promise<Response>;

export interface TransportOptions {
  baseUrl: string;
  /** Application-owned durable control; binding a handle alone sends no declaration. */
  sessionProtection?: SessionProtection;
  /**
   * Send `X-Loom-Session-Protection: v1` with every request: the promise that text of a private source
   * reaches nothing this client sends later on its own. Needs `sessionProtection`, which keeps the promise.
   */
  declareSessionProtection?: boolean;
  apiKey?: string;
  /** A credential fetched per request (a bot's `MachineLogin`, a `StoredLogin`); not with `apiKey`. */
  tokenProvider?: TokenProvider;
  /**
   * Per-call timeout, on each attempt: the wait for the token and then for the response; overridable per request.
   * Default 60 s; while unset, an op whose spec names a `clientTimeoutMs` gets that. Set, it applies to every op.
   */
  timeoutMs?: number;
  /** The retry policy; every field optional, validated by name. */
  retry?: RetryOverride;
  /** Where log lines go. Default: `console` at `logLevel`; pass your own sink to route them. */
  logger?: Logger;
  /** debug | info | warn | error | off. Default `LOOM_LOG_LEVEL` or `warn`. */
  logLevel?: LogLevel;
  /** Total time one call may wait on 429 Retry-After hints. Default 15 s; 0 disables. */
  ratelimitMaxWaitS?: number;
  /** The consumer label stored on every ledger row; added to each body as `consumer` unless the caller set one. */
  consumer?: string;
  /** Act on behalf of another subject (X-Loom-On-Behalf-Of); needs the impersonation grant. */
  onBehalfOf?: string;
  /**
   * Extra headers on every request: an object of header names and values, read by its own
   * properties, or left out (`undefined` or `null`). An array of pairs, a `Headers` object,
   * a `Map`, another iterable or a value that is not an object is refused when the transport
   * is built.
   */
  headers?: Record<string, string>;
  /**
   * Injected fetch (tests, custom agents). Default: globalThis.fetch. Every request asks it for
   * `redirect: "manual"`, which it must honour: an answer that came through a redirect is refused.
   */
  fetch?: FetchLike;
  /** Injected sleep (tests); it may return early on `signal`, the transport checks it after. */
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
  /** Injected clock for the pacing window (tests). */
  now?: () => number;
}

export interface CallOptions {
  /** Explicit SDK control for automatic work, outside the operation body. */
  capture?: SessionCapture;
  /** Retained response observers for an explicit invocation; does not make it automatic. */
  observe?: SessionCapture;
  timeoutMs?: number;
  idempotencyKey?: string;
  /** Sent as `X-Request-Id` when it is 1 to 64 letters, digits, `.`, `_` or `-` (the form the
   *  server keeps); otherwise a random id is sent, so the logs and the server name one id. */
  requestId?: string;
  /** The run this call belongs to, sent as `X-Loom-Run-Id`: the server names it on the call's
   *  ledger row, which is the only way to name a run on an op whose input has no `run_id`.
   *  A label, never a filter. Not sent for `""`, `"-"`, or an id that is not a header value
   *  (a character outside printable ASCII). */
  runId?: string;
  signal?: AbortSignal;
  /** Per-call retry override; `{ maxAttempts: 1 }` disables retries for this call. */
  retry?: RetryOverride;
}

/** `runId` as an `X-Loom-Run-Id` value, or `undefined` when it names no run or cannot be a
 *  header value: a label never fails the call it is on. */
function runLabel(runId: string | undefined): string | undefined {
  const id = (runId ?? "").trim();
  return id && id !== "-" && HEADER_TEXT.test(id) ? id : undefined;
}

/** The option behind each header the SDK builds from one. */
const HEADER_OPTION: ReadonlyMap<string, string> = new Map([
  ["X-Loom-On-Behalf-Of", "onBehalfOf"],
  ["Idempotency-Key", "idempotencyKey"],
  ["X-Loom-Namespace", "namespace"],
]);

/**
 * What a refusal says of the first of `headers` the runtime refuses alone: the option to
 * fix for a header the SDK builds from one, else the `headers` option. Never a header
 * name a caller wrote, and never a value.
 */
function refusedHeader(headers: Record<string, string>): string {
  for (const entry of Object.entries(headers)) {
    try {
      new Headers([entry]);
    } catch {
      const option = HEADER_OPTION.get(entry[0]);
      return option
        ? `the ${option} option holds a character a header cannot carry`
        : "a header of the headers option holds a character it cannot carry";
    }
  }
  return "a header of this request holds a character it cannot carry";
}

/**
 * Refuse a request whose headers the runtime's own `Headers` cannot carry, before
 * `fetch` is handed them. The error names the option to fix and the type of the
 * runtime's error and has no cause, so it holds no header name a caller wrote and no
 * value.
 */
function checkHeaders(op: string, headers: Record<string, string>): void {
  try {
    new Headers(headers);
  } catch (e) {
    const kind = e instanceof Error ? e.name : "Error";
    throw classed(new LoomError(`${op}: not sent: ${refusedHeader(headers)} (${kind})`, { op }), "input", false);
  }
}

/**
 * The `headers` option as the object of names and values it is read as, by its own
 * properties; none for `undefined` and `null`. A value that is not an object, or that is
 * iterable, is refused, with any own property it holds; `op` is the request it was passed
 * for, when there is one. The refusal holds no part of the option.
 */
function headersOption(headers: unknown, op?: string): Record<string, string> {
  if (headers === undefined || headers === null) return {};
  if (typeof headers === "object" && !(Symbol.iterator in headers)) return headers as Record<string, string>;
  const said =
    "headers must be an object of header names and values; " +
    "an array of pairs, a Headers object, a Map or another iterable is not read";
  const err =
    op === undefined ? new LoomError(`Transport: ${said}`) : new LoomError(`${op}: not sent: ${said}`, { op });
  throw classed(err, "input", false);
}

export interface RateState {
  limit: number;
  remaining: number;
  resetAtMs: number;
}

/**
 * Throw `PastTimeNotAnswered` when the request asked the op for another time and the
 * answer has no coverage block: a server that did not read the time field served
 * today's state. An op whose answer never carries the block is not checked.
 */
function requireCoverage(op: string, body: unknown, result: CallResult<unknown>): void {
  const spec = OP_BY_NAME[op as OpName];
  if (!spec?.timeFields || !spec.coverageField) return;
  const asked = (body ?? {}) as Record<string, unknown>;
  const sent = spec.timeFields.filter((f) => asked[f] !== undefined && asked[f] !== null);
  const answer = (result.data ?? {}) as Record<string, unknown>;
  const block = answer[spec.coverageField];
  if (sent.length === 0 || (block !== undefined && block !== null)) return;
  throw classed(
    new PastTimeNotAnswered(
      `${op} was sent ${sent.join(", ")} and its answer carries no ${spec.coverageField}: the server that ` +
        "answered did not read the time field and served today's state. Send the request again; " +
        "during a rolling upgrade an older build answers this way.",
      sent,
      { op, status: result.status, requestId: result.requestId },
    ),
    "dependency",
    true,
  );
}

/** One successful call with the metadata the server sent. */
export interface CallResult<T> {
  data: T;
  /** HTTP status of the successful response. */
  status: number;
  /** The `X-Request-Id` the server echoed: finds the call in its ledger. */
  requestId: string;
  /** `X-Schema-Version`: the wire schema the server answered with. */
  schemaVersion: string;
  /** The `app` duration in `Server-Timing`: the server's own measure of the request, if sent. */
  serverTimingMs: number | undefined;
  /** The `X-RateLimit-*` reading on this response, if the endpoint sends one. */
  rateLimit: RateState | undefined;
  /** How many HTTP attempts this call took (1 = no retry). */
  attempts: number;
  /** The store's one-line advice for this call (`X-Loom-Hint`), if sent. */
  hint?: string;
  /** The hint's code (`X-Loom-Hint-Code`), for `mentor.brief`'s adoption table. */
  hintCode?: string;
}

/** Sleep `ms`, or less when `signal` aborts (the caller's next send then throws). */
export function defaultSleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise<void>((resolve) => {
    const done = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal?.addEventListener("abort", done, { once: true });
  });
}

export class Transport {
  readonly baseUrl: string;
  readonly sessionProtection: SessionProtection | undefined;
  /** Distinct `X-Loom-Hint` texts already logged by this transport. */
  private readonly hintsSeen = new Set<string>();
  /** The bearer token; a private field, invisible to JSON.stringify / inspect. */
  #apiKey: string | undefined;
  /** Hands over the bearer token per request, when there is no static key. */
  #provider: TokenProvider | undefined;
  /** Every header sent with each request but the bearer; a private field, as the key is. */
  readonly #headers: Record<string, string>;
  /** Each attempt's timeout, but for an op with a `clientTimeoutMs` while `timeoutMs` is unset; it also bounds durable Session state barriers. */
  readonly timeoutMs: number;
  /** `timeoutMs` was not given, so an op's own `clientTimeoutMs` applies. */
  private readonly timeoutUnset: boolean;
  /** The resolved retry policy. */
  readonly retry: RetryPolicy;
  readonly log: Logger;
  private readonly ratelimitMaxWaitMs: number;
  private readonly fetchImpl: FetchLike;
  private readonly sleep: (ms: number, signal?: AbortSignal) => Promise<void>;
  private readonly now: () => number;
  private readonly rate = new Map<string, RateState>();
  /** The consumer label; the wire carries it as a body field, `consumer`. */
  readonly consumer: string;

  constructor(opts: TransportOptions) {
    this.sessionProtection = opts.sessionProtection;
    this.baseUrl = trimTrailingSlashes(opts.baseUrl);
    // Every message, log line and string form of this transport names `baseUrl` as it is.
    checkBaseUrl(this.baseUrl);
    // A blank or whitespace key is no key: an exported-but-empty LOOM_API_KEY
    // must not send `Bearer ` and turn a clear 401 into a puzzle.
    this.#apiKey = opts.apiKey?.trim() || undefined;
    // Refused when built, so no request is built on it; the refusal holds no part of the key.
    if (this.#apiKey && !HEADER_TEXT.test(this.#apiKey))
      throw classed(
        new LoomError(
          "Transport: apiKey (or LOOM_API_KEY) must be printable ASCII: " +
            "it holds a line break or another character outside printable ASCII",
        ),
        "input",
        false,
      );
    if (this.#apiKey && opts.tokenProvider) throw new LoomError("Transport: pass apiKey or tokenProvider, not both");
    this.#provider = opts.tokenProvider;
    this.#headers = {
      "Content-Type": "application/json",
      Accept: "application/json",
      "X-Loom-SDK": SDK_IDENT,
      "X-Loom-Runtime": runtimeIdent(),
      ...headersOption(opts.headers),
    };
    // Browsers forbid setting User-Agent on fetch; everywhere else it names the SDK.
    if (!isBrowser() && !("User-Agent" in this.#headers)) this.#headers["User-Agent"] = SDK_IDENT;
    // `apiKey` is the one credential: a caller header of any case would ride along as a second one.
    for (const name of Object.keys(this.#headers))
      if (name.toLowerCase() === "authorization") delete this.#headers[name];
    this.consumer = opts.consumer ?? "";
    if (opts.onBehalfOf) this.#headers["X-Loom-On-Behalf-Of"] = opts.onBehalfOf;
    if (opts.declareSessionProtection) {
      // The declaration promises what only a handle enforces.
      if (!opts.sessionProtection)
        throw classed(
          new LoomError("Transport: declareSessionProtection needs a sessionProtection handle"),
          "input",
          false,
        );
      // One value: the server reads a repeated header as no declaration.
      for (const name of Object.keys(this.#headers))
        if (name.toLowerCase() === "x-loom-session-protection") delete this.#headers[name];
      this.#headers["X-Loom-Session-Protection"] = "v1";
    }
    this.timeoutMs = opts.timeoutMs ?? 60_000;
    this.timeoutUnset = opts.timeoutMs === undefined;
    this.retry = resolveRetryPolicy(DEFAULT_RETRY_POLICY, opts.retry);
    this.log = resolveLogger(opts.logger, opts.logLevel);
    this.ratelimitMaxWaitMs = Math.max(0, (opts.ratelimitMaxWaitS ?? 15) * 1000);
    const f = opts.fetch ?? (globalThis.fetch as FetchLike | undefined);
    if (!f) throw new LoomError("no fetch available: pass `fetch` in TransportOptions");
    this.fetchImpl = f;
    this.sleep = opts.sleep ?? defaultSleep;
    this.now = opts.now ?? (() => Date.now());
  }

  /** The last X-RateLimit-* reading for an op path, if the server sent one. */
  rateState(op: string): RateState | undefined {
    return this.rate.get(op);
  }

  /** Whether a key or a token provider is set; a provider may find nothing to send (no stored login, no token file), and then no Authorization header goes out. */
  get hasCredential(): boolean {
    return this.#apiKey !== undefined || this.#provider !== undefined;
  }

  /** Redacted: `…1234`, the provider's label (`bot:<client id>`), or `none`. */
  get apiKeyHint(): string {
    if (this.#provider) return this.#provider.label ?? "token provider";
    return this.#apiKey ? redactSecret(this.#apiKey) : "none";
  }

  /**
   * The bearer token's payload (org, namespaces, roles, ns_roles), decoded, not verified;
   * undefined without a JWT. A provider's token is the one in hand: none before the first request.
   */
  tokenClaims(): TokenClaims | undefined {
    return decodeTokenClaims(this.#provider ? this.#provider.current?.() : this.#apiKey);
  }

  /** What JSON.stringify and inspect show: never the credential. */
  toJSON(): Record<string, unknown> {
    return {
      baseUrl: this.baseUrl,
      apiKey: this.apiKeyHint,
      consumer: this.consumer,
      sdk: SDK_IDENT,
      retry: { ...this.retry, statuses: Array.from(this.retry.statuses) },
    };
  }

  /** POST one operation. `body` is sent as-is (the caller has typed it). */
  async post<T = unknown>(op: string, body: unknown, opts: CallOptions = {}): Promise<T> {
    return (await this.postWithMeta<T>(op, body, opts)).data;
  }

  /** `post`, returning the body with the response metadata. */
  async postWithMeta<T = unknown>(op: string, body: unknown, opts: CallOptions = {}): Promise<CallResult<T>> {
    const result = await this.send<T>("POST", op, body, opts);
    requireCoverage(op, body, result);
    checkApplied(op, body, result);
    return result;
  }

  /** GET `{baseUrl}/v1/{path}`: a read, so retried like a read-only op. */
  async get<T = unknown>(path: string, opts: CallOptions = {}): Promise<T> {
    return (await this.send<T>("GET", path, undefined, opts)).data;
  }

  /**
   * POST raw bytes to `{baseUrl}/v1/{path}` with `query` as its parameters
   * (`knowledge.upload`, which takes a file's bytes as the body). The server
   * keeps no Idempotency-Key for it, so it is retried after a connection failure
   * and on an answer only when that proves it never ran (a second upload a retry
   * leaves expires unused), and a 429 is paced as an op's is.
   */
  async postBytes<T = unknown>(
    path: string,
    query: Record<string, string>,
    data: Uint8Array,
    opts: CallOptions = {},
  ): Promise<T> {
    return (await this.send<T>("POST", path, data, opts, new URLSearchParams(query).toString())).data;
  }

  /**
   * One streamed POST to `{baseUrl}{path}`, a route outside the op registry (the
   * assistant's chat): the response once the server answered 2xx, its body for the
   * caller to read as it arrives. It is not resent after a 429 or a failure: a streamed
   * answer runs once. A 401 with a token provider is sent once more with a fresh token,
   * as an op is: the server refuses it before the answer starts. A 4xx/5xx throws its
   * typed error; a redirect is not followed and throws the transport's error for one; a
   * failed connection throws `BackendUnavailable` with code `NETWORK`; an abort through
   * `signal`, at any point, throws "aborted by caller".
   */
  async stream(
    path: string,
    body: unknown,
    opts: {
      headers?: Record<string, string>;
      signal?: AbortSignal;
      capture?: SessionCapture;
      observe?: SessionCapture;
    } = {},
  ): Promise<Response> {
    const roots = responseRoots(this.sessionProtection, opts.capture, opts.observe);
    const automatic = opts.capture !== undefined;
    const payload = JSON.stringify(body);
    if (!path.startsWith("/") || path.startsWith("//"))
      throw classed(new LoomError(`not a path on ${this.baseUrl}: ${path}`), "input", false);
    // Refused before a token is asked for and before a request is built.
    const extra = headersOption(opts.headers, path);
    const url = `${this.baseUrl}${path}`;
    const requestId = randomId();
    const aborted = (cause?: unknown) =>
      classed(new LoomError(`${path}: aborted by caller`, { op: path, cause, requestId }), "input", false);
    const provider = this.#provider;
    let refused: string | undefined;
    let refusal: LoomError | undefined;
    for (;;) {
      const headers: Record<string, string> = {
        ...this.#headers,
        ...extra,
        Accept: "text/event-stream",
        "X-Request-Id": requestId,
      };
      let bearer = "";
      if (this.#apiKey) headers.Authorization = `Bearer ${this.#apiKey}`;
      else if (provider) {
        const token = await this.providerBearer(
          provider,
          url,
          path,
          (handed) => untilAborted(handed(), opts.signal, aborted),
          refused,
          refusal,
        );
        bearer = token.bearer;
        if (token.sent) headers.Authorization = `Bearer ${token.sent}`;
      }
      if (automatic) await boundProtection(requireAutomaticAllowed(roots, true), roots, this.timeoutMs, opts.signal);
      requireAutomaticLocallyAllowed(roots, automatic);
      checkHeaders(path, headers);
      let res: Response;
      try {
        res = await this.fetchImpl(url, {
          method: "POST",
          headers,
          body: payload,
          redirect: "manual",
          signal: opts.signal,
        });
      } catch (e) {
        if (opts.signal?.aborted) throw aborted(e);
        const err = new BackendUnavailable(`${path}: cannot reach ${this.baseUrl}: ${describe(e)}`, {
          op: path,
          cause: e,
          requestId,
          code: NETWORK_ERROR_CODE,
        });
        throw classed(err, "dependency", false);
      }
      const moved = redirected(res);
      if (res.ok && !moved) {
        if (!roots.length) return res;
        return protectEventStream(res, roots, this.timeoutMs, opts.signal);
      }
      let text = "";
      // With a store bound the body is read through a reader this call holds, so the read is
      // cancelled once its wait is given up: a body that `arrayBuffer()` reads is locked.
      let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
      try {
        // A redirect's error is raised from the status alone: with no store bound its body is not read.
        if (moved && !roots.length) dropBody(res);
        else if (roots.length) {
          reader = res.body?.getReader();
          const bytes = reader ? bytesThrough(reader) : res.arrayBuffer();
          // Bound as the store's own work is: an answer that never ends is withheld, not waited for.
          text = decodeAnswer(await boundProtection(bytes, roots, this.timeoutMs, opts.signal));
        } else text = await res.text();
      } catch (e) {
        if (roots.length) {
          reader?.cancel().catch(() => undefined);
          return boundProtection(refuseResponse(roots), roots, this.timeoutMs, opts.signal);
        }
        if (opts.signal?.aborted) throw aborted(e);
      }
      const echoed = res.headers.get("X-Request-Id") ?? requestId;
      const retryAfterS = res.status === 429 ? retryAfterFrom(res.headers, this.now()) : undefined;
      const observed = roots.length
        ? await boundProtection(observeJsonResponse(text, res.status, roots), roots, this.timeoutMs, opts.signal)
        : parseBody(text);
      if (moved) throw redirectError(path, res, requestId);
      const err = errorFromResponse(path, res.status, observed, echoed, retryAfterS);
      if (res.status !== 401 || !bearer || refusal) throw err;
      // The token may have been revoked or rotated: once more with a fresh one.
      refused = bearer;
      refusal = err;
    }
  }

  private async send<T>(
    method: "GET" | "POST",
    op: string,
    body: unknown,
    opts: CallOptions,
    query = "",
  ): Promise<CallResult<T>> {
    const headers: Record<string, string> = { ...this.#headers };
    if (this.#apiKey) headers.Authorization = `Bearer ${this.#apiKey}`;
    const given = opts.requestId;
    const requestId = given && REQUEST_ID.test(given) ? given : randomId();
    if (given && requestId !== given) {
      this.log.warn(
        `${op} requestId ${JSON.stringify(given)} is not 1-64 letters, digits, '.', '_' or '-'; a generated id is sent`,
      );
    }
    headers["X-Request-Id"] = requestId;
    const run = runLabel(opts.runId);
    if (run) headers["X-Loom-Run-Id"] = run;
    const isGet = method === "GET";
    if (isGet) delete headers["Content-Type"];
    const spec = isGet ? undefined : OP_BY_NAME[op as OpName];
    // The server keeps no replay of a read-only op: its retry just runs again.
    const idem = isGet
      ? undefined
      : (opts.idempotencyKey ?? (spec?.idempotent && !spec.readOnly ? randomId() : undefined));
    if (idem) headers["Idempotency-Key"] = idem;
    // Bytes go as they are; any other body is the op's JSON.
    const raw = body instanceof Uint8Array;
    if (raw) headers["Content-Type"] = "application/octet-stream";
    const payload = isGet ? undefined : raw ? body : JSON.stringify(this.withConsumer(body));
    const url = `${this.baseUrl}/v1/${op}${query ? `?${query}` : ""}`;
    const policy = resolveRetryPolicy(this.retry, opts.retry, `call ${op}`);
    const ctx: AttemptContext = {
      op,
      method,
      url,
      payload,
      headers,
      opts,
      policy,
      roots: responseRoots(this.sessionProtection, opts.capture, opts.observe),
      automatic: opts.capture !== undefined,
      idempotent: isGet || spec?.idempotent === true,
      deduplicated: spec?.idempotent === true && !spec.readOnly,
      timeoutMs: opts.timeoutMs ?? (this.timeoutUnset ? spec?.clientTimeoutMs : undefined) ?? this.timeoutMs,
      startedAt: this.now(),
      sent: 0,
      bearer: "",
      reauthed: false,
      resending: false,
    };
    const deadline = this.now() + this.ratelimitMaxWaitMs;
    for (;;) {
      await this.paceBeforeRequest(ctx);
      try {
        return await this.postWithRetries<T>(ctx);
      } catch (e) {
        if (e instanceof RateLimited && this.ratelimitMaxWaitMs > 0) {
          const waitMs = Math.max(0, e.retryAfterS) * 1000;
          if (this.now() + waitMs <= deadline) {
            this.log.warn(`${op} 429 rate limited; waiting ${waitMs} ms (rid=${requestId})`);
            await this.pause(Math.min(waitMs, this.ratelimitMaxWaitMs), ctx);
            continue;
          }
        }
        this.log.error(`${op} failed after ${this.now() - ctx.startedAt} ms: ${describe(e)} (rid=${requestId})`);
        throw e;
      }
    }
  }

  /**
   * The body as it goes out: the Transport's `consumer` added
   * when one is set and the body names none — absent, `null`, `""` or the
   * wire's sentinel `"-"` (a generated `<Op>Input` may carry the field
   * empty). A body that names its own consumer wins; with no Transport
   * consumer the body is sent exactly as given.
   */
  private withConsumer(body: unknown): unknown {
    if (!this.consumer || !body || typeof body !== "object" || Array.isArray(body)) return body ?? {};
    const b = body as Record<string, unknown>;
    const own = b.consumer;
    const named = typeof own === "string" ? own.trim() !== "" && own.trim() !== "-" : own != null;
    return named ? b : { ...b, consumer: this.consumer };
  }

  private async paceBeforeRequest(ctx: AttemptContext): Promise<void> {
    const st = this.rate.get(ctx.op);
    if (!st || st.remaining > 0 || st.limit <= 0) return;
    const untilReset = st.resetAtMs - this.now();
    if (untilReset > 0) await this.pause(Math.min(untilReset, this.ratelimitMaxWaitMs || untilReset), ctx);
  }

  /** Sleep, cut short by the caller's signal, which then rejects the call. */
  private async pause(ms: number, ctx: AttemptContext): Promise<void> {
    await this.sleep(ms, ctx.opts.signal);
    throwIfAborted(ctx);
  }

  /** One request and its body, under the per-call timeout and the caller's signal. */
  private async exchange(ctx: AttemptContext, timeoutMs: number): Promise<Exchange> {
    const signal = ctx.opts.signal;
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    const onOuter = () => ctrl.abort();
    signal?.addEventListener("abort", onOuter, { once: true });
    try {
      if (ctx.automatic) {
        await boundProtection(requireAutomaticAllowed(ctx.roots, true), ctx.roots, timeoutMs, ctrl.signal);
      }
      throwIfAborted(ctx);
      requireAutomaticLocallyAllowed(ctx.roots, ctx.automatic);
      checkHeaders(ctx.op, ctx.headers);
      let res: Response;
      try {
        res = await this.fetchImpl(ctx.url, {
          method: ctx.method,
          headers: ctx.headers,
          // A byte array is a fetch body; TypeScript's lib types narrow it to ArrayBuffer-backed views.
          body: ctx.payload as BodyInit | undefined,
          redirect: "manual",
          signal: ctrl.signal,
        });
      } catch (e) {
        return { failed: "connect", error: e };
      }
      // A redirect's error is raised from the status alone: with no store bound its body is not
      // read, so one that is cut off or never ends is no failed read and is not asked again.
      if (!ctx.roots.length && redirected(res)) {
        dropBody(res);
        return { res, text: "" };
      }
      try {
        return { res, text: await readBody(res, ctrl.signal, ctx.roots.length > 0) };
      } catch (e) {
        if (ctx.roots.length) {
          return await boundProtection(refuseResponse(ctx.roots), ctx.roots, timeoutMs, ctrl.signal);
        }
        return { failed: "body", error: e };
      }
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onOuter);
    }
  }

  /** The provider's token on this attempt's headers; after a 401, a fresh one. */
  private async authorize(ctx: AttemptContext, timeoutMs: number): Promise<void> {
    const provider = this.#provider;
    if (!provider) return;
    // The caller may give up on its wait, or time out; a renewal other calls share goes on.
    const token = await this.providerBearer(
      provider,
      ctx.url,
      ctx.op,
      (handed) => {
        throwIfAborted(ctx);
        return untilTimeoutOrAbort(handed(), timeoutMs, ctx);
      },
      ctx.refused,
      ctx.refusal,
    );
    ctx.bearer = token.bearer;
    ctx.refused = undefined;
    // A provider with nothing to send (no stored login, no token file) sends no header.
    if (token.sent) ctx.headers.Authorization = `Bearer ${token.sent}`;
    else delete ctx.headers.Authorization;
  }

  /**
   * The provider's token for a request to `url`, never sent to another origin: `bearer`
   * as the provider handed it, which a 401 is compared with and handed back, and `sent`,
   * its ends trimmed, the one form that goes on a header. `wait` bounds the provider's
   * answer. After a 401 (`refused`, and its error `refusal`), a fresh token, or the 401
   * stands when there is none to send. A provider that hands no value has nothing to
   * send; a value that is not a string, or a token that is not printable ASCII once its
   * ends are trimmed, is refused.
   */
  private async providerBearer(
    provider: TokenProvider,
    url: string,
    op: string,
    wait: (token: () => string | Promise<string>) => Promise<string>,
    refused: string | undefined,
    refusal: LoomError | undefined,
  ): Promise<{ bearer: string; sent: string }> {
    if (provider.origin && new URL(url).origin !== provider.origin)
      throw new AuthError(`refusing to send ${provider.label ?? "the provider"}'s token to ${new URL(url).host}`, {
        op,
      });
    // The declared type is a string; a provider written in JavaScript can hand anything.
    const handed: unknown = await wait(() => provider.token(refused));
    const bearer = handed ?? "";
    const from = `the token from ${provider.label ?? "the token provider"}`;
    if (typeof bearer !== "string")
      throw new AuthError(`${from} must be a string of printable ASCII: the provider handed a value of another type`, {
        op,
      });
    // No fresh token to send (a token file, a key that cannot renew): the 401 stands.
    if (refused !== undefined && bearer === refused && refusal) throw refusal;
    // Refused before a request is built on it; the refusal holds no part of the token.
    const sent = bearer.trim();
    if (sent && !HEADER_TEXT.test(sent))
      throw new AuthError(
        `${from} must be printable ASCII: it holds a line break or another character outside printable ASCII`,
        { op },
      );
    return { bearer, sent };
  }

  private recordRate(op: string, r: Response): void {
    const limit = Number(r.headers.get("X-RateLimit-Limit") ?? "");
    const remaining = Number(r.headers.get("X-RateLimit-Remaining") ?? "");
    const reset = Number(r.headers.get("X-RateLimit-Reset") ?? "");
    if (
      Number.isFinite(limit) &&
      Number.isFinite(remaining) &&
      Number.isFinite(reset) &&
      r.headers.has("X-RateLimit-Limit")
    ) {
      this.rate.set(op, { limit, remaining, resetAtMs: this.now() + reset * 1000 });
    }
  }

  private async postWithRetries<T>(ctx: AttemptContext): Promise<CallResult<T>> {
    const { op, method, url, payload, headers, opts, policy, timeoutMs } = ctx;
    const requestId = headers["X-Request-Id"] ?? "";
    let sleptMs = 0;
    const budgetLeft = () => policy.totalBackoffBudgetMs - sleptMs;
    /** Sleep before the next attempt, or return false when the policy says stop. */
    const retryAfter = async (attempt: number, why: string, hintS?: number): Promise<boolean> => {
      if (attempt >= policy.maxAttempts) return false;
      let delay = backoffDelayMs(policy, attempt);
      if (policy.respectRetryAfter && hintS !== undefined && hintS <= policy.maxRetryAfterS)
        delay = Math.round(hintS * 1000);
      if (delay > budgetLeft()) return false;
      this.log.warn(
        `${op} attempt ${attempt}/${policy.maxAttempts} ${why}; retrying in ${delay} ms (rid=${requestId})`,
      );
      await this.pause(delay, ctx);
      sleptMs += delay;
      return true;
    };
    for (let attempt = 1; ; attempt++) {
      // A resend with a fresh token is the same attempt, as the Python SDK counts it.
      if (!ctx.resending) ctx.sent++;
      ctx.resending = false;
      headers["X-Loom-Retry-Count"] = String(ctx.sent - 1);
      const asked = Date.now();
      if (this.#provider) {
        try {
          await this.authorize(ctx, timeoutMs);
        } catch (e) {
          // The token endpoint was away: the op was never sent, so it is retried
          // as a connection failure is, under the same send count.
          if (
            e instanceof BackendUnavailable &&
            policy.retryConnectionErrors &&
            (await retryAfter(attempt, `token unavailable: ${describe(e)}`))
          ) {
            ctx.resending = true;
            continue;
          }
          throw e;
        }
      }
      // What the token wait left of this attempt's timeout.
      const responseMs = Math.max(0, timeoutMs - (Date.now() - asked));
      // The copy of the headers is built only for a line that is written.
      if (writesDebug(this.log))
        this.log.debug(
          `${op} → ${method} ${url} attempt ${attempt} waits ${responseMs} of ${timeoutMs} ms bytes ${payload?.length ?? 0}`,
          redactHeaders(headers),
        );
      throwIfAborted(ctx);
      const t0 = this.now();
      const ex = await this.exchange(ctx, responseMs);
      if ("failed" in ex) {
        const e = ex.error;
        // A call that may have run (timed out, cut off, dropped after sending) is resent
        // only where the server dedups it, unless the policy says always.
        const mayRerun =
          policy.retryTimeouts === "always" || (policy.retryTimeouts === "idempotent" && ctx.deduplicated);
        if (isAbort(e)) {
          throwIfAborted(ctx, e);
          // Retryable on any idempotent op; resent only by the timeout rule.
          const err = classed(
            new TimeoutError(`${op}: no response within the call's ${timeoutMs} ms timeout`, {
              op,
              cause: e,
              requestId,
            }),
            "dependency",
            ctx.idempotent,
          );
          if (mayRerun && (await retryAfter(attempt, `ran past the call's ${timeoutMs} ms timeout`))) continue;
          throw err;
        }
        if (ex.failed === "body") {
          // The server answered, so it may have acted: resent as a timed-out call is.
          if (mayRerun && (await retryAfter(attempt, `response cut off: ${describe(e)}`))) continue;
          const cut = new BackendUnavailable(`${op}: response from ${this.baseUrl} cut off: ${describe(e)}`, {
            op,
            cause: e,
            requestId,
            code: NETWORK_ERROR_CODE,
          });
          throw classed(cut, "dependency", ctx.idempotent);
        }
        // No response: a socket dropped after the request went out may follow a write, so
        // it is resent as a timed-out call is.
        const unsent = connectFailed(e);
        const resend = unsent ? policy.retryConnectionErrors : mayRerun;
        if (resend && (await retryAfter(attempt, `${unsent ? "connection failed" : "no response"}: ${describe(e)}`)))
          continue;
        const where = unsent ? "cannot reach" : "no response from";
        const err = new BackendUnavailable(`${op}: ${where} ${this.baseUrl}: ${describe(e)}`, {
          op,
          cause: e,
          requestId,
          code: NETWORK_ERROR_CODE,
        });
        throw classed(err, "dependency", unsent || ctx.idempotent);
      }
      const { res, text } = ex;
      const observed = ctx.roots.length
        ? await boundProtection(
            observeJsonResponse(text, res.status, ctx.roots),
            ctx.roots,
            Math.max(0, timeoutMs - (Date.now() - asked)),
            opts.signal,
          )
        : undefined;
      // Raised before the answer is read as the op's rate limit, as a refusal, as the op's
      // answer or as a status to retry: its headers pace no later call, a fresh token is not
      // sent after it, and a policy that names the status does not ask again.
      if (redirected(res)) throw redirectError(op, res, requestId);
      this.recordRate(op, res);
      if (res.status === 401 && this.#provider && ctx.bearer && !ctx.reauthed) {
        // The token may have been revoked or rotated: once more with a fresh
        // one. The server refused before dispatch, and this is no policy retry.
        ctx.reauthed = true;
        ctx.resending = true;
        ctx.refused = ctx.bearer;
        ctx.refusal = errorFromResponse(op, res.status, parseBody(text), res.headers.get("X-Request-Id") ?? requestId);
        this.log.info(`${op} 401; retrying once with a fresh token (rid=${requestId})`);
        attempt--;
        continue;
      }
      const echoed = res.headers.get("X-Request-Id") ?? requestId;
      const elapsed = this.now() - t0;
      if (res.ok) {
        let data: T;
        try {
          data = (ctx.roots.length ? observed : text ? JSON.parse(text) : {}) as T;
        } catch (e) {
          throw new LoomError(`${op}: HTTP ${res.status} response is not JSON (${text.length} bytes)`, {
            op,
            status: res.status,
            code: INVALID_RESPONSE_CODE,
            requestId: echoed,
            detail: { message: text.slice(0, 200) },
            cause: e,
          });
        }
        this.log.info(`${op} ${res.status} ${elapsed} ms attempts=${ctx.sent} rid=${echoed}`);
        const hint = res.headers.get("X-Loom-Hint") ?? undefined;
        const hintCode = res.headers.get("X-Loom-Hint-Code") ?? undefined;
        if (hint && !this.hintsSeen.has(hint)) {
          // The store mentors the agent; a bot with no pack to
          // render still sees the advice in its own log, once per distinct text.
          this.hintsSeen.add(hint);
          this.log.info(`loom hint (${hintCode ?? ""}) on ${op}: ${hint}`);
        }
        return {
          data,
          status: res.status,
          requestId: echoed,
          schemaVersion: res.headers.get("X-Schema-Version") ?? "",
          serverTimingMs: appDurationMs(res.headers.get("Server-Timing")),
          rateLimit: this.rate.get(op),
          attempts: ctx.sent,
          hint,
          hintCode,
        };
      }
      const body = parseBody(text);
      const retryAfterS = res.status === 429 ? retryAfterFrom(res.headers, this.now()) : undefined;
      const err = errorFromResponse(op, res.status, body, echoed, retryAfterS);
      if (err instanceof RateLimited) throw err;
      const retried =
        policy.statuses.has(res.status) &&
        !NEVER_RETRIED.has(err.code) &&
        // Only the server's `configuration` class stops a resend; `retryable: false`
        // alone does not (an INTERNAL_ERROR on an idempotent op is worth one).
        err.detail.category !== "configuration" &&
        (ctx.idempotent || neverRan(res.status, err.code));
      if (retried) {
        const hintS = retryHint(res.headers, err.detail, this.now());
        if (await retryAfter(attempt, `${res.status}${err.code ? ` ${err.code}` : ""}`, hintS)) continue;
        if (attempt < policy.maxAttempts)
          this.log.warn(`${op}: backoff budget of ${policy.totalBackoffBudgetMs} ms spent; giving up`);
      }
      markMaybeApplied(err, ctx.idempotent);
      throw err;
    }
  }
}

/**
 * A retried status re-runs the op: only an idempotent op's Idempotency-Key is
 * deduplicated, so any other op is retried only on an answer that proves the
 * handler never ran — a 408 (the request never fully arrived) or a refusal
 * the server makes before dispatch.
 */
const NEVER_RAN_CODES: ReadonlySet<string> = new Set(["AUTH_UNAVAILABLE"]);

function neverRan(status: number, code: string): boolean {
  return status === 408 || NEVER_RAN_CODES.has(code);
}

/**
 * A 5xx whose body names no `retryable`, on an op that is not idempotent, may follow a
 * write the call made (as the server's own rule says), unless its code proves the handler
 * never ran: not retryable, whatever its status alone would say.
 */
function markMaybeApplied(err: LoomError, idempotent: boolean): void {
  const named = typeof err.detail.retryable === "boolean";
  if (idempotent || named || err.status < 500 || neverRan(err.status, err.code)) return;
  classed(err, err.category, false);
}

interface AttemptContext {
  roots: readonly SessionProtection[];
  automatic: boolean;
  op: string;
  method: "GET" | "POST";
  url: string;
  /** The JSON body, or a file's bytes; none on a GET. */
  payload: string | Uint8Array | undefined;
  headers: Record<string, string>;
  opts: CallOptions;
  policy: RetryPolicy;
  idempotent: boolean;
  /** The server dedups its Idempotency-Key (idempotent, not read-only): a timeout may be retried. */
  deduplicated: boolean;
  /** Per attempt: the call's own, the op's while the client set none (`clientTimeoutMs`), or the client's. */
  timeoutMs: number;
  startedAt: number;
  /** HTTP attempts sent so far, across every 429 pacing round. */
  sent: number;
  /** The provider's token on the last attempt. */
  bearer: string;
  /** A 401 has been answered with a fresh token; not again. */
  reauthed: boolean;
  /** The next send repeats this attempt with a fresh token. */
  resending: boolean;
  /** The token the server just refused, which the next attempt replaces. */
  refused?: string;
  /** The error for that 401, raised when the provider has no other token. */
  refusal?: LoomError;
}

/** The statuses that send a client to another address. */
const REDIRECT_STATUSES: ReadonlySet<number> = new Set([301, 302, 303, 307, 308]);

/**
 * Whether `res` is a redirect: an answer with one of the five statuses, one a browser hands
 * over as `opaqueredirect` (status 0), or one that came through a redirect (`redirected`),
 * which a `fetch` that honours `redirect: "manual"` never hands over.
 */
export function redirected(res: Response): boolean {
  return res.redirected || res.type === "opaqueredirect" || REDIRECT_STATUSES.has(res.status);
}

/**
 * The status a redirect's error names, 0 where there is none to name: an opaque redirect
 * has none, and the status of an answer that came through a redirect is another address's.
 */
export function redirectStatus(res: Response): number {
  return res.redirected || !REDIRECT_STATUSES.has(res.status) ? 0 : res.status;
}

/** What the error for a redirect says first, of an op and of a sign-in request alike. */
export function redirectSaid(status: number): string {
  return `the server answered a redirect${status ? ` (HTTP ${status})` : ""}, which the client does not follow`;
}

/** Give up the body of an answer whose error reads nothing of it, so the connection is not held for it. */
export function dropBody(res: Response): void {
  try {
    // Not awaited, and a cancel that fails is left: the body is not read either way.
    res.body?.cancel().catch(() => undefined);
  } catch {
    // A body that is no stream has nothing to give up.
  }
}

/**
 * The error for a redirect, in place of the op's answer: its status, where there is one to
 * name, and one fixed sentence. It holds nothing of the `Location` header or of the body,
 * and is the caller's to fix, so it is not asked again. Its request id is the answer's
 * `X-Request-Id`, else the one sent; for an answer that came through a redirect, whose
 * headers are another address's, the one sent.
 */
function redirectError(op: string, res: Response, sent: string): LoomError {
  const status = redirectStatus(res);
  const said = `${redirectSaid(status)}: set baseUrl to the address it redirects to`;
  const requestId = res.redirected ? sent : (res.headers.get("X-Request-Id") ?? sent);
  return classed(errorFromResponse(op, status, { detail: said }, requestId), "input", false);
}

/** An error answer's JSON, else its text. */
function parseBody(text: string): unknown {
  try {
    return text ? JSON.parse(text) : {};
  } catch {
    return text;
  }
}

function resolveLogger(sink: Logger | undefined, level: LogLevel | undefined): Logger {
  const lvl = level ?? levelFromEnv(sink ?? consoleLogger);
  if (lvl === "off") return NOOP_LOGGER;
  return withLevel(sink ?? consoleLogger, lvl);
}

/** `LOOM_LOG_LEVEL`, or the default: an unreadable value is a warning, not a failed client. */
function levelFromEnv(sink: Logger): LogLevel {
  const fromEnv = envVar("LOOM_LOG_LEVEL")?.trim();
  if (!fromEnv) return DEFAULT_LOG_LEVEL;
  try {
    return parseLogLevel(fromEnv, "LOOM_LOG_LEVEL");
  } catch (e) {
    sink.warn(`${e instanceof Error ? e.message : String(e)}; using ${DEFAULT_LOG_LEVEL}`);
    return DEFAULT_LOG_LEVEL;
  }
}

type Exchange = { res: Response; text: string } | { failed: "connect" | "body"; error: unknown };

/** The body text, abandoned when `signal` fires even if an injected fetch did not wire it to the stream.
 * With `strict` it rejects for a body that is not UTF-8 and keeps a byte order mark. */
function readBody(res: Response, signal: AbortSignal, strict: boolean): Promise<string> {
  if (signal.aborted) return Promise.reject(abortError());
  return new Promise<string>((resolve, reject) => {
    const onAbort = () => {
      res.body?.cancel().catch(() => undefined);
      reject(abortError());
    };
    signal.addEventListener("abort", onAbort, { once: true });
    (strict ? res.arrayBuffer().then(decodeAnswer) : res.text()).then(
      (text) => {
        signal.removeEventListener("abort", onAbort);
        resolve(text);
      },
      (e: unknown) => {
        signal.removeEventListener("abort", onAbort);
        reject(e);
      },
    );
  });
}

/** The whole body as bytes, read through `reader`, which the caller cancels to give the body up. */
async function bytesThrough(reader: ReadableStreamDefaultReader<Uint8Array>): Promise<ArrayBuffer> {
  const chunks: Uint8Array[] = [];
  for (let next = await reader.read(); !next.done; next = await reader.read()) chunks.push(next.value);
  // A byte array is a blob part; TypeScript's lib types narrow it to ArrayBuffer-backed views.
  return new Blob(chunks as BlobPart[]).arrayBuffer();
}

function abortError(): Error {
  return Object.assign(new Error("aborted"), { name: "AbortError" });
}

/** `work`, or the error `aborted()` makes once `signal` aborts, whichever comes first. */
function untilAborted<T>(work: T | Promise<T>, signal: AbortSignal | undefined, aborted: () => LoomError): Promise<T> {
  if (!signal) return Promise.resolve(work);
  if (signal.aborted) return Promise.reject(aborted());
  let onAbort = () => {};
  const cut = new Promise<never>((_, reject) => {
    onAbort = () => reject(aborted());
    signal.addEventListener("abort", onAbort, { once: true });
  });
  return Promise.race([Promise.resolve(work), cut]).finally(() => signal.removeEventListener("abort", onAbort));
}

/**
 * `work`, or a TimeoutError once `ms` pass, or the caller's abort, whichever
 * comes first. Either way the timer and the abort listener go, so a cancelled
 * call holds nothing open; `work` itself goes on for whoever else waits on it.
 */
function untilTimeoutOrAbort<T>(work: T | Promise<T>, ms: number, ctx: AttemptContext): Promise<T> {
  const signal = ctx.opts.signal;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let onAbort: (() => void) | undefined;
  const cut = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      const requestId = ctx.headers["X-Request-Id"] ?? "";
      // The call was never sent: asking again is safe once the token provider answers.
      reject(
        classed(new TimeoutError(`${ctx.op}: no token within ${ms} ms`, { op: ctx.op, requestId }), "dependency", true),
      );
    }, ms);
    onAbort = () => {
      try {
        throwIfAborted(ctx);
      } catch (e) {
        reject(e);
      }
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
  return Promise.race([Promise.resolve(work), cut]).finally(() => {
    clearTimeout(timer);
    if (onAbort) signal?.removeEventListener("abort", onAbort);
  });
}

/** Throws once the caller's signal has fired. */
function throwIfAborted(ctx: AttemptContext, cause?: unknown): void {
  if (!ctx.opts.signal?.aborted) return;
  const requestId = ctx.headers["X-Request-Id"] ?? "";
  const err = new LoomError(`${ctx.op}: aborted by caller`, {
    op: ctx.op,
    cause: cause ?? ctx.opts.signal.reason,
    requestId,
  });
  // The caller's choice, maybe after the call was sent: it may have run.
  throw classed(err, "input", false);
}

function describe(e: unknown): string {
  if (e instanceof LoomError) return `${e.name}${e.code ? ` ${e.code}` : ""}${e.status ? ` (${e.status})` : ""}`;
  if (e instanceof Error) return e.message;
  return String(e);
}

function isAbort(e: unknown): boolean {
  return !!e && typeof e === "object" && (e as { name?: string }).name === "AbortError";
}

// The request ids the server keeps as sent; it replaces any other with its own.
const REQUEST_ID = /^[A-Za-z0-9._-]{1,64}$/;

export function randomId(): string {
  const c = (globalThis as { crypto?: { randomUUID?: () => string } }).crypto;
  if (c?.randomUUID) return c.randomUUID();
  return `${Date.now().toString(16)}-${Math.random().toString(16).slice(2)}`;
}

/** The `dur` of the `app` metric in a `Server-Timing` header, or undefined when absent. */
export function appDurationMs(serverTiming: string | null): number | undefined {
  for (const metric of (serverTiming ?? "").split(",")) {
    const [name, ...params] = metric.split(";").map((p) => p.trim());
    if (name !== "app") continue;
    for (const param of params) {
      const [key, value] = param.split("=");
      if (key?.trim() === "dur") {
        const n = Number(value);
        return Number.isFinite(n) ? n : undefined;
      }
    }
  }
  return undefined;
}
