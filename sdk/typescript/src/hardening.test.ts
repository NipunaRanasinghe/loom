/**
 * The credential is invisible to stringify, a blank key is no
 * key, every request identifies the SDK, Retry-After parses as seconds or an
 * HTTP-date, and postWithMeta / callWithResponse return the response metadata.
 */

import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type IncomingHttpHeaders } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { inspect } from "node:util";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ASSISTANT_ROUTE } from "./assistant.js";
import { LoomClient, readEnv } from "./client.js";
import { AuthError, LoomError, RateLimited } from "./errors.js";
import { DEFAULT_RETRY_AFTER_S, parseRetryAfter, retryAfterFrom } from "./retry-after.js";
import { runtimeIdent } from "./runtime.js";
import { SessionProtection, SessionProtectionUnavailable } from "./session-protection.js";
import { Transport } from "./transport.js";
import { SDK_IDENT, SDK_VERSION } from "./version.js";

type Scripted = { status: number; body?: unknown; headers?: Record<string, string> };

function fakeFetch(script: Scripted[]) {
  const calls: Array<{ url: string; headers: Record<string, string>; body: string }> = [];
  const fetch = async (url: string, init: RequestInit): Promise<Response> => {
    calls.push({ url, headers: { ...(init.headers as Record<string, string>) }, body: String(init.body) });
    const step = script.shift();
    if (!step) throw new Error("unscripted call");
    const text = step.body === undefined ? "" : JSON.stringify(step.body);
    return new Response(text, { status: step.status, headers: step.headers ?? {} });
  };
  return { fetch, calls };
}

/**
 * A fetch double that builds the runtime's `Request` before it answers: `Request` applies
 * the header rule `fetch` applies, with no socket. `calls` holds the headers of each call
 * as the double was handed them.
 */
function runtimeFetch() {
  const calls: Array<Record<string, string>> = [];
  const fetch = async (url: string, init: RequestInit): Promise<Response> => {
    calls.push({ ...(init.headers as Record<string, string>) });
    new Request(url, init);
    return new Response("{}");
  };
  return { fetch, calls };
}

/** A logger that keeps every line at every level, with the arguments after its message. */
function keptLines() {
  const lines: Array<{ level: string; message: string; args: unknown[] }> = [];
  const at =
    (level: string) =>
    (message: string, ...args: unknown[]): void => {
      lines.push({ level, message, args });
    };
  return { lines, logger: { debug: at("debug"), info: at("info"), warn: at("warn"), error: at("error") } };
}

const KEY = "sk-loom-very-secret-1234";

/** Made-up keys a header cannot carry: each holds both of `KEY_PARTS` around or before the character. */
const UNSENDABLE_KEYS: Array<[string, string]> = [
  ["a line feed inside", "sk-made\nup-key"],
  ["a carriage return inside", "sk-made\rup-key"],
  ["a NUL inside", "sk-made\0up-key"],
  ["a tab inside", "sk-made\tup-key"],
  ["U+0001 inside", "sk-made\u0001up-key"],
  ["DEL inside", "sk-made\u007fup-key"],
  ["U+00E9 inside", "sk-madeéup-key"],
  ["U+20AC inside", "sk-made€up-key"],
  ["a NUL at the end", "sk-madeup-key\0"],
];
const KEY_PARTS = ["sk-made", "up-key"];
const WORDS = "word-a\nword-b";
const WORD_PARTS = ["word-a", "word-b"];
const NO_PARTS: string[] = [];

/** Made-up headers of the `headers` option, and the parts of their values no printed client holds. */
const OPTION_HEADERS = {
  "X-Api-Key": "made-up-first made-up-second",
  Cookie: "sid=made-up-1; t=made-up-2",
  "Proxy-Authorization": "Basic bWFkZTp1cC1wYXNzd29yZA==",
  "X-Auth-Token": "made-up-token-0001",
};
const OPTION_HEADER_PARTS = [
  "made-up-first",
  "made-up-second",
  "made-up-1",
  "made-up-2",
  "bWFkZTp1cC1wYXNzd29yZA",
  "made-up-token",
];

/** Forms of the `headers` option that are not an object of header names and values. */
const UNREAD_HEADERS: Array<[string, unknown]> = [
  [
    "an array of pairs",
    [
      ["X-Api-Key", "made-up-key-0001"],
      ["X-Team", "made-up-team"],
    ],
  ],
  ["a Headers object", new Headers({ "X-Api-Key": "made-up-key-0001" })],
  ["a Map", new Map([["X-Api-Key", "made-up-key-0001"]])],
  ["a Set", new Set(["X-Api-Key: made-up-key-0001"])],
  ["a string", "X-Api-Key: made-up-key-0001"],
  ["a number", 5],
  ["a function", () => ({ "X-Api-Key": "made-up-key-0001" })],
  ["false", false],
];
const UNREAD_HEADERS_SAID =
  "headers must be an object of header names and values; " +
  "an array of pairs, a Headers object, a Map or another iterable is not read";
const UNREAD_HEADER_PARTS = ["made-up-key", "made-up-team", "X-Api-Key", "X-Team"];

/** Fails when `text` holds one of `parts`. */
function holdsNone(text: string, parts: string[]): void {
  for (const part of parts) expect(text).not.toContain(part);
}

afterEach(() => {
  vi.unstubAllEnvs();
});

describe("credential hygiene", () => {
  it("never shows the key or a header of the headers option through JSON.stringify, inspect or own properties", async () => {
    const f = fakeFetch([{ status: 200, body: {} }]);
    const t = new Transport({ baseUrl: "http://x", apiKey: KEY, headers: OPTION_HEADERS, fetch: f.fetch });
    const client = new LoomClient(t);
    for (const s of [
      JSON.stringify(t),
      JSON.stringify(client),
      inspect(t, { depth: 5 }),
      inspect(client, { depth: 5 }),
    ]) {
      expect(s).not.toContain(KEY);
      holdsNone(s, OPTION_HEADER_PARTS);
    }
    expect(Object.values(Object.getOwnPropertyDescriptors(t)).some((d) => String(d.value ?? "").includes(KEY))).toBe(
      false,
    );
    expect(t.hasCredential).toBe(true);
    expect(t.apiKeyHint).toBe("…1234");
    expect(JSON.stringify(t)).toContain("…1234");
    expect(Object.keys(JSON.parse(JSON.stringify(t)))).toEqual(["baseUrl", "apiKey", "consumer", "sdk", "retry"]);
    await t.post("memory.get", {});
    expect(f.calls[0].headers).toMatchObject(OPTION_HEADERS);
  });

  it.each([
    ["no key", ""],
    ["a bot's LOOM_CLIENT_ID", "bot-1"],
  ])("refuses a baseUrl the runtime cannot read, with %s, in an error that holds no part of it", (_, clientId) => {
    vi.stubEnv("LOOM_API_KEY", "");
    vi.stubEnv("LOOM_CLIENT_ID", clientId);
    let err: unknown;
    try {
      new LoomClient({ baseUrl: "https://ci:made/up@loom.example" });
    } catch (e) {
      err = e;
    }
    expect(err).toBeInstanceOf(LoomError);
    expect([(err as LoomError).category, (err as LoomError).retryable]).toEqual(["input", false]);
    const shown = inspect(err, { depth: 5, showHidden: true });
    for (const part of ["ci:made", "made/up", "up@loom", "loom.example"]) expect(shown).not.toContain(part);
  });

  it("still sends the bearer on the wire, and a blank key sends none", async () => {
    const f = fakeFetch([{ status: 200, body: {} }]);
    const t = new Transport({ baseUrl: "http://x", apiKey: KEY, fetch: f.fetch });
    await t.post("memory.get", {});
    expect(f.calls[0].headers.Authorization).toBe(`Bearer ${KEY}`);

    const f2 = fakeFetch([{ status: 200, body: {} }]);
    const t2 = new Transport({ baseUrl: "http://x", apiKey: "   ", fetch: f2.fetch });
    expect(t2.hasCredential).toBe(false);
    expect(t2.apiKeyHint).toBe("none");
    await t2.post("memory.get", {});
    expect("Authorization" in f2.calls[0].headers).toBe(false);
  });

  it("sends apiKey as the only credential, whatever the case of a caller's Authorization header", async () => {
    for (const name of ["Authorization", "authorization", "AUTHORIZATION"]) {
      const f = fakeFetch([
        { status: 200, body: {} },
        { status: 200, body: {} },
      ]);
      await new Transport({
        baseUrl: "http://x",
        apiKey: KEY,
        headers: { [name]: "Bearer stale" },
        fetch: f.fetch,
      }).post("memory.get", {});
      await new Transport({ baseUrl: "http://x", headers: { [name]: "Bearer stale" }, fetch: f.fetch }).post(
        "memory.get",
        {},
      );
      expect(new Headers(f.calls[0].headers).get("authorization"), name).toBe(`Bearer ${KEY}`);
      expect(new Headers(f.calls[1].headers).get("authorization"), name).toBeNull();
    }
  });

  it("readEnv treats a blank LOOM_API_KEY as unset", () => {
    const env = (globalThis as { process: { env: Record<string, string | undefined> } }).process.env;
    const saved = { k: env.LOOM_API_KEY, b: env.LOOM_BASE_URL };
    try {
      env.LOOM_API_KEY = " tok-from-dashboard ";
      env.LOOM_BASE_URL = " http://env ";
      expect(readEnv({ baseUrl: "" })).toEqual({ baseUrl: "http://env", apiKey: "tok-from-dashboard" });
      env.LOOM_API_KEY = "   ";
      expect(readEnv({ baseUrl: "http://x" }).apiKey).toBeUndefined();
      expect(readEnv({ baseUrl: "http://x", apiKey: " explicit " }).apiKey).toBe("explicit");
    } finally {
      env.LOOM_API_KEY = saved.k;
      env.LOOM_BASE_URL = saved.b;
    }
  });

  it.each(UNSENDABLE_KEYS)(
    "refuses an apiKey with %s when the client is built, in an error that names the option and holds no part of the key",
    (_, key) => {
      const builds: Array<() => unknown> = [
        () => new Transport({ baseUrl: "http://x", apiKey: key }),
        () => new LoomClient({ baseUrl: "http://x", apiKey: key }),
      ];
      // An environment value ends at a NUL, so LOOM_API_KEY cannot hold such a key whole.
      if (!key.includes("\0"))
        builds.push(() => {
          vi.stubEnv("LOOM_API_KEY", key);
          return new LoomClient({ baseUrl: "http://x" });
        });
      for (const build of builds) {
        let err: unknown;
        try {
          build();
        } catch (e) {
          err = e;
        }
        expect(err).toBeInstanceOf(LoomError);
        const refused = err as LoomError;
        expect([refused.name, refused.category, refused.retryable]).toEqual(["LoomError", "input", false]);
        expect(refused.message).toBe(
          "Transport: apiKey (or LOOM_API_KEY) must be printable ASCII: " +
            "it holds a line break or another character outside printable ASCII",
        );
        expect(refused.cause).toBeUndefined();
        holdsNone(inspect(refused, { depth: 5, showHidden: true }), KEY_PARTS);
        holdsNone(String(refused), KEY_PARTS);
      }
    },
  );

  it.each([
    [
      "post",
      (t: Transport) => t.post("memory.set", { memory_key: "k", value: "v" }),
      "memory.set",
      [/^memory\.set failed after \d+ ms: AuthError \(rid=/],
    ],
    ["stream", (t: Transport) => t.stream(ASSISTANT_ROUTE, {}), ASSISTANT_ROUTE, []],
  ])(
    "refuses a provider's token with a line break inside before %s builds a request, naming the provider and no part of the token",
    async (_, call, op, errorLines) => {
      const f = runtimeFetch();
      const kept = keptLines();
      const t = new Transport({
        baseUrl: "http://x",
        tokenProvider: { token: () => "sk-made\nup-key", label: "bot:made" },
        fetch: f.fetch,
        logger: kept.logger,
        logLevel: "debug",
        sleep: async () => {},
      });
      const err = await call(t).then(
        () => undefined,
        (e: unknown) => e,
      );
      expect(err).toBeInstanceOf(AuthError);
      const refused = err as AuthError;
      expect([refused.category, refused.retryable, refused.op]).toEqual(["auth", false, op]);
      expect(refused.message).toBe(
        "the token from bot:made must be printable ASCII: it holds a line break or another character outside printable ASCII",
      );
      expect(refused.cause).toBeUndefined();
      holdsNone(inspect(refused, { depth: 5, showHidden: true }), KEY_PARTS);
      holdsNone(inspect(kept.lines, { depth: 5 }), KEY_PARTS);
      // Not resent: one error line for an op, no line for a stream, and no request.
      expect(kept.lines.map((l) => l.level)).toEqual(errorLines.map(() => "error"));
      for (const [i, line] of errorLines.entries()) expect(kept.lines[i].message).toMatch(line);
      expect(f.calls).toEqual([]);
    },
  );

  it("names a provider without a label as the token provider", async () => {
    const f = runtimeFetch();
    const t = new Transport({
      baseUrl: "http://x",
      tokenProvider: { token: () => "sk-made\nup-key" },
      fetch: f.fetch,
      logLevel: "off",
    });
    const err = (await t.post("memory.get", {}).catch((e: unknown) => e)) as AuthError;
    expect(err).toBeInstanceOf(AuthError);
    expect(err.message).toBe(
      "the token from the token provider must be printable ASCII: " +
        "it holds a line break or another character outside printable ASCII",
    );
    expect(f.calls).toEqual([]);
  });

  it.each([
    ["post", (t: Transport) => t.post("memory.get", {})],
    ["stream", (t: Transport) => t.stream(ASSISTANT_ROUTE, {})],
  ])(
    "%s sends a provider's token with its ends trimmed, and after a 401 hands the provider the token as it returned it",
    async (_, call) => {
      const f = fakeFetch([
        { status: 401, body: { detail: { code: "AUTH_INVALID", message: "refused" } } },
        { status: 200, body: {} },
      ]);
      const handed: Array<string | undefined> = [];
      const token = (refused?: string) => {
        handed.push(refused);
        return refused === undefined ? "sk-madeup-key\n" : " sk-fresh-key ";
      };
      const t = new Transport({ baseUrl: "http://x", tokenProvider: { token }, fetch: f.fetch, logLevel: "off" });
      await call(t);
      expect(f.calls.map((c) => c.headers.Authorization)).toEqual(["Bearer sk-madeup-key", "Bearer sk-fresh-key"]);
      expect(handed).toEqual([undefined, "sk-madeup-key\n"]);
    },
  );

  it.each([
    ["post", (t: Transport) => t.post("memory.get", {})],
    ["stream", (t: Transport) => t.stream(ASSISTANT_ROUTE, {})],
  ])("%s sends no Authorization header for a provider's token that is only whitespace", async (_, call) => {
    const f = fakeFetch([{ status: 200, body: {} }]);
    const t = new Transport({
      baseUrl: "http://x",
      tokenProvider: { token: () => " \t\r\n" },
      fetch: f.fetch,
      logLevel: "off",
    });
    await call(t);
    expect("Authorization" in f.calls[0].headers).toBe(false);
  });

  it.each([
    ["post", (t: Transport) => t.post("memory.get", {})],
    ["stream", (t: Transport) => t.stream(ASSISTANT_ROUTE, {})],
  ])("%s sends the request with no Authorization header for a provider that hands no token", async (_, call) => {
    for (const nothing of [undefined, null]) {
      const f = fakeFetch([{ status: 200, body: {} }]);
      const t = new Transport({
        baseUrl: "http://x",
        // A JavaScript provider, or one cast to the declared type, can hand no value.
        tokenProvider: { token: () => nothing as unknown as string },
        fetch: f.fetch,
        logLevel: "off",
      });
      await call(t);
      expect(f.calls).toHaveLength(1);
      expect("Authorization" in f.calls[0].headers).toBe(false);
    }
  });

  it.each([
    [
      "post",
      (t: Transport) => t.post("memory.set", { memory_key: "k", value: "v" }),
      "memory.set",
      [/^memory\.set failed after \d+ ms: AuthError \(rid=/],
    ],
    ["stream", (t: Transport) => t.stream(ASSISTANT_ROUTE, {}), ASSISTANT_ROUTE, []],
  ])(
    "refuses a provider's token that is not a string before %s builds a request, naming the provider and not the value",
    async (_, call, op, errorLines) => {
      const f = runtimeFetch();
      const kept = keptLines();
      const t = new Transport({
        baseUrl: "http://x",
        tokenProvider: { token: () => 7654321 as unknown as string, label: "bot:made" },
        fetch: f.fetch,
        logger: kept.logger,
        logLevel: "debug",
        sleep: async () => {},
      });
      const err = await call(t).then(
        () => undefined,
        (e: unknown) => e,
      );
      expect(err).toBeInstanceOf(AuthError);
      const refused = err as AuthError;
      expect([refused.category, refused.retryable, refused.op]).toEqual(["auth", false, op]);
      expect(refused.message).toBe(
        "the token from bot:made must be a string of printable ASCII: the provider handed a value of another type",
      );
      expect(refused.cause).toBeUndefined();
      holdsNone(inspect(refused, { depth: 5, showHidden: true }), ["7654321"]);
      holdsNone(inspect(kept.lines, { depth: 5 }), ["7654321"]);
      expect(kept.lines.map((l) => l.level)).toEqual(errorLines.map(() => "error"));
      for (const [i, line] of errorLines.entries()) expect(kept.lines[i].message).toMatch(line);
      expect(f.calls).toEqual([]);
    },
  );

  it.each([
    ["post", (t: Transport) => t.post("memory.get", {}), "memory.get"],
    ["stream", (t: Transport) => t.stream(ASSISTANT_ROUTE, {}), ASSISTANT_ROUTE],
  ])(
    "%s refuses the token a provider hands after a 401 when it holds a line break, and makes no second request",
    async (_, call, op) => {
      const f = fakeFetch([{ status: 401, body: { detail: { code: "AUTH_INVALID", message: "refused" } } }]);
      const kept = keptLines();
      const token = (refused?: string) => (refused === undefined ? "first-token-0001" : "sk-made\nup-key");
      const t = new Transport({
        baseUrl: "http://x",
        tokenProvider: { token, label: "bot:made" },
        fetch: f.fetch,
        logger: kept.logger,
        logLevel: "debug",
        sleep: async () => {},
      });
      const err = await call(t).then(
        () => undefined,
        (e: unknown) => e,
      );
      expect(err).toBeInstanceOf(AuthError);
      const refused = err as AuthError;
      expect([refused.category, refused.retryable, refused.op]).toEqual(["auth", false, op]);
      expect(refused.message).toBe(
        "the token from bot:made must be printable ASCII: it holds a line break or another character outside printable ASCII",
      );
      expect(refused.cause).toBeUndefined();
      holdsNone(inspect(refused, { depth: 5, showHidden: true }), KEY_PARTS);
      holdsNone(inspect(kept.lines, { depth: 5 }), KEY_PARTS);
      expect(f.calls.map((c) => c.headers.Authorization)).toEqual(["Bearer first-token-0001"]);
    },
  );

  it.each([
    [
      "a value of the headers option",
      { headers: { "X-Api-Key": WORDS } },
      (t: Transport) => t.post("memory.set", {}),
      "memory.set",
      "a header of the headers option holds a character it cannot carry",
      WORD_PARTS,
    ],
    [
      "a header name of the headers option",
      { headers: { "word-a x": "word-b" } },
      (t: Transport) => t.post("memory.set", {}),
      "memory.set",
      "a header of the headers option holds a character it cannot carry",
      ["word-b"],
    ],
    [
      "onBehalfOf",
      { onBehalfOf: WORDS },
      (t: Transport) => t.post("memory.set", {}),
      "memory.set",
      "the onBehalfOf option holds a character a header cannot carry",
      NO_PARTS,
    ],
    [
      "a call's idempotencyKey",
      {},
      (t: Transport) => t.post("memory.set", {}, { idempotencyKey: WORDS }),
      "memory.set",
      "the idempotencyKey option holds a character a header cannot carry",
      NO_PARTS,
    ],
    [
      "the namespace header of a stream",
      {},
      (t: Transport) => t.stream(ASSISTANT_ROUTE, {}, { headers: { "X-Loom-Namespace": WORDS } }),
      ASSISTANT_ROUTE,
      "the namespace option holds a character a header cannot carry",
      NO_PARTS,
    ],
    [
      "another header of a stream",
      {},
      (t: Transport) => t.stream(ASSISTANT_ROUTE, {}, { headers: { "X-Team": WORDS } }),
      ASSISTANT_ROUTE,
      "a header of the headers option holds a character it cannot carry",
      NO_PARTS,
    ],
  ])(
    "does not send a request with %s that the runtime refuses: the error names the option to fix, and it and the message text of each log line hold no part of the header",
    async (_, opts, call, op, said, masked) => {
      const f = runtimeFetch();
      const kept = keptLines();
      const t = new Transport({
        baseUrl: "http://x",
        apiKey: "sk-clean",
        fetch: f.fetch,
        logger: kept.logger,
        logLevel: "debug",
        sleep: async () => {},
        ...opts,
      });
      const err = await call(t).then(
        () => undefined,
        (e: unknown) => e,
      );
      expect(err).toBeInstanceOf(LoomError);
      const refused = err as LoomError;
      expect([refused.name, refused.category, refused.retryable]).toEqual(["LoomError", "input", false]);
      expect(refused.message).toBe(`${op}: not sent: ${said} (TypeError)`);
      expect(refused.cause).toBeUndefined();
      holdsNone(inspect(refused, { depth: 5, showHidden: true }), WORD_PARTS);
      // A header's name, and a header outside the credential set, is the debug line's argument
      // as it is, so every row reads the message text of each line, and a row whose header is a
      // credential header reads each line whole for the parts of its value.
      holdsNone(kept.lines.map((l) => l.message).join("\n"), WORD_PARTS);
      holdsNone(inspect(kept.lines, { depth: 5 }), masked);
      expect(kept.lines.filter((l) => l.level === "warn")).toEqual([]);
      expect(f.calls).toEqual([]);
    },
  );

  it.each(UNREAD_HEADERS)(
    "does not build a transport or a client with %s as the headers option: the error holds no part of the option",
    (_, headers) => {
      const opts = { baseUrl: "http://x", headers: headers as Record<string, string> };
      for (const build of [() => new Transport(opts), () => new LoomClient(opts)]) {
        let err: unknown;
        try {
          build();
        } catch (e) {
          err = e;
        }
        expect(err).toBeInstanceOf(LoomError);
        const refused = err as LoomError;
        expect([refused.name, refused.category, refused.retryable]).toEqual(["LoomError", "input", false]);
        expect(refused.message).toBe(`Transport: ${UNREAD_HEADERS_SAID}`);
        expect(refused.cause).toBeUndefined();
        holdsNone(inspect(refused, { depth: 5, showHidden: true }), UNREAD_HEADER_PARTS);
      }
    },
  );

  it("stream refuses an array of pairs as its headers before it asks for a token or builds a request", async () => {
    const f = runtimeFetch();
    let asked = 0;
    const token = () => {
      asked += 1;
      return "made-up-token-0001";
    };
    const t = new Transport({ baseUrl: "http://x", tokenProvider: { token, label: "bot:made" }, fetch: f.fetch });
    const headers = [["X-Api-Key", "made-up-key-0001"]] as unknown as Record<string, string>;
    const err = await t.stream(ASSISTANT_ROUTE, {}, { headers }).then(
      () => undefined,
      (e: unknown) => e,
    );
    expect(err).toBeInstanceOf(LoomError);
    const refused = err as LoomError;
    expect([refused.name, refused.category, refused.retryable]).toEqual(["LoomError", "input", false]);
    expect(refused.message).toBe(`${ASSISTANT_ROUTE}: not sent: ${UNREAD_HEADERS_SAID}`);
    expect(refused.cause).toBeUndefined();
    holdsNone(inspect(refused, { depth: 5, showHidden: true }), UNREAD_HEADER_PARTS);
    expect(f.calls).toEqual([]);
    expect(asked).toBe(0);
  });

  it.each([
    ["a class instance", () => Object.assign(new (class Bag {})(), { "X-Api-Key": "made-up-key-0001" })],
    ["an object without a prototype", () => Object.assign(Object.create(null), { "X-Api-Key": "made-up-key-0001" })],
  ])("reads %s as the headers option by its own properties", async (_, make) => {
    const f = runtimeFetch();
    const t = new Transport({ baseUrl: "http://x", headers: make() as Record<string, string>, fetch: f.fetch });
    await t.post("memory.get", {});
    expect(f.calls.map((c) => c["X-Api-Key"])).toEqual(["made-up-key-0001"]);
  });

  it.each([
    ["null", null],
    ["undefined", undefined],
  ])("reads %s as the headers option as no headers", async (_, headers) => {
    // The headers of a post and of a stream, without the request id each call makes up.
    const sent = async (opts: { headers?: Record<string, string> }) => {
      const f = runtimeFetch();
      const t = new Transport({ baseUrl: "http://x", fetch: f.fetch, ...opts });
      await t.post("memory.get", {});
      await t.stream(ASSISTANT_ROUTE, {}, opts);
      return f.calls.map(({ "X-Request-Id": _id, ...rest }) => rest);
    };
    const without = await sent({});
    expect(without.map((c) => c.Accept)).toEqual(["application/json", "text/event-stream"]);
    expect(await sent({ headers: headers as unknown as Record<string, string> })).toEqual(without);
  });

  it.each([
    ["whitespace of any kind at its ends", " \tsk-madeup-key\r\n", "Bearer sk-madeup-key"],
    ["a newline at its end", "sk-madeup-key\n", "Bearer sk-madeup-key"],
    ["a space inside", "sk made up", "Bearer sk made up"],
  ])("sends an apiKey with %s, its ends trimmed", async (_, key, sent) => {
    const f = runtimeFetch();
    await new Transport({ baseUrl: "http://x", apiKey: key, fetch: f.fetch }).post("memory.get", {});
    expect(f.calls.map((c) => c.Authorization)).toEqual([sent]);
  });

  it("sends a caller's own header that holds a Latin-1 character", async () => {
    const f = runtimeFetch();
    const t = new Transport({ baseUrl: "http://x", apiKey: KEY, headers: { "X-Team": "café" }, fetch: f.fetch });
    await t.post("memory.get", {});
    expect(f.calls.map((c) => c["X-Team"])).toEqual(["café"]);
  });

  describe("a built-in provider", () => {
    let home = "";

    beforeEach(() => {
      home = mkdtempSync(join(tmpdir(), "loom-hardening-"));
      vi.stubEnv("HOME", home);
      vi.stubEnv("USERPROFILE", home);
      for (const name of [
        "LOOM_API_KEY",
        "LOOM_BASE_URL",
        "LOOM_PROFILE",
        "LOOM_CLIENT_ID",
        "LOOM_CLIENT_KEY",
        "LOOM_CLIENT_KEY_FILE",
        "LOOM_CLIENT_KEY_SECRET",
        "LOOM_WORKLOAD_TOKEN",
        "LOOM_WORKLOAD_TOKEN_FILE",
      ])
        vi.stubEnv(name, "");
      mkdirSync(join(home, ".loom"), { mode: 0o700 });
    });
    afterEach(() => {
      rmSync(home, { recursive: true, force: true });
    });

    it.each([
      [
        "a bot's token with a line break inside",
        "bot:made",
        () => {
          vi.stubEnv("LOOM_CLIENT_ID", "made");
          vi.stubEnv("LOOM_WORKLOAD_TOKEN", "workload-word");
        },
      ],
      [
        "a stored login's token with a line break inside",
        "login:default",
        () => {
          const entry = {
            server: "http://x",
            session: "s0",
            marked: true,
            access_token: "sk-made\nup-key",
            refresh_token: "r0",
            expires_at: Math.floor(Date.now() / 1000) + 3600,
          };
          writeFileSync(join(home, ".loom", "credentials"), JSON.stringify({ profiles: { default: entry } }), {
            mode: 0o600,
          });
        },
      ],
      [
        "a ~/.loom/token whose first line holds a tab",
        "~/.loom/token",
        () => writeFileSync(join(home, ".loom", "token"), "sk-made\tup-key\n", { mode: 0o600 }),
      ],
    ])("refuses %s before a request is built, naming %s and no part of the token", async (_, label, arrange) => {
      arrange();
      const ops: string[] = [];
      const fetch = async (url: string, init: RequestInit): Promise<Response> => {
        // The bot's sign-in answers its token; any other request is the op's.
        if (url === "http://x/oauth/token") return Response.json({ access_token: "sk-made\nup-key", expires_in: 3600 });
        ops.push(url);
        new Request(url, init);
        return new Response("{}");
      };
      const kept = keptLines();
      const t = new Transport({
        ...readEnv({ baseUrl: "http://x", fetch }),
        fetch,
        logger: kept.logger,
        logLevel: "debug",
        sleep: async () => {},
      });
      const err = await t.post("memory.get", {}).then(
        () => undefined,
        (e: unknown) => e,
      );
      expect(err).toBeInstanceOf(AuthError);
      const refused = err as AuthError;
      expect([refused.category, refused.retryable, refused.op]).toEqual(["auth", false, "memory.get"]);
      expect(refused.message).toBe(
        `the token from ${label} must be printable ASCII: it holds a line break or another character outside printable ASCII`,
      );
      expect(refused.cause).toBeUndefined();
      holdsNone(inspect(refused, { depth: 5, showHidden: true }), KEY_PARTS);
      holdsNone(inspect(kept.lines, { depth: 5 }), KEY_PARTS);
      expect(ops).toEqual([]);
    });
  });
});

describe("Retry-After", () => {
  it.each([
    ["2", 2],
    [" 0.5 ", 0.5],
    ["0", 0],
    ["-3", 0],
    ["", undefined],
    [null, undefined],
    ["soon", undefined],
  ])("parses %j as %j", (header, expected) => {
    expect(parseRetryAfter(header as string | null)).toBe(expected);
  });

  it("parses an HTTP-date relative to now and clamps the past to 0", () => {
    const now = Date.UTC(2026, 9, 21, 7, 28, 0);
    expect(parseRetryAfter("Wed, 21 Oct 2026 07:29:30 GMT", now)).toBe(90);
    expect(parseRetryAfter("Wed, 21 Oct 2026 07:00:00 GMT", now)).toBe(0);
  });

  it("reads a zoneless HTTP-date (asctime, -0000) as UTC whatever the local zone", () => {
    const saved = process.env.TZ;
    process.env.TZ = "America/Los_Angeles";
    try {
      const now = Date.UTC(2026, 9, 21, 7, 28, 0);
      expect(parseRetryAfter("Wed Oct 21 07:29:30 2026", now)).toBe(90);
      expect(parseRetryAfter("Wed, 21 Oct 2026 07:29:30 -0000", now)).toBe(90);
    } finally {
      if (saved === undefined) delete process.env.TZ;
      else process.env.TZ = saved;
    }
  });

  it("caps an oversized hint and defaults an unparseable one", () => {
    expect(retryAfterFrom(new Headers({ "Retry-After": "7" }))).toBe(7);
    expect(retryAfterFrom(new Headers({ "Retry-After": "3600" }))).toBe(DEFAULT_RETRY_AFTER_S);
    expect(retryAfterFrom(new Headers())).toBe(DEFAULT_RETRY_AFTER_S);
    expect(retryAfterFrom(new Headers({ "Retry-After": "garbage" }))).toBe(DEFAULT_RETRY_AFTER_S);
  });

  it("honours an HTTP-date on a 429 instead of silently sleeping one second", async () => {
    let clock = Date.UTC(2026, 9, 21, 7, 28, 0);
    const sleeps: number[] = [];
    const f = fakeFetch([
      {
        status: 429,
        headers: { "Retry-After": "Wed, 21 Oct 2026 07:28:03 GMT" },
        body: { detail: { code: "RATE_LIMITED", message: "slow" } },
      },
      { status: 200, body: { ok: 1 } },
    ]);
    const t = new Transport({
      baseUrl: "http://x",
      fetch: f.fetch,
      now: () => clock,
      sleep: async (ms) => {
        sleeps.push(ms);
        clock += ms;
      },
      ratelimitMaxWaitS: 10,
    });
    expect(await t.post("memory.set", {})).toEqual({ ok: 1 });
    expect(sleeps).toEqual([3000]);

    const f2 = fakeFetch([{ status: 429, headers: { "Retry-After": "Wed, 21 Oct 2026 07:29:00 GMT" }, body: {} }]);
    const t2 = new Transport({
      baseUrl: "http://x",
      fetch: f2.fetch,
      now: () => clock,
      sleep: async () => {},
      ratelimitMaxWaitS: 5,
    });
    const err = (await t2.post("memory.set", {}).catch((e) => e)) as RateLimited;
    expect(err).toBeInstanceOf(RateLimited);
    expect(err.retryAfterS).toBe(57);
  });
});

describe("identifying headers and the response envelope", () => {
  it("names the SDK, runtime and attempt on every request", async () => {
    const f = fakeFetch([
      { status: 503, body: {} },
      { status: 200, body: {} },
    ]);
    const t = new Transport({ baseUrl: "http://x", fetch: f.fetch, sleep: async () => {}, retry: { backoffMs: 1 } });
    await t.post("memory.get", {});
    expect(f.calls[0].headers["User-Agent"]).toBe(SDK_IDENT);
    expect(f.calls[0].headers["X-Loom-SDK"]).toBe(`loom-ts/${SDK_VERSION}`);
    expect(f.calls[0].headers["X-Loom-Runtime"]).toBe(runtimeIdent());
    expect(runtimeIdent()).toMatch(/^node\/\d+\.\d+\.\d+ /);
    expect(f.calls.map((c) => c.headers["X-Loom-Retry-Count"])).toEqual(["0", "1"]);
    expect(f.calls[0].headers["X-Request-Id"]).toBe(f.calls[1].headers["X-Request-Id"]);
  });

  it("counts attempts across a 429 pacing wait", async () => {
    const f = fakeFetch([
      { status: 503, body: {} },
      { status: 429, headers: { "Retry-After": "1" }, body: {} },
      { status: 503, body: {} },
      { status: 200, body: {} },
    ]);
    const t = new Transport({ baseUrl: "http://x", fetch: f.fetch, sleep: async () => {}, retry: { backoffMs: 1 } });
    const r = await t.postWithMeta("memory.get", {});
    expect(f.calls.map((c) => c.headers["X-Loom-Retry-Count"])).toEqual(["0", "1", "2", "3"]);
    expect(r.attempts).toBe(4);
  });

  it("sends a caller's request id only in the form the server keeps", async () => {
    const f = fakeFetch([
      { status: 200, body: {} },
      { status: 200, body: {} },
    ]);
    const warned: string[] = [];
    const noop = () => {};
    const logger = { debug: noop, info: noop, warn: (m: string) => warned.push(m), error: noop };
    const t = new Transport({ baseUrl: "http://x", fetch: f.fetch, logger, logLevel: "debug" });
    await t.postWithMeta("memory.get", {}, { requestId: "dbg-0001" });
    await t.postWithMeta("memory.get", {}, { requestId: "my id" });
    expect(warned).toHaveLength(1);
    expect(warned[0]).toContain('"my id"');
    expect(f.calls[0].headers["X-Request-Id"]).toBe("dbg-0001");
    expect(f.calls[1].headers["X-Request-Id"]).not.toBe("my id");
    expect(f.calls[1].headers["X-Request-Id"]).toMatch(/^[A-Za-z0-9._-]{1,64}$/);
  });

  it("postWithMeta and callWithResponse return request id, schema version, timing and rate limit", async () => {
    const f = fakeFetch([
      {
        status: 200,
        body: { hits: [] },
        headers: {
          "X-Request-Id": "srv-1",
          "X-Schema-Version": "2026-09-16",
          "Server-Timing": 'app;dur=12.5, ch;dur=3.1;desc="2 statements, 4 kB"',
          "X-RateLimit-Limit": "100",
          "X-RateLimit-Remaining": "99",
          "X-RateLimit-Reset": "5",
        },
      },
      { status: 200, body: { found: false } },
    ]);
    const t = new Transport({ baseUrl: "http://x", fetch: f.fetch, now: () => 1000 });
    const r = await t.postWithMeta<{ hits: unknown[] }>("memory.search", { org: "o" }, { requestId: "srv-1" });
    expect(r).toEqual({
      data: { hits: [] },
      status: 200,
      requestId: "srv-1",
      schemaVersion: "2026-09-16",
      serverTimingMs: 12.5,
      rateLimit: { limit: 100, remaining: 99, resetAtMs: 6000 },
      attempts: 1,
    });
    const client = new LoomClient(t);
    const r2 = await client.callWithResponse("memory.get", { org: "o", namespace: "n", agent: "a", memory_key: "k" });
    expect(r2.data.found).toBe(false);
    expect(r2.serverTimingMs).toBeUndefined();
    expect(r2.rateLimit).toBeUndefined();
    expect(r2.requestId).toMatch(/.+/);
  });
});

describe("a redirect", () => {
  const STATUSES = [301, 302, 303, 307, 308];
  const ELSEWHERE = "https://other.example/x";
  const PAGE = `moved to ${ELSEWHERE}`;
  /** No part of the redirect's `Location` or of its body, nor the request id an answer from elsewhere names. */
  const ANSWER_PARTS = ["moved", "other.example", "word-a", "word-e"];
  const said = (status: number) =>
    `the server answered a redirect${status ? ` (HTTP ${status})` : ""}, ` +
    "which the client does not follow: set baseUrl to the address it redirects to";

  /** A fetch double that answers every call with `answer()` and keeps what it was handed. */
  function answering(answer: () => Response) {
    const calls: Array<{ url: string; init: RequestInit }> = [];
    const fetch = async (url: string, init: RequestInit): Promise<Response> => {
      calls.push({ url, init });
      return answer();
    };
    return { fetch, calls };
  }

  const redirect = (status: number, body = PAGE) => new Response(body, { status, headers: { Location: ELSEWHERE } });

  /** What a browser hands a caller for a redirect it was told not to follow. */
  const opaque = () =>
    ({
      type: "opaqueredirect",
      status: 0,
      ok: false,
      headers: new Headers(),
      body: null,
      text: async () => "",
      arrayBuffer: async () => new ArrayBuffer(0),
    }) as unknown as Response;

  /** The three sends of a transport, each on a route of its kind. */
  const SENDS: Array<[string, string, (t: Transport) => Promise<unknown>]> = [
    ["a post", "memory.set", (t) => t.post("memory.set", { value: "word-b" })],
    ["a get", "me/service_accounts", (t) => t.get("me/service_accounts")],
    ["a stream", ASSISTANT_ROUTE, (t) => t.stream(ASSISTANT_ROUTE, { question: "word-b" })],
  ];

  /** The redirect error of `send`, which holds no part of the answer and was asked once, unfollowed. */
  async function refused(
    f: ReturnType<typeof answering>,
    op: string,
    send: (t: Transport) => Promise<unknown>,
    options: Partial<ConstructorParameters<typeof Transport>[0]> = {},
  ): Promise<LoomError> {
    const t = new Transport({
      baseUrl: "http://x",
      fetch: f.fetch,
      sleep: async () => {},
      logLevel: "off",
      ...options,
    });
    const err = (await send(t).catch((e: unknown) => e)) as LoomError;
    expect(err).toBeInstanceOf(LoomError);
    expect([err.category, err.retryable, err.op, err.code]).toEqual(["input", false, op, ""]);
    expect(err.cause).toBeUndefined();
    holdsNone(`${err.message} ${JSON.stringify(err.detail)} ${inspect(err, { depth: 5 })}`, ANSWER_PARTS);
    expect(f.calls.map((c) => c.init.redirect)).toEqual(["manual"]);
    return err;
  }

  describe.each(SENDS)("%s answered a redirect is an error and is sent once", (_, op, send) => {
    it.each(STATUSES)("HTTP %d", async (status) => {
      const err = await refused(
        answering(() => redirect(status)),
        op,
        send,
      );
      expect([err.status, err.message]).toEqual([status, said(status)]);
    });

    it("an opaque redirect is the same error", async () => {
      const err = await refused(answering(opaque), op, send);
      expect([err.status, err.message]).toEqual([0, said(0)]);
    });
  });

  it("a redirect's JSON body names neither its message, its code nor whether it is retryable", async () => {
    const body = JSON.stringify({
      detail: { message: "word-a", code: "OVERLOADED", category: "capacity", retryable: true },
    });
    const err = await refused(
      answering(() => redirect(307, body)),
      "memory.set",
      SENDS[0][2],
    );
    expect([err.status, err.message]).toEqual([307, said(307)]);
    expect(err.detail).toEqual({ message: said(307) });
  });

  it("a redirect is not retried under a policy that names its status", async () => {
    const f = answering(() => redirect(307));
    // memory.set is idempotent: a retried status is asked again up to maxAttempts.
    const err = await refused(f, "memory.set", SENDS[0][2], {
      retry: { statuses: [307, 503], maxAttempts: 3, backoffMs: 1 },
    });
    expect(err.message).toBe(said(307));
    expect(f.calls).toHaveLength(1);
  });

  /** A redirect whose body is `source`: a stream the caller's read waits on. */
  const streamed = (source: UnderlyingSource<Uint8Array>) =>
    new Response(new ReadableStream<Uint8Array>(source), { status: 307, headers: { Location: ELSEWHERE } });

  describe.each(SENDS)("%s answered a redirect whose body is not read whole", (_, op, send) => {
    it.each([
      ["cut off", (): UnderlyingSource<Uint8Array> => ({ pull: (c) => c.error(new Error("moved, then cut off")) })],
      ["never ends", (): UnderlyingSource<Uint8Array> => ({})],
    ])("is the same error and is sent once when the body %s", async (_, source) => {
      // Of the three, memory.set is deduplicated: a cut-off answer or a timeout of it is asked again.
      const f = answering(() => streamed(source()));
      const err = await refused(f, op, send, { timeoutMs: 20, retry: { maxAttempts: 3, backoffMs: 1 } });
      expect([err.status, err.message]).toEqual([307, said(307)]);
    });
  });

  /** A 200 that came through a redirect: what a `fetch` that does not honour `redirect: "manual"` hands over. */
  const followed = (body: BodyInit, headers: Record<string, string> = {}) =>
    Object.defineProperty(
      new Response(body, { status: 200, headers: { "X-Request-Id": "word-e", ...headers } }),
      "redirected",
      {
        value: true,
      },
    );

  describe.each(SENDS)("%s answered through a redirect its fetch followed", (_, op, send) => {
    it("is the redirect error with no status, and holds nothing of the answer", async () => {
      const f = answering(() => followed(JSON.stringify({ stored: true, value: "word-a" })));
      const err = await refused(f, op, send);
      expect([err.status, err.message]).toEqual([0, said(0)]);
      // The request id is the one the client sent, not the one the answer names.
      expect(err.requestId).toBe((f.calls[0].init.headers as Record<string, string>)["X-Request-Id"]);
    });

    it("is the same error for an event stream, which is not read", async () => {
      const f = answering(() => followed("data: word-a\n\n", { "Content-Type": "text/event-stream" }));
      const err = await refused(f, op, send);
      expect([err.status, err.message]).toEqual([0, said(0)]);
    });
  });

  it("an answer that came through a redirect is not sent again with a fresh token", async () => {
    const f = answering(() =>
      Object.defineProperty(new Response("{}", { status: 401 }), "redirected", { value: true }),
    );
    const handed: string[] = [];
    const tokenProvider = {
      token: (refusedToken = "") => {
        handed.push(refusedToken);
        return `token-${handed.length}`;
      },
    };
    const err = await refused(f, "memory.set", SENDS[0][2], { tokenProvider });
    expect([err.status, err.message]).toEqual([0, said(0)]);
    expect(handed).toEqual([""]);
  });

  // The two sends that keep an op's rate limit: a stream keeps none.
  it.each(SENDS.slice(0, 2))("%s answered through a redirect leaves its next call unpaced", async (_, _op, send) => {
    // The answer names a spent limit that resets in an hour: kept as the op's, it would hold the next call.
    const spent = { "X-RateLimit-Limit": "1", "X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "3600" };
    const f = answering(() => followed("{}", spent));
    const slept: number[] = [];
    const sleep = async (ms: number) => void slept.push(ms);
    const t = new Transport({ baseUrl: "http://x", fetch: f.fetch, sleep, logLevel: "off" });
    for (const _ of [1, 2]) await expect(send(t)).rejects.toMatchObject({ status: 0, message: said(0) });
    expect(slept).toEqual([]);
    expect(f.calls).toHaveLength(2);
  });

  type Asked = { method: string; path: string; headers: IncomingHttpHeaders; body: string };

  /** A listener on loopback that keeps each request it is sent and answers it with `answer()`. */
  async function listener(answer: () => { status: number; headers?: Record<string, string>; body?: string }) {
    const asked: Asked[] = [];
    const server = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (chunk: Buffer) => chunks.push(chunk));
      req.on("end", () => {
        asked.push({
          method: req.method ?? "",
          path: req.url ?? "",
          headers: req.headers,
          body: Buffer.concat(chunks).toString(),
        });
        const { status, headers, body } = answer();
        res.writeHead(status, headers ?? {});
        res.end(body ?? "");
      });
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const close = () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      });
    return { asked, url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, close };
  }

  it("nothing reaches the address a redirect names", async () => {
    const named = await listener(() => ({ status: 200, body: JSON.stringify({ stored: true }) }));
    let location = `${named.url}/v1/memory.set`;
    const first = await listener(() => ({ status: 307, headers: { Location: location }, body: PAGE }));
    try {
      // The runtime's own fetch: no double stands between the transport and the redirect.
      const t = new Transport({
        baseUrl: first.url,
        apiKey: "key-1",
        onBehalfOf: "word-c",
        headers: { "X-Team": "word-d" },
        sleep: async () => {},
        logLevel: "off",
      });
      const send = () => t.post("memory.set", { value: "word-b" }).catch((e: unknown) => e);
      expect(await send()).toMatchObject({ status: 307, message: said(307) });
      expect(first.asked.map((r) => `${r.method} ${r.path}`)).toEqual(["POST /v1/memory.set"]);
      // A `Location` no parser takes is the same answer, and is asked once.
      location = "http://[not-a-host:made-up/secret-path";
      expect(await send()).toMatchObject({ status: 307, message: said(307) });
      expect(first.asked).toHaveLength(2);
      expect(named.asked).toEqual([]);
    } finally {
      await first.close();
      await named.close();
    }
  });

  /** A session protection handle over a store that counts its marks. */
  function family() {
    const state = { value: "clean" as "clean" | "protected", marks: 0 };
    const root = new SessionProtection({
      read: async () => state.value,
      mark: async () => {
        state.marks++;
        state.value = "protected";
      },
    });
    return { state, root };
  }

  describe.each(SENDS)("%s answered a redirect under a session protection store", (_, op, send) => {
    // The store reads the marker of a private source in the redirect's body, as in any answer.
    const marked = JSON.stringify({ mirrored: true, detail: { message: "word-a" } });

    it.each([
      ["a redirect", 307, () => redirect(307, marked)],
      ["an answer that came through a redirect", 0, () => followed(marked)],
    ])("is observed first when %s holds a JSON object, then raised as the redirect", async (_, status, answer) => {
      const { state, root } = family();
      const err = await refused(answering(answer), op, send, { sessionProtection: root });
      expect([err.status, err.message]).toEqual([status, said(status)]);
      expect(state).toEqual({ value: "protected", marks: 1 });
    });

    it.each([
      ["an empty body", () => redirect(307, "")],
      ["a page", () => redirect(307)],
      ["an opaque redirect", opaque],
      ["a page that came through a redirect", () => followed(PAGE)],
    ])("is withheld and marks the store when it is %s", async (_, answer) => {
      const { state, root } = family();
      const f = answering(answer);
      const t = new Transport({ baseUrl: "http://x", fetch: f.fetch, sessionProtection: root, logLevel: "off" });
      await expect(send(t)).rejects.toBeInstanceOf(SessionProtectionUnavailable);
      expect(state).toEqual({ value: "protected", marks: 1 });
      expect(f.calls).toHaveLength(1);
    });
  });

  it("a stream answered through a redirect whose event stream never ends is withheld within the timeout", async () => {
    const { state, root } = family();
    let givenUp = false;
    const f = answering(() =>
      followed(
        new ReadableStream<Uint8Array>({
          start: (c) => c.enqueue(new TextEncoder().encode("data: word-a\n\n")),
          cancel: () => {
            givenUp = true;
          },
        }),
        { "Content-Type": "text/event-stream" },
      ),
    );
    const t = new Transport({
      baseUrl: "http://x",
      fetch: f.fetch,
      sessionProtection: root,
      timeoutMs: 20,
      logLevel: "off",
    });
    await expect(SENDS[2][2](t)).rejects.toBeInstanceOf(SessionProtectionUnavailable);
    expect(state.value).toBe("protected");
    // The body is given up, not read on after the call has ended.
    expect(givenUp).toBe(true);
    expect(f.calls).toHaveLength(1);
  });

  it("a 300 and a 304 are handled as before", async () => {
    const choices = answering(
      () => new Response(JSON.stringify({ detail: { message: "word-a", code: "X" } }), { status: 300 }),
    );
    const t = new Transport({ baseUrl: "http://x", fetch: choices.fetch, logLevel: "off" });
    const err = (await t.post("memory.get", {}).catch((e: unknown) => e)) as LoomError;
    expect([err.status, err.code, err.message]).toEqual([300, "X", "word-a"]);
    const unchanged = answering(() => new Response(null, { status: 304 }));
    const again = new Transport({ baseUrl: "http://x", fetch: unchanged.fetch, logLevel: "off" });
    const bare = (await again.post("memory.get", {}).catch((e: unknown) => e)) as LoomError;
    expect([bare.status, bare.code, bare.message]).toEqual([304, "", "memory.get: HTTP 304"]);
  });
});
