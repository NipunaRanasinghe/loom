import "./temp-home.mjs";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { hostEnv, withEnv } from "./host-env.mjs";

import { execFileSync } from "node:child_process";
import http from "node:http";
import { instructionBlock } from "../lib/agent-instructions.mjs";
import { TEST_QUERY, pointersStatus } from "../lib/pointers-status.mjs";
import { cachePathFor, writeCache } from "../lib/repo-scope.mjs";
import { syncGapLine } from "../lib/instructions.mjs";
import { askedStatePath, repoIdentity } from "../lib/loom-client.mjs";
import { writeJsonFile } from "../lib/tmp-state.mjs";

process.env.LOOM_HOOK_NO_MAIN = "1";
const { clientStatus } = await import("../bin/loom-client-status.mjs");

const scope = { org: "test-org", namespace: "work" };
const serverUrl = "https://loom.test";
const now = Date.UTC(2026, 8, 25);
const token = (exp = Math.floor(now / 1000) + 3600) =>
  `a.${Buffer.from(JSON.stringify({ sub: "tester", org: "test-org", exp })).toString("base64url")}.c`;

function responses(authStatus = 200, role = "writer") {
  const calls = [];
  const fetchImpl = async (url, options) => {
    calls.push({ url, options });
    const body = url.endsWith("/v1/health")
      ? { build_commit: "abc123" }
      : { rows: [{ namespace: "work", role, status: "active" }] };
    return { status: url.endsWith("/v1/health") ? 200 : authStatus, json: async () => body };
  };
  return { calls, fetchImpl };
}

test("plugin-only status checks server, bearer and write grant without a test write", async () => {
  const { calls, fetchImpl } = responses();
  const result = await clientStatus({ serverUrl, token: token(), scope, now, fetchImpl });
  assert.equal(result.ok, true);
  assert.deepEqual(
    result.checks.map((c) => [c.name, c.grade]),
    [
      ["server", "PASS"],
      ["token", "PASS"],
      ["auth", "PASS"],
      ["namespace", "PASS"],
      ["flush", "PASS"],
    ],
  );
  assert.equal(calls.length, 2);
  assert.equal(calls[1].url, `${serverUrl}/v1/namespace.list_mine`);
  assert.equal(calls[1].options.headers.authorization, `Bearer ${token()}`);
  assert.deepEqual(JSON.parse(calls[1].options.body), { org: "test-org" });
  assert.equal(JSON.stringify(result).includes(token()), false);
});

test("status distinguishes an expired token, rejected bearer and viewer grant", async () => {
  const expired = responses();
  const a = await clientStatus({
    serverUrl,
    token: token(Math.floor(now / 1000) - 1),
    scope,
    now,
    fetchImpl: expired.fetchImpl,
  });
  assert.equal(a.checks.find((c) => c.name === "token").grade, "FAIL");
  assert.equal(expired.calls.length, 1);

  const rejected = responses(401);
  const b = await clientStatus({ serverUrl, token: token(), scope, now, fetchImpl: rejected.fetchImpl });
  assert.equal(b.checks.find((c) => c.name === "auth").grade, "FAIL");

  const viewer = responses(200, "viewer");
  const c = await clientStatus({ serverUrl, token: token(), scope, now, fetchImpl: viewer.fetchImpl });
  assert.equal(c.checks.find((x) => x.name === "namespace").grade, "FAIL");

  const unknown = responses(404);
  const d = await clientStatus({ serverUrl, token: token(), scope, now, fetchImpl: unknown.fetchImpl });
  assert.equal(d.ok, false, "an unverified grant is not a healthy client");
  assert.equal(d.checks.find((x) => x.name === "auth").grade, "WARN");
});

test("status reports stranded capture jobs without reading their contents", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "loom-status-flush-"));
  try {
    // A flusher job and a hook payload the recording launcher handed off count.
    // A job of the code hook's events names only claims, which the idle sweep
    // posts; the `code hook: reporting` line counts what waits.
    for (const name of [
      "loom-flush-1790320000000-123.json",
      "loom-record-Stop-1790320000000-123.json",
      "loom-code-events-job-1790320000000-123.json",
    ]) {
      const job = path.join(dir, name);
      fs.writeFileSync(job, "sensitive content never read");
      fs.utimesSync(job, new Date(now - 900_000), new Date(now - 900_000));
    }
    const { fetchImpl } = responses();
    const result = await clientStatus({ serverUrl, token: token(), scope, now, fetchImpl, tempDirectory: dir });
    const flush = result.checks.find((c) => c.name === "flush");
    assert.equal(flush.grade, "WARN");
    assert.match(flush.detail, /^2 capture job\(s\) /);
    assert.equal(JSON.stringify(result).includes("sensitive content"), false);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("the code hook's lines follow pointers, each named `code hook: <line>`", async () => {
  const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "loom-status-code-")));
  try {
    const { fetchImpl } = responses();
    // The hook's own token lookup finds none here, so no principal line.
    const none = { LOOM_API_KEY: undefined, LOOM_API_KEY_FILE: undefined, CLAUDE_PLUGIN_OPTION_TOKEN: undefined };
    // `prompt_pack` off: a pointers line that sends no request.
    const pointers = { setting: "off", root: dir, serverUrl };
    const result = await withEnv(none, () =>
      clientStatus({ serverUrl, token: token(), scope, now, fetchImpl, pointers, codeHook: { cwd: dir } }),
    );
    assert.deepEqual(result.checks.map((c) => c.name).slice(-4), [
      "flush",
      "pointers",
      "code hook: checkout",
      "code hook: reporting",
    ]);
    assert.deepEqual(result.checks.at(-2), {
      name: "code hook: checkout",
      grade: "PASS",
      detail: "not inside a git checkout: the hook judges nothing here",
    });
    assert.equal(result.ok, true, "the code hook's lines never decide `ok`");
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("an agent with no token is told its workload-token exchange failed", async () => {
  const saved = { id: process.env.LOOM_CLIENT_ID, wl: process.env.LOOM_WORKLOAD_TOKEN };
  process.env.LOOM_CLIENT_ID = "ci";
  process.env.LOOM_WORKLOAD_TOKEN = "proof";
  try {
    const { fetchImpl } = responses();
    const result = await clientStatus({ serverUrl, token: "", scope, now, fetchImpl });
    const check = result.checks.find((c) => c.name === "token");
    assert.equal(check.grade, "FAIL");
    assert.match(check.detail, /workload-token exchange at https:\/\/loom\.test failed/);
  } finally {
    for (const [k, v] of [
      ["LOOM_CLIENT_ID", saved.id],
      ["LOOM_WORKLOAD_TOKEN", saved.wl],
    ]) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
  }
});

test("the source line sits between token and auth, names the lookup, and warns when the config names another server", async () => {
  const { loomConfigPath, loomTokenPath } = await import("../lib/loom-client.mjs");
  const run = (tokenKind, configUrl, tok = token()) =>
    clientStatus({ serverUrl, token: tok, scope, now, fetchImpl: responses().fetchImpl, tokenKind, configUrl });
  const pass = await run("env", "");
  assert.deepEqual(
    pass.checks.map((c) => c.name),
    ["server", "token", "source", "auth", "namespace", "flush"],
  );
  assert.deepEqual(pass.checks[2], { name: "source", grade: "PASS", detail: "token from LOOM_API_KEY" });
  const warn = await run("config", "https://elsewhere/");
  const line = warn.checks.find((c) => c.name === "source");
  assert.equal(line.grade, "WARN");
  assert.match(line.detail, /names https:\/\/elsewhere; this check uses https:\/\/loom\.test/);
  assert.ok(line.detail.includes(loomConfigPath()));
  assert.equal(warn.ok, true); // a WARN never fails the check
  assert.equal((await run("config", serverUrl)).checks[2].grade, "PASS");
  // the helper sends the config's token whatever lookup supplied this one
  assert.deepEqual((await run("env", "https://elsewhere")).checks[2], {
    name: "source",
    grade: "WARN",
    detail: `token from LOOM_API_KEY; ${loomConfigPath()} names https://elsewhere; this check uses ${serverUrl}`,
  });
  assert.equal((await run("file", "")).checks[2].detail, `token from ${loomTokenPath()}`);
  assert.equal((await run("agent", "")).checks[2].detail, "token from the workload-token exchange");
  const none = await run("", "", "");
  assert.equal(
    none.checks.some((c) => c.name === "source"),
    false,
  );
});

test("the source line names the saved base without its trailing slash, and a trailing slash is no other server", async () => {
  for (const [configUrl, serverUrl, warns] of [
    ["https://loom.test/proxy/", "https://loom.test/proxy", false],
    ["https://loom.test/proxy", "https://loom.test/proxy/", false],
    ["https://loom.test/", "https://loom.test", false],
    ["https://loom.test/proxy/", "https://loom.test/other", true],
  ]) {
    const result = await clientStatus({
      serverUrl,
      token: token(),
      scope,
      now,
      fetchImpl: responses().fetchImpl,
      tokenKind: "config",
      configUrl,
    });
    const line = result.checks.find((c) => c.name === "source");
    assert.equal(line.grade, warns ? "WARN" : "PASS", `${configUrl} ${serverUrl}`);
    if (warns) {
      assert.ok(line.detail.includes(`names ${configUrl.replace(/\/+$/, "")};`), line.detail);
      assert.ok(line.detail.includes(`uses ${serverUrl}`), line.detail);
    }
  }
});

test("the source line warns when the MCP header helper sends another token than the one checked, or none", async () => {
  const { loomConfigPath, loomTokenPath } = await import("../lib/loom-client.mjs");
  const run = (mcpToken, configUrl = "") =>
    clientStatus({
      serverUrl,
      token: token(),
      scope,
      now,
      fetchImpl: responses().fetchImpl,
      tokenKind: "env",
      mcpToken,
      configUrl,
    });
  const reads = `token from LOOM_API_KEY; the loom MCP tools read ${loomConfigPath()}, then ${loomTokenPath({})}, and `;
  // another token wins over the server it was saved for: saving the checked token fixes both
  const other = await run("saved.tok", "https://elsewhere");
  assert.deepEqual(other.checks[2], { name: "source", grade: "WARN", detail: `${reads}send another token` });
  assert.equal(other.checks.find((c) => c.name === "auth").grade, "PASS");
  assert.equal(JSON.stringify(other).includes("saved.tok"), false);
  assert.equal((await run("")).checks[2].detail, `${reads}find no token`);
  assert.equal((await run(token())).checks[2].detail, "token from LOOM_API_KEY");
});

/** The status script of `plugin` run as a process in a scratch home that
 *  holds `config`. `hookEnv`: what the SessionStart hook of the Claude Code
 *  copy saw and saved there. `checkout`: {root, entry}, the folder it runs
 *  in and the lookup the hooks cached for it. */
async function statusProcess(plugin, config, env, hookEnv = {}, checkout = {}) {
  const { spawn } = await import("node:child_process");
  const { saveInstall } = await import("../lib/plugin-options.mjs");
  const script = fileURLToPath(new URL(`../../${plugin}/bin/loom-client-status.mjs`, import.meta.url));
  const home = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "loom-status-proc-")));
  fs.mkdirSync(path.join(home, ".loom"));
  fs.writeFileSync(path.join(home, ".loom", "config.json"), JSON.stringify(config));
  // The hooks start in the environment the status script runs in.
  saveInstall({ LOOM_BASE_URL: "http://127.0.0.1:9", ...hookEnv }, { tmp: home });
  const asked = { serverUrl: "http://127.0.0.1:9", token: config.token };
  if (checkout.entry) writeCache(checkout.root, checkout.entry, home, asked);
  if (checkout.sync) writeJsonFile(askedStatePath("instructions-sync", checkout.root, home, asked), checkout.sync);
  try {
    return await new Promise((resolve) => {
      const child = spawn(process.execPath, [script], {
        cwd: checkout.root,
        env: hostEnv({ PATH: process.env.PATH, HOME: home, TMPDIR: home, LOOM_BASE_URL: "http://127.0.0.1:9", ...env }),
      });
      let stdout = "";
      child.stdout.on("data", (c) => (stdout += c));
      child.on("close", () => resolve(stdout));
    });
  } finally {
    fs.rmSync(home, { recursive: true, force: true });
  }
}

test("for Claude Code's plugin the script compares LOOM_API_KEY with the saved token the helper sends", async () => {
  // Two tokens the spawned process's own clock reads as live.
  const live = (extra) => token(Math.floor(Date.now() / 1000) + 3600 + extra);
  const config = { url: "https://elsewhere.test", token: live(0) };
  const source = (out) => JSON.parse(out).checks.find((c) => c.name === "source");
  const plugin = { CLAUDE_PLUGIN_ROOT: "/plugin" };
  const out = await statusProcess("claude-code-plugin", config, { LOOM_API_KEY: live(60) }, plugin);
  assert.equal(source(out).grade, "WARN");
  assert.ok(source(out).detail.endsWith("and send another token"), source(out).detail);
  assert.equal(out.includes(config.token) || out.includes(live(60)), false);
  // the same token saved: the server it was saved for is what differs
  const same = source(await statusProcess("claude-code-plugin", config, { LOOM_API_KEY: config.token }, plugin));
  assert.match(same.detail, /config\.json names https:\/\/elsewhere\.test; this check uses http:\/\/127\.0\.0\.1:9$/);
  // an agent's tools send its own token, and a hand-wired client's helper reads the variable
  const named = { name: "source", grade: "PASS", detail: "token from LOOM_API_KEY" };
  const agent = { LOOM_API_KEY: live(60), LOOM_CLIENT_ID: "ci", LOOM_WORKLOAD_TOKEN: "proof" };
  assert.deepEqual(source(await statusProcess("claude-code-plugin", config, agent, plugin)), named);
  assert.deepEqual(source(await statusProcess("claude-code-plugin", config, { LOOM_API_KEY: live(60) })), named);
});

const REFUSED_ENV =
  "Loom: the token from LOOM_API_KEY must be printable ASCII: " +
  "it holds a line break or another character outside printable ASCII";

test("a token that is not printable ASCII fails the token check with its source, names no source line and asks the server nothing with it", async () => {
  const { calls, fetchImpl } = responses();
  const result = await clientStatus({
    serverUrl,
    token: "",
    tokenKind: "env",
    tokenRefused: REFUSED_ENV,
    scope,
    now,
    fetchImpl,
  });
  assert.equal(result.ok, false);
  assert.deepEqual(
    result.checks.map((c) => [c.name, c.grade, c.detail]),
    [
      ["server", "PASS", `${serverUrl} answers; build abc123`],
      ["token", "FAIL", REFUSED_ENV],
      ["auth", "WARN", "skipped until server and token pass"],
      ["flush", "PASS", "no stale capture jobs"],
    ],
  );
  assert.deepEqual(
    calls.map((c) => c.url),
    [`${serverUrl}/v1/health`],
  );
});

test("as a process the script refuses a token of JWT shape that holds a tab, and prints no part of it", async () => {
  const odd = `${token(Math.floor(Date.now() / 1000) + 3600)}\tup-key`;
  const out = await statusProcess("claude-code-plugin", {}, { LOOM_API_KEY: odd });
  const checks = JSON.parse(out).checks;
  assert.deepEqual(
    checks.filter((c) => c.name === "token"),
    [{ name: "token", grade: "FAIL", detail: REFUSED_ENV }],
  );
  assert.deepEqual(
    checks.filter((c) => c.name === "source"),
    [],
  );
  assert.equal(out.includes("up-key") || out.includes(odd.split(".")[1]), false);
});

test("beside a refused token the source line says what the Loom tools send with the saved one", async () => {
  const { loomConfigPath, loomTokenPath } = await import("../lib/loom-client.mjs");
  const run = (mcpToken) =>
    clientStatus({
      serverUrl,
      token: "",
      tokenKind: "env",
      tokenRefused: REFUSED_ENV,
      mcpToken,
      scope,
      now,
      fetchImpl: responses().fetchImpl,
    });
  const reads = `token from LOOM_API_KEY; the loom MCP tools read ${loomConfigPath()}, then ${loomTokenPath({})}, and `;
  // A saved token the helper carries: the tools send it, whatever the hooks' token is.
  const other = await run("saved.tok");
  assert.deepEqual(
    other.checks.map((c) => [c.name, c.grade, c.detail]),
    [
      ["server", "PASS", `${serverUrl} answers; build abc123`],
      ["token", "FAIL", REFUSED_ENV],
      ["source", "WARN", `${reads}send another token`],
      ["auth", "WARN", "skipped until server and token pass"],
      ["flush", "PASS", "no stale capture jobs"],
    ],
  );
  assert.equal(JSON.stringify(other).includes("saved.tok"), false);
  // A saved token the helper refuses too: the tools send no bearer.
  const none = await run("sk-made\tup-key");
  assert.deepEqual(
    none.checks.find((c) => c.name === "source"),
    { name: "source", grade: "WARN", detail: `${reads}send no bearer: the token saved there is not printable ASCII` },
  );
  assert.doesNotMatch(JSON.stringify(none), /sk-made|up-key/);
  // Nothing saved: the token line stands alone.
  assert.equal(
    (await run("")).checks.some((c) => c.name === "source"),
    false,
  );
});

test("the source line says the Loom tools send no bearer when the saved token is not printable ASCII", async () => {
  const { loomConfigPath, loomTokenPath } = await import("../lib/loom-client.mjs");
  const result = await clientStatus({
    serverUrl,
    token: token(),
    tokenKind: "env",
    mcpToken: "sk-made\u00e9up-key",
    scope,
    now,
    fetchImpl: responses().fetchImpl,
  });
  assert.deepEqual(result.checks[2], {
    name: "source",
    grade: "WARN",
    detail:
      `token from LOOM_API_KEY; the loom MCP tools read ${loomConfigPath()}, then ${loomTokenPath({})}, ` +
      "and send no bearer: the token saved there is not printable ASCII",
  });
  assert.doesNotMatch(JSON.stringify(result), /sk-made|up-key/);
});

test("as a process, for Claude Code's plugin, the script says the Loom tools send the saved token beside a refused LOOM_API_KEY", async () => {
  const live = token(Math.floor(Date.now() / 1000) + 3600);
  const odd = `${live}\tup-key`;
  const plugin = { CLAUDE_PLUGIN_ROOT: "/plugin" };
  const out = await statusProcess("claude-code-plugin", { token: live }, { LOOM_API_KEY: odd }, plugin);
  const checks = JSON.parse(out).checks;
  assert.deepEqual(
    checks.filter((c) => c.name === "token"),
    [{ name: "token", grade: "FAIL", detail: REFUSED_ENV }],
  );
  const source = checks.find((c) => c.name === "source");
  assert.equal(source?.grade, "WARN");
  assert.ok(source.detail.endsWith("and send another token"), source.detail);
  assert.equal(out.includes("up-key") || out.includes(live), false);
});

test("status names a prompt-recall value that names no mode, from the variable or the option a session saved", async () => {
  const run = (unknownRecall) =>
    clientStatus({ serverUrl, token: token(), scope, now, fetchImpl: responses().fetchImpl, unknownRecall });
  const named = await run("always");
  assert.equal(named.ok, true, "a warning only");
  assert.deepEqual(named.checks.at(-1), {
    name: "prompt recall",
    grade: "WARN",
    detail:
      'the prompt recall is set to "always", which is not `first`, `on` or `off`, so it is off; ' +
      "set the `prompt_recall` option or LOOM_PROMPT_RECALL to one of them",
  });
  assert.equal(
    (await run("")).checks.some((c) => c.name === "prompt recall"),
    false,
  );
  // As a process: the option reaches hooks alone, so the script reads the one SessionStart saved.
  const live = token(Math.floor(Date.now() / 1000) + 3600);
  const config = { url: "http://127.0.0.1:9", token: live };
  const plugin = { CLAUDE_PLUGIN_ROOT: "/plugin" };
  const recall = async (env, hookEnv) =>
    JSON.parse(await statusProcess("claude-code-plugin", config, env, hookEnv)).checks.find(
      (c) => c.name === "prompt recall",
    );
  const saved = { ...plugin, CLAUDE_PLUGIN_OPTION_PROMPT_RECALL: "always" };
  assert.match((await recall({}, saved)).detail, /set to "always"/);
  assert.equal(await recall({}, { ...plugin, CLAUDE_PLUGIN_OPTION_PROMPT_RECALL: "yes" }), undefined);
  assert.equal(await recall({}, plugin), undefined);
  // The variable outranks the saved option, both ways.
  assert.equal(await recall({ LOOM_PROMPT_RECALL: "first" }, saved), undefined);
  assert.match((await recall({ LOOM_PROMPT_RECALL: "evry" }, plugin)).detail, /set to "evry"/);
  // Code mode has no recall, so nothing is off that the setting could turn on.
  assert.equal(
    await recall(
      {},
      {
        ...saved,
        CLAUDE_PLUGIN_OPTION_SERVER_URL: "http://127.0.0.1:9/mcp?toolset=coding&schema_profile=plugin&mode=code",
      },
    ),
    undefined,
  );
  assert.equal(await recall({ LOOM_MODE: "code", LOOM_PROMPT_RECALL: "evry" }, {}), undefined);
});

test("the agent-mode line names the server the exchange went to, not the one checked", async () => {
  const { fetchImpl } = responses();
  const saved = { ...process.env };
  process.env.LOOM_CLIENT_ID = "ci";
  process.env.LOOM_WORKLOAD_TOKEN = "proof";
  try {
    const r = await clientStatus({ serverUrl, token: "", scope, now, fetchImpl, exchangeUrl: "https://hooks.test" });
    assert.match(r.checks.find((c) => c.name === "token").detail, /exchange at https:\/\/hooks\.test failed/);
  } finally {
    for (const k of Object.keys(process.env)) if (!(k in saved)) delete process.env[k];
    Object.assign(process.env, saved);
  }
});

test("the Codex copy checks the hooks' server and makes no source comparison", async () => {
  // Codex's MCP entry may be replaced whole in Codex's own config, which the
  // script cannot read: it checks the hooks' server and the source line only
  // names the lookup.
  // A token the spawned process's own clock reads as live: the server line
  // and the source line are what this test is about, not expiry.
  const live = token(Math.floor(Date.now() / 1000) + 3600);
  const out = await statusProcess("codex-plugin", { url: "https://elsewhere.test", token: live }, {});
  const result = JSON.parse(out);
  assert.match(result.checks.find((c) => c.name === "server").detail, /127\.0\.0\.1:9/);
  const source = result.checks.find((c) => c.name === "source");
  assert.equal(source.grade, "PASS");
  assert.ok(source.detail.endsWith("config.json"), source.detail);
  assert.equal(result.checks.find((c) => c.name === "token").grade, "PASS");
  assert.equal(out.includes(live), false);
});

test("codex hooks row: the Codex copy warns while no Loom hook has run, Claude Code's has no such row", async () => {
  const live = token(Math.floor(Date.now() / 1000) + 3600);
  const codex = JSON.parse(await statusProcess("codex-plugin", { url: "http://127.0.0.1:9", token: live }, {}));
  const row = codex.checks.find((c) => c.name === "hooks");
  assert.equal(row.grade, "WARN");
  assert.equal(row.detail, "no Loom hook has run under Codex on this machine; trust them in /hooks");
  const claude = JSON.parse(await statusProcess("claude-code-plugin", { url: "http://127.0.0.1:9", token: live }, {}));
  assert.equal(
    claude.checks.some((c) => c.name === "hooks"),
    false,
  );
});

test("status warns, without failing, about a server older than the plugin's minimum", async () => {
  const fetchImpl = async (url) => ({
    status: 200,
    json: async () =>
      url.endsWith("/v1/health")
        ? { build_commit: "abc123", version: "0.0.1" }
        : { rows: [{ namespace: "work", role: "writer", status: "active" }] },
  });
  const result = await clientStatus({ serverUrl, token: token(), scope, now, fetchImpl });
  assert.equal(result.ok, true);
  const check = result.checks.find((c) => c.name === "server version");
  assert.equal(check.grade, "WARN");
  assert.ok(check.detail.includes("runs 0.0.1") && check.detail.includes("upgrade the server"), check.detail);
});

test("with the memory plane, status warns of every session-search gap the server reports, after the server line", async () => {
  const run = async (health, memoryPlane = true) => {
    const fetchImpl = async (url) => ({
      status: 200,
      json: async () =>
        url.endsWith("/v1/health")
          ? { build_commit: "abc123", ...health }
          : { rows: [{ namespace: "work", role: "writer", status: "active" }] },
    });
    return clientStatus({ serverUrl, token: token(), scope, now, fetchImpl, memoryPlane });
  };
  const both = await run({ extraction_queue_enabled: false, fake_embedding: true });
  assert.equal(both.ok, true, "a gap warns; it does not fail the check");
  assert.deepEqual(both.checks.slice(0, 4), [
    { name: "server", grade: "PASS", detail: `${serverUrl} answers; build abc123` },
    {
      name: "session search",
      grade: "WARN",
      detail:
        "unavailable: session search over extracted turns — the server's extraction worker is off; " +
        "the Loom operator sets LOOM_EXTRACTION_QUEUE_ENABLED=true",
    },
    {
      name: "session search",
      grade: "WARN",
      detail:
        "unavailable: session search by meaning — the server has no embedder; the Loom operator sets LOOM_EMBEDDING_MODEL",
    },
    { name: "token", grade: "PASS", detail: "tester @ test-org" },
  ]);
  // An older server reports neither field, a fake LLM is no gap, and without
  // the memory plane there is no session search to report on.
  for (const [health, memoryPlane] of [
    [{}, true],
    [{ fake_llm: true, extraction_queue_enabled: true, fake_embedding: false }, true],
    [{ extraction_queue_enabled: false, fake_embedding: true }, false],
  ]) {
    const result = await run(health, memoryPlane);
    assert.equal(
      result.checks.some((c) => c.name === "session search"),
      false,
      JSON.stringify({ health, memoryPlane }),
    );
  }
});

test("as a process the session search line follows the install's mode", async (t) => {
  const server = http.createServer((req, res) => {
    req.resume();
    const body = req.url === "/v1/health" ? { build_commit: "abc123", fake_embedding: true } : {};
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify(body));
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  t.after(() => {
    server.closeAllConnections();
    server.close();
  });
  const url = `http://127.0.0.1:${server.address().port}`;
  const config = { url, token: token(Math.floor(Date.now() / 1000) + 3600) };
  const grades = async (env) =>
    JSON.parse(await statusProcess("codex-plugin", config, { LOOM_BASE_URL: url, ...env }))
      .checks.filter((c) => c.name === "session search")
      .map((c) => c.grade);
  assert.deepEqual(await grades({}), ["WARN"]);
  assert.deepEqual(await grades({ LOOM_MODE: "code" }), []);
});

// ---- the pointers check: why a prompt here gets code pointers, or does not ----

const LISTED = {
  repo: "x/y",
  repo_key: "github.com/x/y",
  org: "o",
  namespace: "code-x",
  branch: "main",
  readable: true,
};

/** A checkout with the remotes given, a scratch temp directory and a stub
 *  Loom whose code.repos lists `repos` (null: no answer) and whose
 *  code.search answers `search` (null: no answer); `requests` holds every
 *  request as [op, body]. `check` runs the pointers check there. */
async function pointersFixture(t, { remotes = { origin: "git@github.com:x/y.git" }, repos = [LISTED], search } = {}) {
  const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "loom-status-repo-")));
  const tmp = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "loom-status-tmp-")));
  execFileSync("git", ["init", "-q"], { cwd: root });
  for (const [name, url] of Object.entries(remotes)) execFileSync("git", ["remote", "add", name, url], { cwd: root });
  const answer =
    search === undefined
      ? { abstain: false, retrieval_risk: "low", results: [{ path: "src/main.py", start_line: 1, kind: "function" }] }
      : search;
  const requests = [];
  const server = http.createServer((req, res) => {
    let raw = "";
    req.on("data", (c) => (raw += c));
    req.on("end", () => {
      const op = req.url.replace(/^\/v1\//, "");
      requests.push([op, JSON.parse(raw || "{}")]);
      const body =
        op === "code.repos" ? repos && { repos } : op === "code.search" ? answer : { repo: "x/y", git_head: "abc" };
      res.writeHead(body ? 200 : 500, { "content-type": "application/json" });
      res.end(JSON.stringify(body || {}));
    });
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  t.after(() => {
    server.closeAllConnections();
    server.close();
    fs.rmSync(root, { recursive: true, force: true });
    fs.rmSync(tmp, { recursive: true, force: true });
  });
  const serverUrl = `http://127.0.0.1:${server.address().port}`;
  const check = (more = {}) => pointersStatus({ setting: "auto", root, serverUrl, token: "t", tmp, ...more });
  return { requests, check, ops: () => requests.map(([op]) => op), root, tmp, serverUrl };
}

test("pointers: the checkout's own repository in a ready index passes, with one test search and its risk", async (t) => {
  const { check, requests, ops, root, tmp, serverUrl } = await pointersFixture(t);
  const { grade, detail, section } = await check();
  // The check's lookup leaves the entry the hooks share alone: its shell may
  // lack the `code_repo` option, and its answer would then not be theirs.
  assert.equal(fs.existsSync(cachePathFor(root, tmp, { serverUrl, token: "t" })), false);
  assert.equal(grade, "PASS");
  assert.match(
    detail,
    /^prompts here are searched in code-x \(x\/y\); a test search answered in \d+ ms and read low risk; with `LOOM_PROMPT_PACK_MIN_CONF` unset a prompt gets pointers when its own answer reads low, a bug report also when the server's pick words its answer high or medium$/,
  );
  const { search, ...facts } = section;
  assert.deepEqual(facts, {
    mode: "auto",
    option: "auto",
    prompt_context: true,
    repository: "x/y",
    own_remote_indexed: true,
    matched_via: "origin",
    namespace: "code-x",
    read_access: "reader",
    stage: "ready",
  });
  assert.equal(search.risk, "low");
  assert.equal(search.results, 1);
  assert.equal(typeof search.ms, "number");
  assert.deepEqual(ops(), ["code.repos", "code.index_status", "code.search"]);
  // The lookup names the checkout's remote; the search is the request a prompt
  // sends, with a fixed question in place of the prompt.
  assert.deepEqual(requests[0][1], { consumer: "claude-code-status", repos: ["github.com/x/y"] });
  const body = requests[2][1];
  assert.equal(body.query, TEST_QUERY);
  assert.deepEqual(
    [body.org, body.namespace, body.rerank, body.llm_legs, body.consumer],
    ["o", "code-x", "none", "none", "claude-code-status"],
  );
});

test("pointers: a repository this Loom does not hold passes, and nothing is searched", async (t) => {
  const { check, ops } = await pointersFixture(t, { repos: [] });
  const { grade, detail, section } = await check();
  assert.equal(grade, "PASS");
  assert.equal(
    detail,
    "x/y is not in this Loom's code index: prompts here get no code pointers and none of their text is sent to code search",
  );
  assert.deepEqual(section, {
    mode: "auto",
    option: "auto",
    prompt_context: true,
    repository: "x/y",
    own_remote_indexed: false,
    read_access: "",
  });
  assert.deepEqual(ops(), ["code.repos"]);
  // `on` reads the same answer.
  const on = await pointersFixture(t, { repos: [] });
  assert.equal((await on.check({ setting: "on" })).grade, "PASS");
  assert.deepEqual(on.ops(), ["code.repos"]);
});

test("pointers: an index the caller may not read warns with the server's reason, and nothing is searched", async (t) => {
  const refused = (more) => [{ ...LISTED, readable: false, ...more }];
  const cases = [
    [
      { unreadable_reason: "not_member", join_policy: "open", my_status: "none" },
      "not_member",
      /^x\/y is indexed here as code-x, and this session's principal is not a reader of it \(the namespace is open to join\): prompts here get no code pointers/,
    ],
    [
      { unreadable_reason: "not_member", join_policy: "approval", my_status: "pending" },
      "not_member",
      /is not a reader of it \(a request to join is pending\)/,
    ],
    [
      // `code.repos` lists a closed repository to a flat admin, who may adopt it.
      { unreadable_reason: "not_member", join_policy: "closed", my_status: "none" },
      "not_member",
      /is not a reader of it \(the namespace is closed: a maintainer adds readers\): prompts here get no code pointers/,
    ],
    [
      { unreadable_reason: "token_scope" },
      "token_scope",
      /^x\/y is indexed here as code-x, and this session's token does not name that namespace: /,
    ],
    [{ unreadable_reason: "closed" }, "closed", /and this session's principal may not read it: /],
  ];
  for (const [row, reason, want] of cases) {
    const { check, ops } = await pointersFixture(t, { repos: refused(row) });
    const { grade, detail, section } = await check();
    assert.equal(grade, "WARN", reason);
    assert.match(detail, want);
    assert.deepEqual([section.own_remote_indexed, section.read_access, section.namespace], [false, reason, "code-x"]);
    assert.deepEqual(ops(), ["code.repos"], reason);
  }
  // A token created from an account is refused by that account's grants, and the line names it.
  const jwt = `h.${Buffer.from(JSON.stringify({ sub: "sa:t", creator: "ann" })).toString("base64url")}.s`;
  const row = { unreadable_reason: "not_member", join_policy: "approval", my_status: "pending" };
  const { check } = await pointersFixture(t, { repos: refused(row) });
  assert.match(
    (await check({ token: jwt })).detail,
    /and the account that created this session's token is not a reader of it \(a maintainer approves readers\): /,
  );
});

test("pointers: an index still being built, or stopped, warns with its stage and the test search", async (t) => {
  const building = await pointersFixture(t, {
    repos: [{ ...LISTED, stage: "embedding", searchable: false, embedding_coverage: 0.62 }],
    search: { abstain: false, retrieval_risk: "medium", results: [{ path: "a.py" }] },
  });
  const slow = await building.check();
  assert.equal(slow.grade, "WARN");
  assert.match(
    slow.detail,
    /^prompts here are searched in code-x \(x\/y\), which is still being indexed \(stage embedding, 62% of its chunks embedded\); a test search answered in \d+ ms and read medium risk$/,
  );
  assert.equal(slow.section.stage, "embedding");
  assert.equal(slow.section.search.risk, "medium");
  // A stage with nothing embedded yet names no share.
  const queued = await pointersFixture(t, { repos: [{ ...LISTED, stage: "queued" }] });
  assert.match((await queued.check()).detail, /which is still being indexed \(stage queued\); a test search/);
  const stopped = await pointersFixture(t, { repos: [{ ...LISTED, stage: "error" }] });
  const failed = await stopped.check();
  assert.equal(failed.grade, "WARN");
  assert.match(failed.detail, /whose first index stopped on an error; a test search answered/);
  // An answer the index abstains from is said as that.
  const abstaining = await pointersFixture(t, { search: { abstain: true, results: [] } });
  assert.equal((await abstaining.check()).section.search.risk, "abstained");
});

test("pointers: under auto an index that is not the checkout's own repository warns and is not searched; on searches it", async (t) => {
  const cases = [
    [
      { remotes: { origin: "git@github.com:me/y.git", upstream: "git@github.com:x/y.git" } },
      {},
      "upstream",
      /^this Loom holds x\/y as code-x, matched through the upstream remote, and not this checkout's own repository: under `auto` prompts here get no code pointers and none of their text is sent to code search; `prompt_pack` `on` searches that index$/,
    ],
    [
      { remotes: { origin: "git@github.com:me/y.git", mirror: "https://github.com/x/y" } },
      {},
      "remote:mirror",
      /matched through the mirror remote, and not/,
    ],
    [
      {
        remotes: { origin: "git@github.com:me/y.git" },
        repos: [{ ...LISTED, matched_via: "fork_of", checkout_slug: "me/y" }],
      },
      {},
      "fork_of",
      /matched through the repository this checkout's origin is a fork of, and not/,
    ],
    [
      { remotes: { origin: "git@git.example.com:x/y.git" } },
      {},
      "origin",
      /matched through a repository of the same name on another host than this checkout's origin, which reads as git\.example\.com\/x\/y, and not/,
    ],
  ];
  for (const [fixture, env, via, want] of cases) {
    const auto = await pointersFixture(t, fixture);
    const { grade, detail, section } = await auto.check(env);
    assert.equal(grade, "WARN", via);
    assert.match(detail, want);
    assert.deepEqual([section.own_remote_indexed, section.matched_via, section.read_access], [false, via, "reader"]);
    assert.equal("search" in section, false, via);
    assert.deepEqual(auto.ops(), ["code.repos", "code.index_status"], via);
    const on = await pointersFixture(t, fixture);
    const searched = await on.check({ setting: "on" });
    assert.equal(searched.grade, "PASS", via);
    assert.equal(searched.section.own_remote_indexed, false);
    assert.equal(searched.section.search.risk, "low");
    assert.deepEqual(on.ops(), ["code.repos", "code.index_status", "code.search"], via);
  }
});

test("pointers: an operator's entry on a server that does not say its host warns under auto and is not searched", async (t) => {
  const { repo_key: _, ...unkeyed } = LISTED;
  const auto = await pointersFixture(t, { repos: [{ ...unkeyed, source: "config" }] });
  const { grade, detail, section } = await auto.check();
  assert.equal(grade, "WARN");
  assert.equal(
    detail,
    "this Loom holds x/y as code-x, and its server does not say which host that repository is on, so under `auto` prompts here get no code pointers and none of their text is sent to code search; a newer server says it, and `prompt_pack` `on` searches that index",
  );
  assert.equal(section.own_remote_indexed, false);
  assert.deepEqual(auto.ops(), ["code.repos", "code.index_status"]);
  // An entry added by its remote is named by rule, and is the checkout's own without a key.
  const added = await pointersFixture(t, { repos: [{ ...unkeyed, source: "registry" }] });
  assert.equal((await added.check()).section.own_remote_indexed, true);
});

test("pointers: off by the option, by prompt_context or by the mode passes and sends no request", async (t) => {
  const cases = [
    [{ setting: "off" }, "off: `prompt_pack` is off", "off"],
    [{ contextOn: false }, "off: `prompt_context` is off, which stops everything added to a prompt", "auto"],
    [
      { setting: "on", contextOn: false },
      "off: `prompt_context` is off, which stops everything added to a prompt",
      "on",
    ],
    [{ codePlane: false }, "off: this install runs in memory mode, which leaves the code index out", "auto"],
  ];
  for (const [more, want, option] of cases) {
    const { check, ops } = await pointersFixture(t);
    const { grade, detail, section } = await check(more);
    assert.deepEqual([grade, detail], ["PASS", want]);
    assert.deepEqual(
      section,
      { mode: "off", option, prompt_context: more.contextOn !== false },
      "the mode is what the hook does, the option what was set",
    );
    assert.deepEqual(ops(), []);
  }
  // Outside a checkout, and in one with no remote, there is nothing to look up.
  const outside = await pointersFixture(t);
  assert.match(
    (await outside.check({ root: "" })).detail,
    /^no pointers here: this folder is not inside a git checkout$/,
  );
  const bare = await pointersFixture(t, { remotes: {} });
  assert.match((await bare.check()).detail, /^no pointers here: this checkout has no git remote$/);
  assert.deepEqual([...outside.ops(), ...bare.ops()], []);
});

test("pointers: a lookup or a search the server does not answer warns, and no token asks nothing", async (t) => {
  const down = await pointersFixture(t, { repos: null });
  const unanswered = await down.check();
  assert.equal(unanswered.grade, "WARN");
  assert.equal(
    unanswered.detail,
    `${down.serverUrl} did not answer the repository lookup, so prompts here get no code pointers and none of their text is sent to code search until it does`,
  );
  assert.deepEqual(down.ops(), ["code.repos"]);
  const mute = await pointersFixture(t, { search: null });
  const silent = await mute.check();
  assert.equal(silent.grade, "WARN");
  assert.equal(silent.detail, "prompts here are searched in code-x (x/y), and the test search did not answer");
  assert.equal(silent.section.search, null);
  const none = await pointersFixture(t);
  const unchecked = await none.check({ token: "" });
  assert.deepEqual(
    [unchecked.grade, unchecked.detail],
    ["WARN", "not checked: the server, token and auth checks above must pass first"],
  );
  assert.deepEqual(none.ops(), []);
});

test("the status result holds the pointers check after the instruction line, and its facts by name", async () => {
  const pointers = { setting: "off", contextOn: true, codePlane: true, root: "/r", serverUrl };
  const instructions = { file: "/r/CLAUDE.md", state: "current" };
  const { fetchImpl } = responses();
  const result = await clientStatus({
    serverUrl,
    token: token(),
    scope,
    now,
    fetchImpl,
    instructions,
    pointers,
    unknownRecall: "always",
  });
  assert.deepEqual(
    result.checks.map((c) => c.name),
    ["server", "token", "auth", "namespace", "flush", "instructions", "pointers", "prompt recall"],
  );
  assert.deepEqual(result.checks[6], { name: "pointers", grade: "PASS", detail: "off: `prompt_pack` is off" });
  assert.deepEqual(result.pointers, { mode: "off", option: "off", prompt_context: true });
  assert.equal(result.ok, true, "the pointers check never fails the client");
  // Without it the result is the one before: no check and no section.
  const bare = await clientStatus({ serverUrl, token: token(), scope, now, fetchImpl: responses().fetchImpl });
  assert.equal("pointers" in bare, false);
  // Nor does a token the server rejects: the cause is the auth line's to name.
  const rejected = await clientStatus({
    serverUrl,
    token: token(),
    scope,
    now,
    fetchImpl: responses(401).fetchImpl,
    pointers: { ...pointers, setting: "auto" },
  });
  assert.equal(
    rejected.checks.find((c) => c.name === "pointers").detail,
    "not checked: the server, token and auth checks above must pass first",
  );
  // A token that fails its own check asks the code index nothing.
  const expired = await clientStatus({
    serverUrl,
    token: token(Math.floor(now / 1000) - 1),
    scope,
    now,
    fetchImpl: responses().fetchImpl,
    pointers: { ...pointers, setting: "auto" },
  });
  assert.equal(
    expired.checks.find((c) => c.name === "pointers").detail,
    "not checked: the server, token and auth checks above must pass first",
  );
});

test("as a process the pointers check reads the setting and prompt_context the last session saved", async () => {
  const live = token(Math.floor(Date.now() / 1000) + 3600);
  const config = { url: "http://127.0.0.1:9", token: live };
  const plugin = { CLAUDE_PLUGIN_ROOT: "/plugin" };
  const pointers = async (env, hookEnv) => {
    const result = JSON.parse(await statusProcess("claude-code-plugin", config, env, hookEnv));
    return [result.checks.find((c) => c.name === "pointers").detail, result.pointers];
  };
  // The options reach hooks alone: what SessionStart saved stands in for them.
  assert.deepEqual(await pointers({}, { ...plugin, CLAUDE_PLUGIN_OPTION_PROMPT_PACK: "false" }), [
    "off: `prompt_pack` is off",
    { mode: "off", option: "off", prompt_context: true },
  ]);
  assert.deepEqual(await pointers({}, { ...plugin, CLAUDE_PLUGIN_OPTION_PROMPT_CONTEXT: "false" }), [
    "off: `prompt_context` is off, which stops everything added to a prompt",
    { mode: "off", option: "auto", prompt_context: false },
  ]);
  assert.deepEqual(
    await pointers(
      {},
      {
        ...plugin,
        CLAUDE_PLUGIN_OPTION_PROMPT_PACK: "true",
        CLAUDE_PLUGIN_OPTION_SERVER_URL: "http://127.0.0.1:9/mcp?toolset=coding&schema_profile=plugin&mode=memory",
      },
    ),
    [
      "off: this install runs in memory mode, which leaves the code index out",
      { mode: "off", option: "on", prompt_context: true },
    ],
  );
  // A wiring with no install option (Codex, a hand-wired client) reads its variables.
  assert.deepEqual(await pointers({ LOOM_PROMPT_PACK: "off" }, {}), [
    "off: `prompt_pack` is off",
    { mode: "off", option: "off", prompt_context: true },
  ]);
  assert.deepEqual((await pointers({ LOOM_PROMPT_CONTEXT: "off" }, {}))[1], {
    mode: "off",
    option: "auto",
    prompt_context: false,
  });
});

test("as a process the instructions check reads the lookup the hooks cached and the setting the last session saved", async (t) => {
  const config = { url: "http://127.0.0.1:9", token: token(Math.floor(Date.now() / 1000) + 3600) };
  const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "loom-status-repo-")));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  execFileSync("git", ["init", "-q"], { cwd: root });
  const ready = { ts: Date.now(), indexed: true, own: true, stage: "ready" };
  const instructions = async (hookEnv, entry = ready) => {
    const out = await statusProcess("claude-code-plugin", config, {}, hookEnv, { root, entry });
    return JSON.parse(out).checks.find((c) => c.name === "instructions");
  };
  const plugin = { CLAUDE_PLUGIN_ROOT: "/plugin" };
  // The checkout's own repository in a ready index, and no block: as setup leaves it.
  assert.equal(await instructions(plugin), undefined);
  // The same index while it is being built: the block is one to write.
  const building = await instructions(plugin, { ...ready, stage: "embedding", searchable: false });
  assert.match(
    building.detail,
    /CLAUDE\.md has no Loom instruction block.*`\/clickhouse-loom:loom-setup` shows the block to add$/,
  );
  // A block under `on`, which searches another repository's index too: one setup removes.
  fs.writeFileSync(path.join(root, "CLAUDE.md"), `${instructionBlock()}\n`);
  const on = { ...plugin, CLAUDE_PLUGIN_OPTION_PROMPT_PACK: "true" };
  const held = await instructions(on, { ...ready, own: false });
  assert.equal(held.grade, "WARN");
  assert.match(
    held.detail,
    /CLAUDE\.md holds a Loom instruction block.*`\/clickhouse-loom:loom-setup` shows how to remove it$/,
  );
});

for (const [kind, configUrl, secret] of [
  ["userinfo", "https://client:saved-status-password@loom.test", "saved-status-password"],
  ["query", "https://loom.test?access_token=saved-status-token", "saved-status-token"],
  ["other query", "https://loom.test?auth=opaque-status-credential", "opaque-status-credential"],
  ["long userinfo", `https://client:${"p".repeat(300)}@loom.test`, "p".repeat(300)],
]) {
  test(`the status source warning withholds invalid saved URL ${kind}`, async () => {
    const result = await clientStatus({
      serverUrl,
      token: token(),
      scope,
      now,
      fetchImpl: responses().fetchImpl,
      tokenKind: "config",
      configUrl,
    });
    const source = result.checks.find((c) => c.name === "source");
    assert.equal(source.grade, "WARN");
    assert.equal(JSON.stringify(result).includes(secret), false);
    assert.equal(JSON.stringify(result).includes(configUrl), false);
    assert.ok(source.detail.includes("invalid server URL"), source.detail);
    assert.equal(result.ok, true);
  });
}

const SYNC_WHYS = [
  "git",
  "too_many",
  "no_namespace",
  "not_writable",
  "too_many_namespaces",
  "old_server",
  "unreachable",
  "http_502",
];
const rulesCheck = (result) => result.checks.filter((check) => check.name === "repository rules");

test("repository rules line for each failed outcome", async () => {
  for (const why of SYNC_WHYS) {
    const outcome = { ok: false, why, ns: "work", unwritable: [], ref: "refs/remotes/origin/main" };
    const result = await clientStatus({
      serverUrl,
      token: token(),
      scope,
      now,
      ...responses(),
      instructionsSync: outcome,
    });
    assert.equal(result.ok, true, why);
    assert.deepEqual(
      rulesCheck(result),
      [{ name: "repository rules", grade: "WARN", detail: syncGapLine(outcome) }],
      why,
    );
    assert.match(syncGapLine(outcome), /^unavailable: repository rules sync — /, why);
  }
});

test("repository rules partial line for unwritable namespaces", async () => {
  for (const [names, pronoun] of [
    [["team-x"], "it"],
    [["team-x", "team-y"], "them"],
  ]) {
    const instructionsSync = { ok: true, why: "", unwritable: names };
    const result = await clientStatus({ serverUrl, token: token(), scope, now, ...responses(), instructionsSync });
    assert.equal(result.ok, true);
    const [check] = rulesCheck(result);
    assert.equal(check.grade, "WARN");
    assert.equal(
      check.detail,
      `partial: repository rules sync — this token cannot write ${names.join(", ")}; merged rules from ${pronoun} ` +
        "stay in your sessions until the CI sync job or a writer token syncs",
    );
  }
});

test("no repository rules check for an ok outcome without unwritable namespaces, or a missing outcome", async () => {
  for (const instructionsSync of [{ ok: true, why: "", unwritable: [] }, null, undefined]) {
    const result = await clientStatus({ serverUrl, token: token(), scope, now, ...responses(), instructionsSync });
    assert.deepEqual(rulesCheck(result), []);
  }
});

test("the check reads the outcome the hooks' server wrote", async () => {
  const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "loom-status-rules-")));
  try {
    execFileSync("git", ["init", "-q"], { cwd: root });
    execFileSync("git", ["remote", "add", "origin", "https://github.com/acme/app.git"], { cwd: root });
    const id = repoIdentity("https://github.com/acme/app.git").id;
    const config = { token: token(Math.floor(Date.now() / 1000) + 3600) };
    const sync = { [id]: { ok: false, why: "old_server", ns: "work", unwritable: [], commit: "a".repeat(40), at: 1 } };
    const out = await statusProcess(
      "claude-code-plugin",
      config,
      {},
      { CLAUDE_PLUGIN_ROOT: "/plugin" },
      { root, sync },
    );
    const [check] = JSON.parse(out).checks.filter((c) => c.name === "repository rules");
    assert.equal(check.detail, syncGapLine(sync[id]));
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

test("native memory row is PASS with the doctor's words", async () => {
  const native = "Claude Code auto memory is on for this project, with no notes yet (decided by default)";
  const result = await clientStatus({ serverUrl, token: token(), scope, now, ...responses(), native });
  assert.deepEqual(result.checks.at(-1), { name: "native memory", grade: "PASS", detail: native });
  assert.equal(result.ok, true);
  const quiet = await clientStatus({ serverUrl, token: token(), scope, now, ...responses() });
  assert.equal(
    quiet.checks.some((c) => c.name === "native memory"),
    false,
  );
});

test("as a process the native memory row reads the folder of the checkout it runs in, and the saved option", async () => {
  // The long spelling of a Windows temp path, as git and realPath give it.
  const root = fs.realpathSync.native(fs.mkdtempSync(path.join(os.tmpdir(), "loom-status-native-")));
  const config = path.join(root, "cfg");
  try {
    const project = path.join(root, "app");
    fs.mkdirSync(project);
    execFileSync("git", ["init", "-q"], { cwd: project });
    const memory = path.join(config, "projects", project.replace(/[^A-Za-z0-9]/g, "-"), "memory");
    fs.mkdirSync(memory, { recursive: true });
    fs.writeFileSync(path.join(memory, "a.md"), "x");
    const row = async (option) => {
      const out = await statusProcess(
        "claude-code-plugin",
        { token: token(Math.floor(Date.now() / 1000) + 3600) },
        { CLAUDE_CONFIG_DIR: config },
        { CLAUDE_PLUGIN_ROOT: "/plugin", ...option },
        { root: project },
      );
      return JSON.parse(out).checks.find((c) => c.name === "native memory");
    };
    const line = `Claude Code auto memory is on for this project: 1 note in ${memory} (decided by default); Loom works beside it`;
    assert.deepEqual(await row({}), { name: "native memory", grade: "PASS", detail: line });
    // The option reaches hooks alone: the status script reads what session start saved.
    assert.deepEqual(await row({ CLAUDE_PLUGIN_OPTION_NATIVE_MEMORY: "both" }), {
      name: "native memory",
      grade: "PASS",
      detail: `${line}; native_memory=both keeps session start quiet about it`,
    });
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

test("after a cd below the start directory the native memory row reads the settings the doctor reads", async () => {
  const root = fs.realpathSync.native(fs.mkdtempSync(path.join(os.tmpdir(), "loom-status-native-")));
  const config = path.join(root, "cfg");
  try {
    const project = path.join(root, "app");
    const sub = path.join(project, "src");
    fs.mkdirSync(path.join(project, ".claude"), { recursive: true });
    fs.mkdirSync(sub);
    execFileSync("git", ["init", "-q"], { cwd: project });
    const local = path.join(project, ".claude", "settings.local.json");
    fs.writeFileSync(local, JSON.stringify({ autoMemoryEnabled: false }));
    // The session's transcript folder is named for the directory it started in.
    const folder = path.join(config, "projects", project.replace(/[^A-Za-z0-9]/g, "-"));
    fs.mkdirSync(path.join(folder, "memory"), { recursive: true });
    fs.writeFileSync(path.join(folder, "memory", "a.md"), "x");
    fs.writeFileSync(path.join(folder, "s-1.jsonl"), "");
    const out = await statusProcess(
      "claude-code-plugin",
      { token: token(Math.floor(Date.now() / 1000) + 3600) },
      { CLAUDE_CONFIG_DIR: config, CLAUDE_CODE_SESSION_ID: "s-1" },
      { CLAUDE_PLUGIN_ROOT: "/plugin" },
      { root: sub },
    );
    assert.deepEqual(
      JSON.parse(out).checks.find((c) => c.name === "native memory"),
      {
        name: "native memory",
        grade: "PASS",
        detail: `Claude Code auto memory is off for this project (decided by ${local})`,
      },
    );
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

test("with the memory plane, status names capture review's switch and what waits", async () => {
  const { reviewFile } = await import("../lib/capture-review.mjs");
  const calls = [];
  const fetchImpl = async (url, options) => {
    calls.push({ url, body: JSON.parse(options.body || "{}") });
    const op = url.split("/v1/")[1];
    const body =
      op === "namespace.list_mine"
        ? { rows: [{ namespace: "work", role: "writer", status: "active" }] }
        : op === "namespace.get"
          ? { found: true, own: true, own_with_personal_token: true }
          : op === "memory.proposals"
            ? { total: 3, expiring_3d: 1, corrected_7d: 0, capture_ttl_days: 14 }
            : { build_commit: "abc123" };
    return { status: 200, json: async () => body };
  };
  const key = `${serverUrl}|test-org|work`;
  const check = async (env, config = {}) =>
    (
      await clientStatus({ serverUrl, token: token(), scope, now, fetchImpl, captureReview: { key, env, config } })
    ).checks.find((c) => c.name === "capture review");
  assert.deepEqual(await check({}), {
    name: "capture review",
    grade: "PASS",
    detail:
      "capture review: off (LOOM_CAPTURE_REVIEW, capture_review in ~/.loom/config.json, or the plugin option turns it on)",
  });
  assert.deepEqual(await check({ LOOM_CAPTURE_REVIEW: "on" }), {
    name: "capture review",
    grade: "PASS",
    detail: "capture review: on (LOOM_CAPTURE_REVIEW) in work: 3 waiting (1 dropped in 3 days)",
  });
  const count = calls.find((c) => c.url.endsWith("/v1/memory.proposals")).body;
  assert.deepEqual(count, {
    org: "test-org",
    namespace: "work",
    count_only: true,
    mine: true,
    consumer: "loom-client-status",
  });
  // The hooks' server keys the entry, so its answers are the ones asked and cached.
  fs.rmSync(reviewFile(), { force: true });
  calls.length = 0;
  const hooks = "https://hooks.test";
  await clientStatus({
    serverUrl,
    exchangeUrl: hooks,
    token: token(),
    scope,
    now,
    fetchImpl,
    captureReview: { key: `${hooks}|test-org|work`, env: { LOOM_CAPTURE_REVIEW: "on" }, config: {} },
  });
  assert.deepEqual(
    calls.map((c) => c.url).filter((url) => /namespace\.get|memory\.proposals/.test(url)),
    [`${hooks}/v1/namespace.get`, `${hooks}/v1/memory.proposals`],
  );
  fs.rmSync(reviewFile(), { force: true });
});
