#!/usr/bin/env node
// A plugin-only client's status check. No Loom checkout, Python or SDK needed.
import { readFileSync, readdirSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  instructionStatus,
  missingBlockMessage,
  noBlockReason,
  promptsGetPointers,
  setupPointers,
} from "../lib/agent-instructions.mjs";
import {
  agentMode,
  decodeTokenClaims,
  gitToplevel,
  loomConfig,
  loomConfigPath,
  loomTokenPath,
  planeEnabled,
  promptContextOn,
  requestJson,
  resolveScope,
  resolveServerUrl,
  tokenId,
  tokenLookup,
  tokenRefusal,
  tokenSourceName,
  unknownRecallValue,
} from "../lib/loom-client.mjs";
import { sessionSearchGaps } from "../lib/attention.mjs";
import { claudeStartDir } from "../lib/claude-start-dir.mjs";
import { codeCheck, codeCheckLines } from "../lib/code-check.mjs";
import { captureReviewCheck, entryKey } from "../lib/capture-review.mjs";
import { untrustedHooks } from "../lib/hook-trust.mjs";
import { EndpointError } from "../lib/mcp-endpoint.mjs";
import {
  captureReviewEnv,
  entryIsFixed,
  helperEnvHidden,
  helperToken,
  hooksServerUrl,
  installContext,
  installMode,
  installNative,
  installPointers,
  installPrDecisions,
  installRecall,
  prDecisionsSetting,
  ranAsPlugin,
  sameServer,
  savedServerLabel,
  statusServerUrl,
  useHooksServer,
} from "../lib/plugin-options.mjs";
import { pointersStatus } from "../lib/pointers-status.mjs";
import { lastSyncOutcome, syncGapLine } from "../lib/instructions.mjs";
import { lastLookup } from "../lib/repo-scope.mjs";
import { nativeMarkPath, nativeMemoryMode, nativeState, nativeStatusLine } from "../lib/native-memory.mjs";
import { outOfDateCheck } from "../lib/out-of-date.mjs";
import { readJsonFile } from "../lib/tmp-state.mjs";
import { serverVersionMessage } from "../lib/server-version.mjs";

// A flusher job, or a hook payload handed to hooks/loom-record.mjs (lib/flush-job.mjs).
const JOB_RE = /^loom-(?:flush|record-[A-Za-z]+)-\d{13}-\d+\.json$/;
const WRITER_ROLES = new Set(["writer", "admin", "jwt", "org_admin", "platform_admin"]);

function staleFlushCount(directory, now) {
  try {
    return readdirSync(directory).filter((name) => {
      if (!JOB_RE.test(name)) return false;
      try {
        return now - statSync(join(directory, name)).mtimeMs > 600_000;
      } catch {
        return false;
      }
    }).length;
  } catch {
    return 0;
  }
}

export async function clientStatus({
  serverUrl,
  token,
  scope,
  tokenKind = "",
  // The line that refuses the token the lookup found (`tokenLookup().refusal`),
  // "" for none: the `token` check fails with it and nothing is asked of the
  // server with a token no header carries. The `source` line is then printed
  // only for what the header helper does with a token saved beside it.
  tokenRefused = "",
  // Where the MCP header helper is not given LOOM_API_KEY (`helperEnvHidden`):
  // the token it sends (`helperToken`) and the `url` saved beside a config
  // token. Unset where the `source` line compares nothing.
  mcpToken,
  configUrl = "",
  // The server an agent's exchange went to: the hooks' server (under Claude
  // Code's plugin the endpoint's base, which `useHooksServer` set), which may
  // differ from the MCP entry's checked here.
  exchangeUrl = serverUrl,
  // Where the checkout's instruction block stands (`instructionStatus`);
  // unset outside a checkout and where `noBlockReason` gives a reason (memory
  // mode, a checkout no index holds). Its state is "none" where prompts get
  // pointers and the file holds no block, which is as setup leaves it and
  // gets no line.
  instructions,
  // What the `pointers` check reads (`pointersStatus`): the setting, the
  // checkout and the hooks' server. Unset, the check is left out.
  pointers,
  // A prompt-recall setting that names no mode (`unknownRecallValue`); "" for
  // one that does.
  unknownRecall = "",
  // The checkout's last saved repository rules sync (`lastSyncOutcome`), where
  // the memory plane runs; unset elsewhere.
  instructionsSync,
  // Under Codex, whether it runs every wired hook (`untrustedHooks`): an
  // untrusted prompt hook never applies a `loom:` switch. Unset elsewhere.
  trust = null,
  // The native memory beside Loom (`nativeStatusLine`), in the doctor's
  // words; "" where it cannot be read.
  native = "",
  // Whether the decisions block is offered after `gh pr create` and `gh pr
  // edit`, and which switch says so (`prDecisionsSetting`); unset, the check
  // is left out.
  prDecisions,
  // Capture review's switch and this namespace's entry, `{ key, env, config }`
  // (lib/capture-review.mjs), where the memory plane runs; unset, the check
  // is left out.
  captureReview,
  // Whether out-of-date checks run for the checkout's repository
  // (`outOfDateCheck`, from the lookup the hooks cached); unset or null, the
  // check is left out.
  outOfDate,
  // Whether the memory plane runs; only then do the `session search` lines
  // name the gaps the health answer reports.
  memoryPlane = false,
  // What the code hook does in a checkout, `{ cwd }` (`codeCheck`): its lines
  // follow `pointers` as `code hook: <line>`. Unset, they are left out.
  codeHook,
  fetchImpl,
  now = Date.now(),
  tempDirectory = tmpdir(),
} = {}) {
  const checks = [];
  const add = (name, grade, detail) => checks.push({ name, grade, detail });
  const health = await requestJson(`${serverUrl}/v1/health`, { method: "GET", timeoutMs: 5000, fetchImpl });
  if (health.status === 200) {
    add("server", "PASS", `${serverUrl} answers; build ${health.body?.build_commit || "unknown"}`);
    // The SessionStart line, here too: a check only when the server is older.
    const older = serverVersionMessage(health.body, { serverUrl });
    if (older) add("server version", "WARN", older);
    // Each gap on its own line: session start prints only the first, once a week.
    if (memoryPlane) for (const gap of sessionSearchGaps(health.body)) add("session search", "WARN", gap.line);
  } else {
    add(
      "server",
      "FAIL",
      health.status
        ? `${serverUrl} answered HTTP ${health.status}`
        : `cannot reach ${serverUrl}: ${health.error || "network error"}`,
    );
  }

  const claims = decodeTokenClaims(token);
  const validJwt = Boolean(token && token.split(".").length === 3 && Object.keys(claims).length);
  if (tokenRefused) {
    add("token", "FAIL", tokenRefused);
  } else if (!token && agentMode()) {
    add(
      "token",
      "FAIL",
      `no Loom token: the workload-token exchange at ${exchangeUrl} failed (agent mode, LOOM_CLIENT_ID)`,
    );
  } else if (!validJwt) {
    add("token", "FAIL", token ? "token is not a readable JWT" : "no Loom token resolved");
  } else if (typeof claims.exp === "number" && claims.exp * 1000 <= now) {
    add("token", "FAIL", "token has expired");
  } else {
    add("token", "PASS", `${claims.sub || "unknown subject"} @ ${claims.org || "unknown org"}`);
  }
  if (tokenKind && (!tokenRefused || mcpToken)) {
    // The MCP header helper judges the saved token and sends it to this
    // server, whatever the lookup here resolved or refused: another token
    // than this check's, none, one it refuses too, or a config token saved
    // for another server.
    const saved = String(configUrl || "").trim();
    let warn = "";
    if (mcpToken !== undefined && mcpToken !== token) {
      const does = !mcpToken
        ? "find no token"
        : tokenRefusal(mcpToken, "config")
          ? "send no bearer: the token saved there is not printable ASCII"
          : "send another token";
      warn = `; the loom MCP tools read ${loomConfigPath()}, then ${loomTokenPath({})}, and ${does}`;
    } else if (saved && !sameServer(saved, serverUrl)) {
      const label = savedServerLabel(saved) || "an invalid server URL";
      warn = `${tokenKind === "config" ? ", which" : `; ${loomConfigPath()}`} names ${label}; this check uses ${serverUrl}`;
    }
    add("source", warn ? "WARN" : "PASS", `token from ${tokenSourceName(tokenKind)}${warn}`);
  }

  if (health.status === 200 && checks.find((c) => c.name === "token")?.grade === "PASS") {
    const auth = await requestJson(`${serverUrl}/v1/namespace.list_mine`, {
      body: { org: scope.org },
      token,
      timeoutMs: 10000,
      fetchImpl,
    });
    if (auth.status === 200 && Array.isArray(auth.body?.rows)) {
      const rows = auth.body.rows;
      add("auth", "PASS", `token accepted; ${rows.length} namespace(s) listed`);
      const row = rows.find((item) => item.namespace === scope.namespace && item.status !== "pending");
      if (row && WRITER_ROLES.has(row.role)) {
        add("namespace", "PASS", `${scope.namespace} has ${row.role} grant for hook writes`);
      } else {
        add("namespace", "FAIL", `${scope.namespace} has no listed writer grant`);
      }
      if (outOfDate) add("out-of-date checks", outOfDate.grade, outOfDate.detail);
      if (captureReview) {
        // The hooks' server: it keys the entry these answers are cached in.
        const ask = async (op, body) => {
          const res = await requestJson(`${exchangeUrl}/v1/${op}`, {
            body: { ...body, consumer: "loom-client-status" },
            token,
            timeoutMs: 10000,
            fetchImpl,
          });
          return res.status >= 200 && res.status < 300 ? res.body : null;
        };
        const review = await captureReviewCheck({ ...captureReview, scope, digest: tokenId(token), ask, now });
        add("capture review", review.grade, review.detail);
      }
    } else if (auth.status === 401 || auth.status === 403) {
      add("auth", "FAIL", `server rejected token (HTTP ${auth.status})`);
    } else {
      add(
        "auth",
        "WARN",
        auth.status
          ? `namespace.list_mine answered HTTP ${auth.status}`
          : `namespace.list_mine unreachable: ${auth.error || "network error"}`,
      );
    }
  } else {
    add("auth", "WARN", "skipped until server and token pass");
  }

  const stranded = staleFlushCount(tempDirectory, now);
  add(
    "flush",
    stranded ? "WARN" : "PASS",
    stranded ? `${stranded} capture job(s) older than ten minutes in ${tempDirectory}` : "no stale capture jobs",
  );
  if (instructions && instructions.state !== "none") {
    const { file, state, client } = instructions;
    // The PASS line names the rule that makes Claude Code read an AGENTS.md,
    // for a person whose client follows another one.
    const rule =
      client === "claude-code" && file.endsWith("AGENTS.md")
        ? "; Claude Code reads AGENTS.md where no CLAUDE.md holds text, or through one that imports it"
        : "";
    if (state === "current") add("instructions", "PASS", `${file} holds the Loom instruction block${rule}`);
    else add("instructions", "WARN", missingBlockMessage(instructions));
  }
  if (trust) add("hooks", trust.grade, trust.detail);
  // Why a prompt here gets code pointers or does not, with the facts by name
  // in the result's `pointers`. It asks the server only after the server,
  // the token and its acceptance passed: a rejected token's lookup would read
  // as one the server did not answer.
  const passed = (name) => checks.find((c) => c.name === name)?.grade === "PASS";
  const usable = ["server", "token", "auth"].every(passed) ? token : "";
  const arriving = pointers ? await pointersStatus({ ...pointers, token: usable }) : null;
  if (arriving) add("pointers", arriving.grade, arriving.detail);
  if (codeHook) {
    for (const line of codeCheckLines(await codeCheck(codeHook)))
      add(`code hook: ${line.name}`, line.grade, line.detail);
  }
  if (unknownRecall) {
    add(
      "prompt recall",
      "WARN",
      `the prompt recall is set to "${unknownRecall}", which is not \`first\`, \`on\` or \`off\`, so it is off; ` +
        "set the `prompt_recall` option or LOOM_PROMPT_RECALL to one of them",
    );
  }
  const syncGap = syncGapLine(instructionsSync);
  if (syncGap) add("repository rules", "WARN", syncGap);
  if (native) add("native memory", "PASS", native);
  if (prDecisions) add("decisions block offers", "PASS", `${prDecisions.on ? "on" : "off"} (${prDecisions.source})`);
  const required = ["server", "token", "auth", "namespace"];
  return {
    ok: required.every((name) => checks.some((check) => check.name === name && check.grade === "PASS")),
    checks,
    ...(arriving ? { pointers: arriving.section } : {}),
  };
}

/** The status row of `client`'s native memory seen from where the session
 *  started, as the doctor reads it: Claude Code's Bash tool keeps a `cd`
 *  between calls. The `native_memory` option reaches hooks alone: what the
 *  last SessionStart saved stands in. */
function nativeLine(client) {
  const state = nativeState(client, { start: client === "claude-code" ? claudeStartDir() : process.cwd() });
  const mode = nativeMemoryMode({
    ...process.env,
    CLAUDE_PLUGIN_OPTION_NATIVE_MEMORY: process.env.CLAUDE_PLUGIN_OPTION_NATIVE_MEMORY || installNative(),
  });
  return nativeStatusLine(state, { mark: state.known ? readJsonFile(nativeMarkPath(state), null) : null, mode });
}

if (process.env.LOOM_HOOK_NO_MAIN !== "1") {
  let result;
  try {
    // Validate configuration before resolving a token or making a request.
    // Under Codex the MCP entry's URL is unknown here: the check runs against
    // the hooks' server. The source line compares the saved token where the
    // helper lacks LOOM_API_KEY, which the SessionStart hook recorded: this
    // shell has no CLAUDE_PLUGIN_ROOT.
    const fixed = entryIsFixed();
    // The agent token's exchange and every hooks' lookup here use the hooks' server.
    useHooksServer();
    const exchangeUrl = resolveServerUrl();
    const serverUrl = fixed ? exchangeUrl : statusServerUrl();
    const envHidden = helperEnvHidden(process.env, ranAsPlugin());
    const config = loomConfig();
    const { token, kind, refusal } = tokenLookup();
    const root = gitToplevel(process.cwd());
    const mode = installMode();
    const setting = setupPointers(process.env, installPointers());
    // The lookup the hooks cached, and the server their prompts are searched on.
    const asked = { serverUrl: hooksServerUrl() };
    const scope = resolveScope(process.cwd());
    const memory = planeEnabled("memory", { LOOM_MODE: mode });
    result = await clientStatus({
      serverUrl,
      token,
      scope,
      tokenKind: kind,
      tokenRefused: refusal,
      mcpToken: envHidden ? helperToken(config.token) : undefined,
      configUrl: !fixed && (envHidden || kind === "config") && String(config.token || "").trim() ? config.url : "",
      exchangeUrl,
      instructions:
        root && !noBlockReason(root, mode, asked)
          ? instructionStatus(
              root,
              fixed ? "codex" : "claude-code",
              promptsGetPointers(setting, lastLookup(root, undefined, asked)),
              setting === "auto",
            )
          : undefined,
      pointers: {
        setting,
        // The option reaches hooks alone: what the last SessionStart saved stands in.
        contextOn: promptContextOn({
          LOOM_PROMPT_CONTEXT: process.env.LOOM_PROMPT_CONTEXT,
          CLAUDE_PLUGIN_OPTION_PROMPT_CONTEXT: process.env.CLAUDE_PLUGIN_OPTION_PROMPT_CONTEXT || installContext(),
        }),
        codePlane: planeEnabled("code", { LOOM_MODE: mode }),
        root,
        serverUrl: asked.serverUrl,
      },
      // Under Codex, a Loom hook it has not run since its neighbours did.
      trust: fixed
        ? untrustedHooks({
            client: "codex",
            wiring: JSON.parse(readFileSync(new URL("../hooks/hooks.json", import.meta.url), "utf8")),
          })
        : null,
      // The option reaches hooks alone: the one the last SessionStart saved
      // stands in for it, below the variable as for the hooks. Code mode has
      // no recall for the setting to turn off.
      unknownRecall:
        mode === "code"
          ? ""
          : unknownRecallValue({
              LOOM_PROMPT_RECALL: process.env.LOOM_PROMPT_RECALL,
              CLAUDE_PLUGIN_OPTION_PROMPT_RECALL: process.env.CLAUDE_PLUGIN_OPTION_PROMPT_RECALL || installRecall(),
            }),
      // The state file the SessionStart sync wrote: useHooksServer above made
      // this process name the hooks' server, which keys it.
      instructionsSync: memory && scope.repo ? lastSyncOutcome(root, scope.repo.id) : undefined,
      native: nativeLine(fixed ? "codex" : "claude-code"),
      // The option reaches hooks alone: the one the last SessionStart saved stands in.
      prDecisions: prDecisionsSetting(
        {
          ...process.env,
          CLAUDE_PLUGIN_OPTION_PR_DECISIONS: process.env.CLAUDE_PLUGIN_OPTION_PR_DECISIONS || installPrDecisions(),
        },
        config,
      ),
      // The entry the hooks keyed by their server; the plugin option the last
      // SessionStart saved stands in for the one that reaches hooks alone.
      captureReview: memory
        ? { key: entryKey(exchangeUrl, scope.org, scope.namespace), env: captureReviewEnv(), config }
        : undefined,
      outOfDate: memory ? outOfDateCheck(lastLookup(root, undefined, asked), scope.repo?.canonical || "") : null,
      memoryPlane: memory,
      // The session's own directory where Claude Code names it, as the hook's calls do.
      codeHook: { cwd: process.env.CLAUDE_PROJECT_DIR || process.cwd() },
    });
  } catch (error) {
    if (!(error instanceof EndpointError)) throw error;
    result = { ok: false, checks: [{ name: "server", grade: "FAIL", detail: error.message }] };
  }
  process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
  if (!result.ok) process.exitCode = 1;
}
