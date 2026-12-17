// The session-start context.pack request.
//
// A session whose prompt recall is still ahead (`recallFollows`) is not
// searched for here: no prompt exists yet, and the recall searches with the
// prompt as its query (lib/prompt-recall.mjs). Its pack sends no query, and
// the server lists the namespace's pinned and newest memories instead: the
// rows that reach a session whose recall abstains.
//
// `context.pack` can render a `runs` section — one line per recent session of
// this identity (date, run status, goal, tool calls by kind with errors, files
// touched, digest) — the shortlist an agent reads before opening a session with
// memory.evidence or memory.digests. The section is opt-in on the server; this
// is the client that opts in, at session start, where the agent orients.
// LOOM_CONTEXT_RUNS=false leaves it out; LOOM_CONTEXT_RUNS_LIMIT bounds the rows.

import { createHash } from "node:crypto";
import { WEEK_MS, durableStateDir, markWeekly, noticeLineOf, tokensOf, weeklyShownAt } from "./attention.mjs";
import { CHANGED_PATHS_CAP, LOCAL_DIFF_CAP } from "./code-contract.mjs";
import { hookClient } from "./hook-client.mjs";
import { envNumber, envSwitch, planeEnabled, pluginDefaults, promptRecallMode } from "./loom-client.mjs";
import { recalledDataBlock } from "./prompt-recall.mjs";
import { indexStanding } from "./repo-scope.mjs";
import { sessionRunId } from "./run-hook.mjs";
import { blockKeyFor, noteBranch } from "./working-memory.mjs";

/** The recent-runs shortlist in the session-start primer, off unless
 *  LOOM_CONTEXT_RUNS=on: it changes every session (each one adds its own run), and the
 *  host sends the primer in one cached block with its own reminders, so a list that
 *  differs re-writes that whole block every session. The run tools read runs on demand. */
export function wantsRuns(env = process.env) {
  return envSwitch("LOOM_CONTEXT_RUNS", false, env);
}

export function runsLimit(env = process.env) {
  const n = envNumber("LOOM_CONTEXT_RUNS_LIMIT", 8, { max: 50, env });
  return n >= 1 ? Math.floor(n) : 8;
}

/** Whether the session opens a conversation of its own: the host names a new
 *  one `startup` and a cleared one `clear`. A `resume`, a `compact` and a start
 *  that names no source continue one. */
export function opensConversation(payload) {
  return payload.source === "startup" || payload.source === "clear";
}

/** The branch the project's bookmark names in a pack's answer; "" when the
 *  answer holds no such note or the note names none (noteBranch). */
export function bookmarkBranch(result, project) {
  const rendered = result && typeof result.rendered === "string" ? result.rendered : "";
  const open = `<working-memory block="${blockKeyFor(project)}">`;
  const at = rendered.indexOf(open);
  return at < 0 ? "" : noteBranch(rendered.slice(at + open.length).split("</working-memory>")[0]);
}

/** Whether this wiring's prompts get the memory recall
 *  (hooks/loom-prompt-recall.mjs): the mode runs the memory plane, the recall
 *  is on, and the hooks are a plugin's, whose hooks.json runs it at a prompt:
 *  Claude Code's (`ownsMcpEntry`) or Codex's. A hand-wired client
 *  (hooks/hooks.generic.json) wires no recall. */
export function recallFollows(env = process.env, client = hookClient(process.argv, env)) {
  if (!planeEnabled("memory", env) || promptRecallMode(env) === "off") return false;
  return ownsMcpEntry(env, client) || client === "codex";
}

/** Since when the start pack counts the memories kept for a session or branch that
 *  ended (`scoped_ended_since`), in ms: when that count's line last printed in this scope,
 *  or the pack last answered none (`scopedEndedAnswered`), else a week ago; 0 while that
 *  was less than a week ago, so a count told is asked again a week later. */
export function scopedEndedSince(scopeKey, { now = Date.now(), durable = durableStateDir() } = {}) {
  const asked = weeklyShownAt("scoped-ended", { scopeKey, durable });
  if (!asked) return now - WEEK_MS;
  return now - asked >= WEEK_MS ? asked : 0;
}

/** Record that the start pack answered an ended count (`scoped_ended`) that prints no
 *  line: none ended, or a count that does not read as one. A count above 0 is marked by
 *  `compose` when its line prints; one left in "Also waiting" is asked again at the next
 *  start. An older server, or a count it could not read in time, answers no field: the
 *  next start asks again. */
export function scopedEndedAnswered(scopeKey, scopedEnded, { now = Date.now(), durable = durableStateDir() } = {}) {
  if (!scopedEnded) return;
  const count = Number(scopedEnded.count);
  if (Number.isSafeInteger(count) && count > 0) return;
  markWeekly("scoped-ended", { scopeKey, count: 0, now, durable });
}

/** The body of the session-start pack. `runId` is the run hook's id for the
 *  session ("" when none); `bookmark: false` asks for no project's bookmark;
 *  `recallAhead` leaves the search to the prompt recall: with no query a
 *  startup pack lists pinned and recent memories, and matches no procedure.
 *  `endedSince` (ms, 0 for none) asks for the count of `scopedEndedSince`.
 *  `attentionSlot` asks for the user's out-of-date memories, which this hook
 *  prints in slot 1 of the attention section, and lets the server take them
 *  out of the pack's sections; false where the section has no room for them. */
export function startPackBody(
  scope,
  payload,
  {
    tokenBudget = 1200,
    runId = "",
    env = process.env,
    bookmark = true,
    recallAhead = false,
    endedSince = 0,
    attentionSlot = true,
  } = {},
) {
  const sessionId = payload.session_id || "";
  const body = {
    org: scope.org,
    namespace: scope.namespace,
    agent: scope.agent,
    // A search also reads the namespaces the user took up; every startup pack,
    // searched or not, carries their guides and pinned rows (`other_namespaces`).
    ...(recallAhead
      ? {}
      : {
          query: `Resume work on ${scope.project}. Recent decisions, conventions, open issues, recurring errors.`,
          namespace_scope: "taken_up",
        }),
    // The session's run: a pack that names the run also
    // carries the run's scratchpad, ahead of the session note.
    run_id: runId || "-",
    mode: "startup",
    token_budget: tokenBudget,
    top_k: 5,
    // Only this project's Stop-hook bookmark, not every repository's the
    // agent has worked in; "-" asks for none. Never empty, which serves all.
    session_block: bookmark ? blockKeyFor(scope.project) : "-",
    // The session's own id and the run hook's run id (sessionRunId), so
    // the primer's exposure row joins the session's judged outcome.
    ...(sessionId ? { session_id: String(sessionId), run_id: sessionRunId(sessionId) } : {}),
    ...(endedSince ? { scoped_ended_since: new Date(endedSince).toISOString() } : {}),
    attention_slot: attentionSlot,
  };
  if (wantsRuns(env)) {
    body.include_runs = true;
    body.runs_limit = runsLimit(env);
    // Give the shortlist its own slice of the primer instead of letting it
    // compete with the working memory and profile for the default budget.
    body.section_token_budgets = { runs: 300 };
  }
  return body;
}

// How the pack renders its taken-up rows: a section inside its tags, after a blank line.
const TAKEN_UP_OPEN = "\n<taken_up_memories>\n";
const TAKEN_UP_CLOSE = "\n</taken_up_memories>";

/** The pack's text as the primer prints it: its `taken_up_memories` section without
 *  the rows its `other_namespaces` section printed. Both read the namespaces the user
 *  took up, the second their pins and the first the rows the search finds, so a pin
 *  the search finds is in both. A row is an item (a line that opens with "- " and the
 *  indented lines under it) cited by the section's citation at its place; a hit adds
 *  `#<resource>` for a row read from a source resource, which a pin does not. Any other
 *  line stays: an opening sentence explains labels for the sections after it too. A
 *  section with no line left goes with its tags. The section is found from the end:
 *  every section after it escapes stored text, which cannot write its tag. */
export function primerPackText(result) {
  const rendered = typeof result?.rendered === "string" ? result.rendered : "";
  const pins = result?.section_meta?.other_namespaces?.citations || [];
  const cites = result?.section_meta?.taken_up_memories?.citations || [];
  const pinned = (cite) => pins.some((pin) => cite === pin || String(cite).startsWith(`${pin}#`));
  const start = rendered.lastIndexOf(TAKEN_UP_OPEN);
  if (start < 0 || !cites.some(pinned)) return rendered;
  const body = start + TAKEN_UP_OPEN.length;
  const close = rendered.indexOf(TAKEN_UP_CLOSE, body);
  const end = close < 0 ? rendered.length : close; // the pack's cut can fall inside
  const lines = rendered.slice(body, end).split("\n");
  // Lines that do not line up with the citations name no row.
  if (lines.filter((line) => line.startsWith("- ")).length > cites.length) return rendered;
  let item = -1;
  let dropped = false;
  const kept = lines.filter((line) => {
    if (line.startsWith("- ")) dropped = pinned(cites[++item]);
    else if (!line.startsWith(" ")) dropped = false;
    return !dropped;
  });
  if (kept.length) return `${rendered.slice(0, body)}${kept.join("\n")}${rendered.slice(end)}`;
  const after = close < 0 ? rendered.length : close + TAKEN_UP_CLOSE.length;
  return rendered.slice(0, rendered[start - 1] === "\n" ? start - 1 : start) + rendered.slice(after);
}

/** The line that names the repository's memory tag, or "" without a repository:
 *  hook captures carry the tag, and a fact the model saves about the repository
 *  needs it to be recalled with them. The plugin's own entry (`ownEntry`) gets
 *  one short instruction: the tag the model passes is the one the server adds
 *  to a save on a connection bound to the repository, so the line holds
 *  whether or not this connection is bound. */
export function repoTagLine(repo, { ownEntry = false } = {}) {
  if (!repo || !repo.id) return "";
  const tags = `tags: ["repo:${repo.id}"]`;
  if (ownEntry) return `Save memory about this repository with ${tags}.`;
  return (
    `Repository ${repo.slug} — hook captures carry the tag \`repo:${repo.id}\`; ` +
    `pass ${tags} to loom_search to stay within it. ` +
    `When saving a fact about this repository with loom_memory_set, include ${tags} ` +
    `alongside its other tags. Keep personal facts in your own namespace. Do not add this repository tag to unrelated facts.`
  );
}

/**
 * The SessionStart output, "" when no part has text (as for the plugin's
 * session in an indexed checkout whose connection carries the checkout,
 * with no memory to prime):
 * first-session, server-version and duplicate-mount notices, the checkout's
 * line (its code namespace, then its memory tag), the primer bundle
 * (`bundle`, bundleBlock or unfitBundleLine), the memory primer under a
 * heading when context.pack rendered one, then the task, brief, collections
 * and recording lines, and last the "needs attention" section
 * (lib/attention.mjs). What holds in every session (how to route a lookup,
 * which tool does what) is in the MCP instructions and the tool descriptions,
 * and is not repeated here: the host re-reads this text on every request.
 *
 * The section counts inside `tokenBudget`: with it, a primer over the budget
 * loses whole trailing lines of the pack text, before the recalled-data block
 * wraps it, so the block keeps its closing tag. Nothing else is cut. A primer
 * already over the budget without the section (the pack serves some sections
 * on top of its `token_budget`, and the hook adds its own lines) loses only
 * the section's size: the section never costs the session more of its pack
 * than it adds. A bundle that takes the text past PRIMER_TEXT_MAX characters
 * gives way to BUNDLE_PAST_TEXT_LINE, so the rest of the primer is shown
 * whole; a sentence no longer than that line, which stands in for a bundle,
 * stays.
 */
export function renderPrimer(parts) {
  const text = primerText(parts);
  return text.length > PRIMER_TEXT_MAX && parts.bundle?.length > BUNDLE_PAST_TEXT_LINE.length
    ? primerText({ ...parts, bundle: BUNDLE_PAST_TEXT_LINE })
    : text;
}

function primerText({
  notices = [],
  project,
  repo,
  rendered = "",
  codeBlock = "",
  bundle = "",
  lines = [],
  recordingLine = "",
  ownEntry = false,
  attention = "",
  tokenBudget = Infinity,
}) {
  const code = codeBlock.trim();
  const tag = repoTagLine(repo, { ownEntry });
  // One line for the checkout when its code text is one line under a prefix
  // the server knows as Loom's own words. Beside any other code block, or
  // none, the tag is its own line under such a prefix, so capture never reads
  // it as a fact.
  const checkout =
    code.startsWith("# Loom code index") && !code.includes("\n")
      ? [code, tag].filter(Boolean).join(" ")
      : [code, tag && `# Loom memory primer: ${tag}`].filter(Boolean).join("\n\n");
  const render = (primer, section = attention) => {
    const memory = primer ? `# Loom memory primer — project: ${project}\n\n${recalledDataBlock(primer)}` : "";
    const parts = [...notices, checkout, bundle, memory, ...lines, recordingLine, section].filter(Boolean);
    return parts.length ? `${parts.join("\n\n")}\n` : "";
  };
  const packLines = rendered.trim() ? rendered.trim().split("\n") : [];
  let text = render(packLines.join("\n"));
  const limit = Math.max(tokenBudget, tokensOf(render(packLines.join("\n"), "")));
  while (attention && packLines.length && tokensOf(text) > limit) {
    dropLastLine(packLines);
    text = render(packLines.join("\n"));
  }
  return text;
}

/** Remove the last line of `lines`, then any blank line or heading left at
 *  the end with nothing under it: a markdown heading, or a pack section's
 *  opening tag (`<procedures>`). */
function dropLastLine(lines) {
  lines.pop();
  while (lines.length && (lines.at(-1).trim() === "" || /^(#{1,6}\s|<[a-z_]+>$)/.test(lines.at(-1)))) lines.pop();
}

/** What the SessionStart hook prints: the primer as plain text, or, with a
 *  notice for the person, Claude Code's JSON with the notice as its
 *  systemMessage and the primer as the context it adds. */
export function sessionStartOutput(primer, notice = "") {
  if (!notice) return primer;
  const output = { systemMessage: notice };
  if (primer) output.hookSpecificOutput = { hookEventName: "SessionStart", additionalContext: primer };
  return `${JSON.stringify(output)}\n`;
}

/** What the SessionStart hook prints for a session whose token no header
 *  carries: the refusal line for the person, as Claude Code's systemMessage
 *  where the host shows one (`systemMessage`) and else as the line that makes
 *  the agent say it, then the install-token notice (`notice`) when there is
 *  one. The session's context holds both. */
export function refusedStartOutput(refusal, { notice = "", systemMessage = false } = {}) {
  const said = systemMessage ? refusal : noticeLineOf({ text: refusal });
  return sessionStartOutput(`${[said, notice].filter(Boolean).join("\n\n")}\n`, systemMessage ? refusal : "");
}

// Code-plane orientation. The checkout's repository is resolved by the
// lookup every hook shares (lib/repo-scope.mjs); these render what the
// primer says about it.

/** The primer line when the checkout matched its index
 *  through anything but `origin` (or a repository named by LOOM_CODE_REPO / `code_repo`): a fork
 *  resolved to its upstream, or the `upstream` / another remote matched.
 *  `entry` is the resolver's cache entry, `remotes` `checkoutRemotes()`.
 *  "" for an origin / override match. */
export function matchNoteLine(entry, remotes = []) {
  if (!entry || !entry.indexed) return "";
  const via = String(entry.matchedVia || "");
  if (!via || via === "origin") return "";
  if (via === "configured") {
    return `# Loom code index: the configured code_repo ${entry.repo} → ${entry.namespace}`;
  }
  const mine = (remotes || []).find((r) => r.slug === entry.checkoutSlug);
  const checkout = (mine && mine.name) || entry.checkoutSlug || "this checkout";
  if (via === "fork_of") {
    return `# Loom code index: ${checkout} is a fork of ${entry.repo} → ${entry.namespace}`;
  }
  const remote = via.startsWith("remote:") ? `the ${via.slice(7)} remote` : `the ${via} remote`;
  return `# Loom code index: matched ${remote} ${checkout} → ${entry.namespace}`;
}

/** The primer line when no candidate (nor a fork's upstream) is in an index
 *  the caller reads, as the server answered it: the index that holds a
 *  candidate and why this caller may not read it (`entry.unreadable`, the
 *  lookup's `refusedRow`), else that this server holds none. It states what
 *  is, and asks the reader for nothing. */
export function notIndexedLine(remotes = [], entry = null) {
  const refused = entry?.unreadable;
  if (refused?.repo && refused.namespace) {
    return `# Loom code index: ${refused.repo} is indexed here as ${refused.namespace}, and ${refusalWords(refused)}.\n\n`;
  }
  const names = (remotes || []).map((r) => r.name || r.slug).filter(Boolean);
  const first = names[0] || "this repository";
  const rest = names.length > 1 ? ` (nor ${names.slice(1).join(", ")})` : "";
  return `# Loom code index: ${first}${rest} is not in this Loom's code index.\n\n`;
}

/** Why the caller may not read an index (the lookup's `refusedRow`), as the
 *  server answered it: the token does not name the namespace, the principal
 *  is not a reader (with how the namespace is joined, or that a request is
 *  pending), or the index is closed to it or the listing could not read the
 *  grants (no reason). A delegated token is refused by
 *  the grants of the account that created it, so its line names that account
 *  and none of the token's own standing, which is not what the server
 *  refused it by. */
export function refusalWords(refused) {
  if (refused.reason === "token_scope") return "this session's token does not name that namespace";
  if (refused.reason !== "not_member") return "this session's principal may not read it";
  const who = refused.delegated ? "the account that created this session's token" : "this session's principal";
  const how =
    refused.standing === "pending" && !refused.delegated
      ? "a request to join is pending"
      : refused.joinPolicy === "open"
        ? "the namespace is open to join"
        : refused.joinPolicy === "closed"
          ? "the namespace is closed: a maintainer adds readers"
          : "a maintainer approves readers";
  return `${who} is not a reader of it (${how})`;
}

/** How far an index that is being built has come: its stage, and the share
 *  of its chunks embedded while some are not. "" when the entry says neither. */
export function stageWords(entry) {
  const embedded = entry.coverage < 1 ? `${Math.floor(entry.coverage * 100)}% of its chunks embedded` : "";
  return [entry.stage && `stage ${entry.stage}`, embedded].filter(Boolean).join(", ");
}

/** The primer line for an index the caller reads that is not ready
 *  (`indexStanding`): still being built, or stopped on an error. "" for a
 *  ready one. */
export function buildingLine(entry) {
  const standing = entry?.indexed ? indexStanding(entry) : "ready";
  if (standing === "ready") return "";
  const repo = entry.repo || entry.namespace;
  if (standing === "error") {
    return `# Loom code index: the first index of ${repo} stopped on an error, so searches of it are incomplete.`;
  }
  const where = stageWords(entry);
  return `# Loom code index: ${repo} is still being indexed${where ? ` (${where})` : ""}, so searches of it are incomplete.`;
}

/** Whether the session's MCP entry is the Claude Code plugin's own, which
 *  Claude Code marks by running the plugin's hooks with CLAUDE_PLUGIN_ROOT.
 *  That entry's helper binds loom_code_* calls to the checkout's repository
 *  when the checkout resolved to an indexed one. Any
 *  other wiring (Codex, whose hooks name their client, or a hand-wired client)
 *  mounts an entry these hooks cannot read, so its primer says all of it. */
export function ownsMcpEntry(env = process.env, client = hookClient(process.argv, env)) {
  return Boolean(env.CLAUDE_PLUGIN_ROOT) && client === "claude-code";
}

// The plugin's entry binds a connection to the checkout's repository with a
// header its helper sends (bin/loom-mcp-headers.mjs): the server then applies
// the namespace to every loom_code_* call that names none and adds the
// repository's tag to a save. A session on such a connection is told neither.
// The hook cannot see the connection: the helper notes what it sent under
// the session's receipt (`projectReceiptKey`, `headerCarries`), and without
// that note the session is told both.

/** Whether this event's connection may carry the checkout's header, so that
 *  the helper's note is worth reading: the plugin's own entry, the header not
 *  switched off, and an event the client starts the helper at (a new or
 *  resumed process; a cleared or compacted session keeps the connection it
 *  has, whatever that carries). */
export function headerMay(payload, env = process.env) {
  return (
    (payload.source === "startup" || payload.source === "resume") &&
    ownsMcpEntry(env) &&
    envSwitch("LOOM_MCP_CODE_SCOPE", true, env)
  );
}

/** Whether the owned endpoint explicitly selects the plugin profile and a known
 *  coding roster. Its one caller runs only with the code plane on. */
export function instructionsRouteCode(endpoint) {
  return endpoint?.schemaProfile === "plugin" && Boolean(endpoint.toolset?.split("+").includes("coding"));
}

/** One line for the primer naming the code namespace every loom_code_* call
 *  from this checkout must carry. Without it the server
 *  answers from the deployment's default repository — the public index —
 *  which is wrong in every other checkout and silently so. "" when the
 *  checkout matched no readable repository. */
export function codeScopeLine(hit, { ownEntry = false } = {}) {
  if (!hit || !hit.org || !hit.namespace) return "";
  // The plugin's own entry sends the namespace in a header: the line is for
  // the session whose header lookup missed its bound.
  if (ownEntry) {
    const repo = hit.repo ? `${hit.repo}${hit.branch ? ` @ ${hit.branch}` : ""}` : "this checkout";
    return `# Loom code index: ${repo}; pass namespace "${hit.namespace}" on loom_code_* calls.`;
  }
  const where = hit.repo ? ` (${hit.repo}${hit.branch ? ` @ ${hit.branch}` : ""})` : "";
  return (
    `Code index scope${where}: pass namespace: "${hit.namespace}" on EVERY loom_code_* call ` +
    `from this checkout. MCP infers org "${hit.org}" from the token; HTTP/SDK callers also pass org. ` +
    `Without the namespace the server answers from its default repository, not this one.`
  );
}

/** The `code.index_status` body: the matched repository's namespace, or `{}`
 *  — the deployment default — when nothing matched. */
export function indexStatusBody(hit) {
  return hit && hit.org && hit.namespace ? { org: hit.org, namespace: hit.namespace } : {};
}

/** The session primer's code block in local-first mode: no repo map, no
 *  arbitration towards the index — the working tree is what this user wants
 *  searched, the guard stands down whatever the commits, and the index is named
 *  only for what it is. */
export function localFirstBlock(asOf, scopeLine = "") {
  const a = String(asOf || "").slice(0, 9) || "unknown";
  return (
    (scopeLine ? `${scopeLine}\n\n` : "") +
    "# Loom code index: LOCAL-FIRST mode (LOOM_CODE_LOCAL_FIRST=on).\n" +
    "- Search the working tree with grep/Read; the code guard stands down.\n" +
    `- loom_code_symbol / loom_code_callers / loom_code_search describe the indexed commit (${a}), not this tree; ` +
    "use them only when asked about upstream, and say which commit they describe.\n"
  );
}

/** The one sentence the Claude Code plugin's primer adds about an index whose mirror has
 *  not been fetched for `code_fetch_stale_after_seconds`
 *  (`status.fetch_overdue`), "" for a fresh one. Information, as in
 *  `codeArbitration`: it names the fetch time and does not send the model to
 *  grep; the code hook already runs every file changed since the indexed commit. */
export function staleMirrorLine(status) {
  if (!status || status.fetch_overdue !== true) return "";
  return (
    `Its mirror was last fetched at ${fetchedAt(status)}, so commits since then are not in the index: ` +
    "name the indexed commit when you report from it. The code hook answers only for files unchanged since that commit."
  );
}

function fetchedAt(status) {
  return (
    String(status.clone_fetched_at || "")
      .replace(/\.\d+/, "")
      .replace("+00:00", "Z") || "an unknown time"
  );
}

// The taught arbitration, for a session whose startup instructions do not
// carry the routing: a wiring whose MCP entry this plugin does not mount
// (Codex, a hand-wired client), and the plugin's own entry on a toolset
// without a `coding` part (`instructionsRouteCode`). Injected only when the
// repo is actually indexed so it never confuses sessions on other projects.
const CODE_ARBITRATION =
  "# Loom code index: this repository is indexed (per-merge fresh).\n" +
  "- Use Loom first when indexed evidence is needed: loom_code_symbol for definitions, " +
  "loom_code_callers for callers, loom_code_search for concepts, loom_code_grep for exact text or errors, " +
  "loom_code_impact for a change's effects.\n" +
  "- Beyond lookups: loom_code_rename_plan plans a rename (apply it by running its `patch_command`), " +
  "loom_code_read with `prefix` reads a directory within a token budget, and code.diagram (through loom_op) " +
  "draws calls, a change or modules as Mermaid: paste its `mermaid` unchanged.\n" +
  "- If the needed tool is deferred, discover it with the client's tool search (ToolSearch in Claude Code). " +
  "A definition does not supply its callers; retrieve the missing evidence for the question.\n" +
  "- If a hook already supplied the answer, use it; do not repeat the lookup. Read only a returned span " +
  "to verify it. Skip retrieval for self-contained tasks.\n" +
  "- Explicit local-tool requests, uncommitted changes and unindexed files: use local grep/Read. " +
  "A code question quoting an identifier or error is still a code investigation. If Loom is " +
  "unavailable or abstains, use a targeted local lookup and name the limitation.\n" +
  "- The code hook answers a read or search only for files unchanged since the indexed commit; files this " +
  "checkout changed run locally. For unchanged files, report the index's path:line.\n";

/** The arbitration block for this session. When the entry's
 *  mirror has not been fetched for `code_fetch_stale_after_seconds`
 *  (`status.fetch_overdue`), the header and the last rule say
 *  so — as information: the index still answers, and the
 *  shunt does not stand down for it, so the rule names the fetch time
 *  instead of sending the model to grep. */
export function codeArbitration(status) {
  if (!status || status.fetch_overdue !== true) return CODE_ARBITRATION;
  const when = fetchedAt(status);
  return CODE_ARBITRATION.replace(
    "# Loom code index: this repository is indexed (per-merge fresh).\n",
    `# Loom code index: this repository is indexed, but its mirror was last fetched at ${when} — ` +
      "commits since then are not in the index.\n",
  ).replace(
    /- The code hook answers a read or search only for files unchanged since the indexed commit;[^\n]*\n/,
    `- The index holds the code as of that fetch (${when}); its lag reads 0 only because nothing ` +
      "fetched. The code hook answers only for files unchanged since that commit; for those, report the " +
      "index's path:line and name its commit.\n",
  );
}

// The most repository groups the primer names; the rest are counted.
const GROUPS_NAMED = 3;

/** The primer's line naming the repository groups that hold the checkout's
 *  repository (`code.index_status` `groups`, in name order), at most
 *  GROUPS_NAMED then how many more; "" for none, as from a server that names
 *  none. */
export function groupsLine(status) {
  const groups = Array.isArray(status?.groups) ? status.groups.filter((g) => typeof g === "string" && g) : [];
  if (!groups.length) return "";
  const more = groups.length > GROUPS_NAMED ? ` and ${groups.length - GROUPS_NAMED} more` : "";
  return (
    `Repository groups: ${groups.slice(0, GROUPS_NAMED).join(", ")}${more}. Pass repo_group to code.search, ` +
    "code.callers or code.impact to look across a group's repositories."
  );
}

// --- the primer bundle -----------------------------------------------------------------
// The repository's indexed files, read as one `code.read` bundle, when they fit
// a token budget the developer set; files the checkout changed are left out.

// Not a setting: Claude Code shows a hook's text whole up to 10,000 characters
// and a longer one only as a saved file and its first 2,000 (bench/agent_arms.py
// HOOK_PREVIEW_CHARS); Codex spills hook text over 2,500 tokens, about as long,
// to a file. The primer holds its bundle only within it (renderPrimer).
export const PRIMER_TEXT_MAX = 10_000;

// Where the agent reads the files a primer bundle does not hold.
const READ_THEM = 'loom_code_read with prefix="" reads them.';

/** The sentence in place of a bundle that would take the primer past
 *  PRIMER_TEXT_MAX. */
export const BUNDLE_PAST_TEXT_LINE =
  "# Loom code bundle: the repository's files are more than session start can carry; " + READ_THEM;

/** The bundle's budget: code.read's least, and at most PRIMER_TEXT_MAX / 4, past
 *  which a bundle, at code.read's 4 characters a token for source, is longer
 *  than the primer can be on its own. */
export const PRIMER_BUNDLE_MIN = 500;
export const PRIMER_BUNDLE_MAX = 2_500;

/** The primer bundle's token budget: LOOM_CODE_PRIMER_BUNDLE, or, unset or
 *  not a number, the plugin's `code_primer_bundle` (`defaults`, the Codex
 *  plugin's plugin-defaults.json); a value that is 0 or less once rounded,
 *  or no number in either place, turns the bundle off, and any other value
 *  is held to PRIMER_BUNDLE_MIN..PRIMER_BUNDLE_MAX. */
export function primerBundleBudget(env = process.env, defaults = pluginDefaults()) {
  const n = Math.round(envNumber("LOOM_CODE_PRIMER_BUNDLE", Number(defaults.code_primer_bundle) || 0, { env }));
  return n > 0 ? Math.min(PRIMER_BUNDLE_MAX, Math.max(PRIMER_BUNDLE_MIN, n)) : 0;
}

/** The primer's sentence for a repository whose `code.read` count does not
 *  fit (`counts`, its `fits` false): the over-budget sentence when its
 *  `total_tokens` is over its `budget`, else that a bundle cannot hold every
 *  file whole (a file it does not read whole, such as a notebook, or no room
 *  left for the bundle's own fields). No longer than BUNDLE_PAST_TEXT_LINE,
 *  so renderPrimer keeps it. */
export function unfitBundleLine(counts) {
  const total = Number(counts.total_tokens) || 0;
  return total > Number(counts.budget)
    ? `# Loom code bundle: the repository is over the primer bundle budget (${total.toLocaleString("en-US")} tokens).`
    : `# Loom code bundle: a bundle cannot hold every file of the repository whole; ${READ_THEM}`;
}

/** The primer's text of a `code.read` bundle: its summary, the files the
 *  checkout changed (`changed`, a Set of repository paths) named on one line
 *  to read locally and left out, then one recalled-data block of each other
 *  file under a `==> path <==` line (an outline says so): a file's text is
 *  data, never the hook's own words. "" for no bundle. */
export function bundleBlock(bundle, changed) {
  if (!bundle || !Array.isArray(bundle.files)) return "";
  const files = bundle.files.filter((f) => f && typeof f.path === "string" && typeof f.text === "string");
  const local = files.filter((f) => changed.has(f.path)).map((f) => f.path);
  const blocks = files
    .filter((f) => !changed.has(f.path))
    .map((f) => `==> ${f.path}${f.mode === "outline" ? " (outline)" : ""} <==\n${f.text.replace(/\n$/, "")}`);
  return [
    `# Loom code bundle: ${String(bundle.summary || "").trim()}`,
    local.length ? `read locally: ${local.join(", ")}` : "",
    blocks.length ? recalledDataBlock(blocks.join("\n"), { shared: false }) : "",
  ]
    .filter(Boolean)
    .join("\n");
}

// --- the code hook's notices --------------------------------------------------------

/** Once per indexed repository (its org and namespace), while LOOM_SHUNT_REPORT
 *  is on: what the code hook records of the session, who can see it, and the
 *  two switches. null without a namespace or with recording off. */
export function codeRecordingNotice(entry, env = process.env) {
  if (!entry?.namespace || !envSwitch("LOOM_SHUNT_REPORT", true, env)) return null;
  const repo = entry.repo || entry.namespace;
  return {
    priority: 1,
    key: `code-recording|${entry.org || ""}/${entry.namespace}`,
    once: true,
    version: 1,
    text:
      "Loom records this session's code lookups and the paths and line ranges of the local reads and " +
      `searches its code hook checks, never file contents. The maintainers of ${repo} can see them. ` +
      "LOOM_SHUNT_REPORT=off stops recording local reads and stops tying the agent's code tool calls to " +
      "this session; LOOM_CODE_SHUNT=off only stops the hook from answering.",
  };
}

/** Why the code hook answers nothing in the checkout at `root`, by its local
 *  state (lib/code-policy.mjs localChanges): the server does not hold the
 *  base commit, the server is older than the plugin, or more files differ
 *  from the indexed commit than git lists here (LOCAL_DIFF_CAP, cause
 *  local_diff) or code.changed_paths lists (CHANGED_PATHS_CAP, cause capped).
 *  At most once a day per checkout, sooner when the cause changes; null for
 *  any other state, a passing failure among them. */
export function codeBaseNotice(root, state) {
  if (!root || !state) return null;
  const lead = "The Loom code hook answers nothing in this checkout: ";
  const base = String(state.base || state.head || "").slice(0, 7);
  const cap = { local_diff: LOCAL_DIFF_CAP, capped: CHANGED_PATHS_CAP }[state.cause];
  let text = "";
  if (state.mode === "capped" && cap) {
    const files = Number(cap).toLocaleString("en-US");
    text = `${lead}more than ${files} files differ between this checkout and the indexed commit ${String(state.asOf).slice(0, 7)}.`;
  } else if (state.mode === "unknown" && state.cause === "base_unknown") {
    text = `${lead}the server does not hold its base commit ${base}. Push or pull, then the index can answer.`;
  } else if (state.mode === "unknown" && state.cause === "old_server") {
    text = `${lead}the Loom server is older than this plugin; the code hook starts answering once the server is upgraded.`;
  }
  if (!text) return null;
  const checkout = createHash("sha1").update(String(root)).digest("hex").slice(0, 12);
  return { priority: 3, key: `code-base-unknown:${checkout}`, text, state: { cause: state.cause } };
}
