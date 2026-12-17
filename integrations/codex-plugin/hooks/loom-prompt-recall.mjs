#!/usr/bin/env node
// loom-prompt-recall — UserPromptSubmit.
//
// One bounded context.pack(mode=task) restricted to the planes a prompt can
// use mid-session — memories, decisions, procedures — with the prompt as the
// query. Injects the records the session has not seen (each plane's under its
// tag; memories that answer alone under none): the home namespace's only when
// memory is not abstaining and its retrieval_confidence clears the bar, the
// rows of the namespaces the user took up after them, on the server's own
// verdict for each namespace (lib/prompt-recall.mjs). Whole
// records (one is cut, at a sentence and with its key, only when it is the one
// record there is to give), and none that states code as it was before a
// change the checkout's HEAD already holds. A record linked to a file of the
// checkout that the prompt does not name is one line, its key and that file:
// loom-file-context adds the record at a read of the file (lib/prompt-recall.mjs).
// A prompt that asks about past sessions ("why did we", "last time": a history
// cue) also asks for the past-session turns that hold its words, on at most
// three prompts a session, the first included; they follow the memories.
//
//   LOOM_PROMPT_RECALL=first           (default) one attempt, on the first qualifying prompt;
//                                      a later prompt with a history cue asks for turns alone
//   LOOM_PROMPT_RECALL=on|off          every qualifying prompt | never
//                                      (the install option `prompt_recall` does the same;
//                                      true, yes and 1 read as on, any other value as off)
//   LOOM_PROMPT_CONTEXT=off            never, whatever the mode above (the install
//                                      option `prompt_context`)
//   LOOM_PROMPT_RECALL_MIN_CONF=0.5    skip the home namespace's records below this
//                                      retrieval_confidence
//   LOOM_PROMPT_RECALL_TOP_K=3         hits per plane
//   LOOM_PROMPT_RECALL_BUDGET=600      context.pack token_budget
//   LOOM_PROMPT_RECALL_MAX_CHARS=1600  injected text cap; a record that does not fit is left
//                                      out, and the first is cut to the cap, at a sentence,
//                                      when none fits

import fs from "node:fs";
import path from "node:path";
import { hookClient } from "../lib/hook-client.mjs";
import {
  envNumber,
  envSwitch,
  gitToplevel,
  pathUnder,
  planeEnabled,
  postBounded,
  promptRecallMode,
  readStdinJson,
  repoHeader,
  requestTimeoutMs,
  resolveScope,
  resolveServerUrl,
  resolveToken,
  runHookMain,
  scheduleExit,
} from "../lib/loom-client.mjs";
import { holdPromptRecords } from "../lib/file-context.mjs";
import {
  codeLookup,
  historyCue,
  historyQuery,
  memoryRequested,
  pickAsked,
  searchQuery,
  shouldRecall,
} from "../lib/prompt-pack.mjs";
import {
  acceptedSections,
  DEFAULT_MAX_CHARS,
  heldCommits,
  leftToFileHook,
  MEMORY_SECTIONS,
  RECALL_SECTIONS,
  recallBody,
  recallPayload,
  renderRecall,
} from "../lib/prompt-recall.mjs";
import { readCache } from "../lib/repo-due.mjs";
import { noRecallNow, offView, stripSwitch } from "../lib/session-switches.mjs";
import { readCursor, readJsonFile, sessionStatePath, writeCursor, writeJsonFile } from "../lib/tmp-state.mjs";

// "first" recalls once, when the task is stated, and leaves later lookups to
// the model: one bounded call per session.
const MODE = promptRecallMode();
const ENABLED = planeEnabled("memory") && MODE !== "off";
// loom-file-context's own switch: off, no read of a file adds a record.
const FILE_HOOK = envSwitch("LOOM_FILE_CONTEXT", true);
const MIN_CONF = envNumber("LOOM_PROMPT_RECALL_MIN_CONF", 0.5, { min: 0, max: 1 });
const TOP_K = Math.round(envNumber("LOOM_PROMPT_RECALL_TOP_K", 3, { min: 1, max: 5 }));
const BUDGET = Math.round(envNumber("LOOM_PROMPT_RECALL_BUDGET", 600, { min: 200, max: 2000 }));
const MAX_CHARS = Math.round(envNumber("LOOM_PROMPT_RECALL_MAX_CHARS", DEFAULT_MAX_CHARS, { min: 200 }));

// context.pack's `deadline_ms` takes no more than a minute.
const MAX_DEADLINE_MS = 60000;

// The most prompts of a session that ask for past-session turns.
const HISTORY_PASSES = 3;

const firstMarkerPath = (sessionId) => sessionStatePath("prompt-recall-first", sessionId, { ext: "" });
// How many prompts of the session have asked for past-session turns.
const historyCountPath = (sessionId) => sessionStatePath("prompt-recall-history", sessionId, { ext: "" });

/** Whether `rel` is a file of the checkout at `root`, as the file hook reads one. */
function checkoutFile(root, rel) {
  const abs = path.resolve(root, rel);
  try {
    return fs.statSync(abs).isFile() && pathUnder(root, abs) !== null;
  } catch {
    return false;
  }
}

/** `defer` for renderRecall: for each record of the pack that the file hook
 *  adds at a read of its file, that file, so the prompt gets its key and the
 *  file and not the whole record on likeness alone (leftToFileHook). None
 *  where no file hook follows, for a prompt that asks memory, and outside a
 *  checkout of a repository this Loom indexes: memory.for_file follows a
 *  record's links only into the code namespace of the repository its request
 *  names, the checkout's own (the shared repository entry's primary
 *  namespace, read from the cache as the file hook reads it), so a place in
 *  another code namespace is no file of this checkout. git and the cache are
 *  asked only when the pack lists a place in code. */
function fileHookDefers(res, prompt, cwd, scope, asksMemory) {
  const places = res.section_meta?.memories?.code_places;
  if (!FILE_HOOK || asksMemory || !scope.repo || !places || !Object.keys(places).length) return undefined;
  const root = gitToplevel(cwd);
  const entry = root ? readCache(root) : null;
  const sameOrg = !entry?.org || entry.org === scope.org;
  const codeNamespace = entry?.indexed && sameOrg ? String(entry.primaryNamespace || "") : "";
  if (!codeNamespace) return undefined;
  const isFile = (place) => place.code_namespace === codeNamespace && checkoutFile(root, String(place.path));
  return (cite) => leftToFileHook(places[cite], prompt, isFile);
}

/** The keys of the repository's rows that this prompt's session has in the
 *  plugin's own lines (hooks/loom-prompt-rows.mjs), under that hook's conditions:
 *  a bug report of a Claude Code session with an id, in a checkout whose
 *  repository has an id, with the test report on; the test cost row where the
 *  session has the report, the command conventions row and the command cost
 *  row where the session is told them (`conventionsOn`). The rows are
 *  memories of the namespace the recall searches and match every prompt
 *  about the repository: the pack is asked to leave them out
 *  (`exclude_keys`), so its hits are the next ones. A row that gives no line
 *  (lib/test-cost.mjs, lib/command-flags.mjs, lib/command-cost.mjs) is left
 *  out too.
 *  The rows' libraries are loaded only for a bug report of Claude Code. */
async function rowsInOwnLines(sessionId, prompt, token, cwd, scope) {
  if (hookClient() !== "claude-code" || !sessionId || !scope.repo?.id) return [];
  if (!pickAsked(codeLookup(prompt, token), token) || !gitToplevel(cwd)) return [];
  const [{ conventionsOn, seenReport, testReportOn }, { costKey }, { flagsKey }, { commandsKey }] = await Promise.all([
    import("../lib/test-report.mjs"),
    import("../lib/test-cost.mjs"),
    import("../lib/command-flags.mjs"),
    import("../lib/command-cost.mjs"),
  ]);
  if (!testReportOn()) return [];
  const told = conventionsOn();
  return [seenReport(sessionId) && costKey(scope), told && flagsKey(scope), told && commandsKey(scope)].filter(Boolean);
}

export function firstPromptDone(sessionId) {
  return fs.existsSync(firstMarkerPath(sessionId));
}

export function markFirstPromptDone(sessionId) {
  writeCursor(firstMarkerPath(sessionId), Date.now());
}

function historyPassesLeft(sessionId) {
  return HISTORY_PASSES - readCursor(historyCountPath(sessionId));
}

function markHistoryPass(sessionId) {
  const file = historyCountPath(sessionId);
  writeCursor(file, readCursor(file) + 1);
}

/** The pack sections a prompt asks for. `firstDone` is set under `first` only, where a
 *  prompt after the first gets here only with a history pass, and asks for the turns
 *  alone: its memory recall was the first prompt's. */
function sectionsFor(historyPass, firstDone) {
  if (firstDone) return ["conversations"];
  return historyPass ? RECALL_SECTIONS : MEMORY_SECTIONS;
}

async function main() {
  if (!ENABLED) {
    scheduleExit(0);
    return;
  }
  const token = resolveToken();
  if (!token) {
    scheduleExit(0);
    return;
  }
  const payload = await readStdinJson();
  // Off the record or under `loom: no-recall`: no request, and a first
  // prompt's recall is not spent.
  const view = offView(payload);
  if (view.off || noRecallNow(payload, view, "UserPromptSubmit")) {
    scheduleExit(0);
    return;
  }
  // Under Codex and the generic wiring the payload still holds the switch line.
  const prompt = stripSwitch(String(payload.prompt || ""));
  // A prompt that names a definition is the code index's to answer, where the code
  // plane runs: by the pointers when they are on, else by the agent's own lookup.
  const lookup = MODE === "first" && planeEnabled("code") ? codeLookup(prompt, token) : null;
  // A question about past sessions asks memory here: it qualifies for recall, and its
  // file-linked records come whole (fileHookDefers). memoryRequested leaves it out, so
  // it keeps its code pointers.
  const asksMemory =
    historyCue(prompt) ||
    memoryRequested(prompt) ||
    /\b(?:remember|recall|memory|memories|decisions?|conventions?|lessons?|preferences?|constraints?)\b/i.test(
      searchQuery(prompt),
    );
  const namedCodeOnly = lookup?.name && !asksMemory;
  if (!shouldRecall(prompt, asksMemory) || namedCodeOnly) {
    scheduleExit(0);
    return;
  }
  // A prompt with a history cue asks for past-session turns, on at most
  // HISTORY_PASSES prompts a session, searched without the cue phrases, which say
  // when, not what. A prompt without a cue never does, nor one of cue phrases alone
  // (cueQuery ""), which leaves no word to search the turns for.
  const cueQuery = historyCue(prompt) ? historyQuery(prompt) : "";
  const historyPass = cueQuery !== "" && historyPassesLeft(payload.session_id) > 0;
  const firstDone = MODE === "first" && firstPromptDone(payload.session_id);
  if (firstDone && !historyPass) {
    scheduleExit(0);
    return;
  }
  const sections = sectionsFor(historyPass, firstDone);
  if (MODE === "first" && !firstDone) markFirstPromptDone(payload.session_id);
  if (historyPass) markHistoryPass(payload.session_id);

  const cwd = payload.cwd || process.cwd();
  const scope = resolveScope(cwd);
  const excludeKeys = await rowsInOwnLines(payload.session_id, prompt, token, cwd, scope);
  // One number for both ends: the hook stops waiting at `bound`, and the server
  // answers with the sections that finished by three quarters of it (`deadline_ms`).
  const bound = Math.min(MAX_DEADLINE_MS, Math.max(1, Math.round(requestTimeoutMs())));
  const res = await postBounded(
    "context.pack",
    recallBody(scope, payload, prompt, {
      budget: BUDGET,
      topK: TOP_K,
      deadlineMs: bound,
      excludeKeys,
      sections,
      historyCue: historyPass,
      query: historyPass ? cueQuery : prompt,
    }),
    // The server leaves out what the checkout's instruction file already says.
    { token, serverUrl: resolveServerUrl(), timeoutMs: bound, headers: repoHeader(scope) },
  );
  const accepted = acceptedSections(res, MIN_CONF);
  if (!accepted.size) {
    scheduleExit(0);
    return;
  }

  const sp = sessionStatePath("prompt-recall", payload.session_id);
  // The commits the pack lists that HEAD has, asked of git together and beside
  // the event's other scripts: the prompt waits a second for them at most.
  const held = await heldCommits(res, cwd);
  const holds = (commit) => held.has(commit);
  const defer = fileHookDefers(res, prompt, cwd, scope, asksMemory);
  const {
    text,
    seen: nextSeen,
    whole,
  } = renderRecall(res, readJsonFile(sp, []), {
    cap: 3,
    maxChars: MAX_CHARS,
    holds,
    defer,
    accepted,
  });
  writeJsonFile(sp, nextSeen);
  // A record given whole here is not printed again at a read of its file.
  if (FILE_HOOK) holdPromptRecords(payload.session_id, whole);
  scheduleExit(0);
  return text ? recallPayload(text) : undefined;
}

if (process.env.LOOM_HOOK_NO_MAIN !== "1") runHookMain(main);
