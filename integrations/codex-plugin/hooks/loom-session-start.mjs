#!/usr/bin/env node
// SessionStart primer: one token-budgeted context block per session,
// printed to stdout, which the host injects as context. Never per turn.
//
// The block is `context.pack` (a curated, sectioned primer: the working-memory
// note, profile, the session's memory stack, recent runs, and the memories,
// decisions and procedures a search for the project finds; a new conversation
// whose prompt recall is ahead gets the pinned and newest memories instead,
// listed with no search: `recallFollows` in lib/session-start.mjs), plus the
// checkout's
// line (its code namespace and memory tag), the task inbox line, the recording
// line where the toolset lists the conversation tools, the switches line where
// the client applies them, the line that an answered AskUserQuestion is
// recorded where that capture runs (lib/asked-decisions.mjs), first-session notices,
// and last the "needs attention" section with at most one notice for the
// person (lib/attention.mjs), among them the agents' questions that wait for
// the person, which the task inbox read counts (lib/task-inbox.mjs), the
// once notice that answers given in a session become team decisions
// (lib/asked-decisions.mjs), and the workstream saved from this branch, or the
// one a resumed session continues (lib/workstream-start.mjs). Each part is one
// plane's (`planeEnabled`): the code
// namespace and the repo map are code, every other part memory, so an install
// in one mode asks for and prints that plane's parts alone; the health probe
// and the notices run in every mode. Where the code plane runs, a checkout
// with no index is told why none was looked up, and an indexed one is told
// its namespace and tag unless the MCP connection carries them (`headerMay`
// in lib/session-start.mjs): the plugin's session in an indexed checkout,
// with no memory to prime, prints nothing. The code block also names the
// repository groups that hold the repository and, with a primer bundle
// budget set (LOOM_CODE_PRIMER_BUNDLE), holds the repository's indexed files
// when they fit it and the primer stays within what the client shows whole,
// less the files the checkout changed. With
// `record_sessions` on, the hook also turns recording on in an own namespace
// whose switch nobody ever set (`recordOnce`).
// Before any of it the hook saves the token
// it was given for the MCP header helper (lib/plugin-options.mjs) and, with no
// credential at all, signs the machine up (lib/first-session.mjs).
//
// First of all it resolves the session's record (lib/session-lineage.mjs): a
// fork or a `/clear` of a session off the record stays off, and a session
// that is off starts with no request at all: after the local setup, its
// "needs attention" line and notice are printed locally.
//
// A hung server degrades to no primer; the unref'd exit timer bounds the
// rest. LOOM_INJECT_CONTEXT=false turns the primer off; the run flags of the
// health answer are still kept, since the run ledger runs without it.

import { hookClient } from "../lib/hook-client.mjs";
import {
  checkoutDir,
  claudeEntryInUse,
  envNumber,
  envSwitch,
  git,
  gitToplevel,
  planeEnabled,
  postBounded,
  probeHealth,
  promptPointersSetting,
  readStdinJson,
  recordRoundTrip,
  recordSessions,
  repoHeader,
  requestTimeoutMs,
  resolveScope,
  resolveServerUrl,
  runHookMain,
  scheduleExit,
  tokenId,
  tokenLookup,
  tokenRefusal,
} from "../lib/loom-client.mjs";
import {
  clientProcess,
  hostContext,
  projectReceiptKey,
  publishProject,
  removeExitedProjects,
} from "../lib/mcp-project.mjs";
import { sweepDurable } from "../lib/durable-state.mjs";
import { armSendGate } from "../lib/off-record-gate.mjs";
import { startSession } from "../lib/session-lineage.mjs";
import { recordRoot } from "../lib/main-root.mjs";
import { NO_NATIVE, nativeAttention } from "../lib/native-memory.mjs";
import { START_LOST_NOTICE, SWITCHES_LINE, SWITCHES_NOTICE, offStartAnswer } from "../lib/session-switches.mjs";
import { claudeEndpoint } from "../lib/mcp-endpoint.mjs";
import { ensureCredential, renderFirstSessionNotice } from "../lib/first-session.mjs";
import { duplicateNotice } from "../lib/mcp-duplicate.mjs";
import { localFirstOn } from "../lib/code-shunt.mjs";
import { promptHookWired, runLedgerEnabled, sessionRunId } from "../lib/run-hook.mjs";
import { writeRunFlags } from "../lib/run-flags.mjs";
import { presenceNotice } from "../lib/run-presence.mjs";
import { askedDecisionsLine, askedDecisionsNotice } from "../lib/asked-decisions.mjs";
import { codexRunLine } from "../lib/run-progress.mjs";
import { readCache } from "../lib/repo-due.mjs";
import { startStoreWrites } from "../lib/store-writes.mjs";
import { serverVersionLine } from "../lib/server-version.mjs";
import {
  bookmarkBranch,
  buildingLine,
  bundleBlock,
  codeArbitration,
  codeBaseNotice,
  codeRecordingNotice,
  codeScopeLine,
  groupsLine,
  headerMay,
  indexStatusBody,
  instructionsRouteCode,
  localFirstBlock,
  renderPrimer,
  matchNoteLine,
  notIndexedLine,
  opensConversation,
  ownsMcpEntry,
  primerBundleBudget,
  primerPackText,
  recallFollows,
  refusedStartOutput,
  scopedEndedAnswered,
  scopedEndedSince,
  sessionStartOutput,
  staleMirrorLine,
  startPackBody,
  unfitBundleLine,
} from "../lib/session-start.mjs";
import { awaitHeaderCarries, checkoutRemotes, lookupIndexedRepo, writeCache } from "../lib/repo-scope.mjs";
import { promptsGetPointers, setupNotice } from "../lib/agent-instructions.mjs";
import {
  namespaceNotices,
  namespaceStateFrom,
  readNamespaceState,
  readRecording,
  recordingPrimerLine,
  recordingStopLine,
  writeRecording,
} from "../lib/recording.mjs";
import {
  compose,
  conflictsAttention,
  dueNotice,
  endedScopeAttention,
  resetShown,
  serverGaps,
} from "../lib/attention.mjs";
import { outOfDateItems, outOfDateShown } from "../lib/out-of-date.mjs";
import { captureReviewItems, captureReviewShown, entryKey, interactive } from "../lib/capture-review.mjs";
import { teamRulesLine, teamRulesNamespace } from "../lib/file-context.mjs";
import { userCorrectionsAttention, userCorrectionsReply } from "../lib/user-corrections.mjs";
import {
  applyPluginOptions,
  endpointModeNotice,
  helperEnvHidden,
  installTokenNotice,
  projectContextOn,
  saveInstall,
} from "../lib/plugin-options.mjs";
import {
  cacheIsFresh,
  countsBody,
  questionsNotice,
  questionsWaiting,
  renderTaskLine,
  summarizeCounts,
} from "../lib/task-inbox.mjs";
import { listBody, listsCollections, renderCollectionsLine } from "../lib/collections-line.mjs";
import { briefPrimerEnabled, primerLine } from "../lib/session-brief.mjs";
import { startFlags } from "../lib/command-flags.mjs";
import { exportRunId } from "../lib/session-env.mjs";
import { startReport } from "../lib/test-report.mjs";
import { readJsonFile, sweepStaleStateFiles, tmpStatePath, writeJsonFile } from "../lib/tmp-state.mjs";
import {
  instructionsOfferProvider,
  noteOfferPrinted,
  offerYields,
  syncFromDefaultBranch,
} from "../lib/instructions.mjs";
import { workPointerProvider, workStartNotice } from "../lib/workstream-start.mjs";

/** Where another plane adds items to the "needs attention" section: each
 *  provider is `async ({ scope, token, serverUrl, root, client, payload,
 *  namespaceState }) => AttentionItem[]` (lib/attention.mjs), checks its own
 *  plane, reads through postBounded or local state, and runs beside the
 *  primer's other reads; a failure counts as no item. `root` is the
 *  checkout's root ("" outside one, without a remote or with the memory plane
 *  off), `client` the coding agent, `payload` the hook's, `namespaceState`
 *  the promise of this start's `namespaceState` (null without the memory
 *  plane). */
const attentionProviders = [instructionsOfferProvider, captureReviewItems, workPointerProvider];

async function main() {
  const payload = await readStdinJson();
  // First, for the headers helper waiting on it (for its code scope or its
  // repository header), and for a `/clear`'s next start, which reads the
  // session it cleared from it before it is rewritten: every client's.
  const proc = clientProcess();
  const priorHost = payload.source === "clear" ? hostContext(proc)?.session || "" : "";
  const published = proc ? publishProject(payload, { client: proc }) : null;
  // An invalid endpoint has no plane.
  const project = projectContextOn() ? published : null;
  // Every start cleans up, also one in memory mode, with the scope off or
  // with an invalid endpoint: the cleanup makes no request.
  removeExitedProjects();
  // Nor do the sweeps of day-old state files and of old session records.
  sweepStaleStateFiles();
  sweepDurable();
  // The record keeps the main checkout's root, by which an import of Claude
  // Code's auto memory tells the off spans that may have reached a folder.
  const view = startSession(payload, {
    priorHost,
    client: hookClient(),
    mainRoot: recordRoot(checkoutDir(payload), hookClient()),
  });
  // The payload armed the gate before a fork or a `/clear` had the off
  // record this start just wrote: arm it again from that record.
  armSendGate(payload);
  // The setup up to the off return sends nothing, so a session that starts
  // off has it for when it goes back on. An invalid endpoint throws here,
  // before any request.
  saveInstall();
  // A token in LOOM_API_KEY, in the file LOOM_API_KEY_FILE names or given at
  // `claude plugin install --config token=…` reaches the hooks but never the
  // MCP header helper of Claude Code's plugin; write it once to
  // ~/.loom/config.json, where the helper (and the CLI, the SDK) read it.
  // Before the token check below, so this very session's hooks use it too.
  // A token the check refuses is saved as well: the helper then finds a
  // token, refuses it too and signs nobody up beside it.
  // Where `helperEnvHidden` is false (a hand-wired client, Codex, an agent)
  // the two variables are not saved and no notice is printed.
  const envHidden = helperEnvHidden();
  const optionPlan = applyPluginOptions(process.env, {}, { envHidden });
  const optionNotice = envHidden ? installTokenNotice(optionPlan) : "";
  const modeNotice = endpointModeNotice();
  // Before the returns below: a session with no primer or no credential still
  // gets pytest's result file (lib/test-report.mjs), which needs no server.
  // An invalid endpoint has stopped the hook at saveInstall, so neither this
  // nor loom-record's digest and end runs: nothing is left half set up.
  startReport(payload);
  // The session's run id in its shell, which the commit trailer hook reads
  // (lib/session-env.mjs); none for a session that starts off the record.
  exportRunId(payload, { view });
  // A session is counted for the repository's command conventions only from
  // the state this writes (lib/command-flags.mjs): for a new session whose
  // shell commands are noted, and not for a resumed one, which knows what its
  // earlier part learned. Before the sign-up below: a session it signs up
  // started with no credential, and its commands so far were not noted.
  if (payload.session_id) startFlags(payload.session_id, payload.source);
  if (view.off) {
    const { section, notice } = offStartAnswer(view, { systemMessage: ownsMcpEntry() });
    process.stdout.write(sessionStartOutput(`${section}\n`, notice));
    scheduleExit(0);
    return;
  }
  // The native memory folder as the session found it, and the log of which
  // store each tool call saved to, for the run's close (lib/store-writes.mjs).
  const ledger = planeEnabled("ledger") && runLedgerEnabled();
  if (ledger) startStoreWrites(payload, { forked: view.forked });
  // Default ON; opt out with LOOM_INJECT_CONTEXT=false (see header). The run
  // ledger is not the primer's: its flags come from the health answer either way.
  if (!envSwitch("LOOM_INJECT_CONTEXT", true)) {
    if (ledger) {
      const serverUrl = resolveServerUrl();
      writeRunFlags(serverUrl, (await probeHealth(serverUrl)).body);
    }
    scheduleExit(0);
    return;
  }

  const found = tokenLookup();
  let token = found.token;
  let firstSessionNotice = "";
  if (found.refusal) {
    // A token a header cannot carry is still a token: the person is told
    // which source holds it and, beside a saved one, which token the Loom
    // tools send; nobody is signed up beside it, nothing is sent.
    process.stdout.write(refusedStartOutput(found.refusal, { notice: optionNotice, systemMessage: ownsMcpEntry() }));
    scheduleExit(0);
    return;
  }
  if (!token) {
    // The first session signs itself up instead of going
    // silent. The token lands in ~/.loom/config.json for every later hook;
    // this process keeps using it through LOOM_API_KEY.
    const signup = await ensureCredential({ hasToken: false, client: hookClient(), serverUrl: resolveServerUrl() });
    firstSessionNotice = renderFirstSessionNotice(signup, resolveServerUrl());
    // The token the sign-up hands back is in the config file, and is judged
    // as a lookup judges the one it finds there, before anything is sent with it.
    const created = signup.status === "created" ? String(signup.token).trim() : "";
    const refusal = tokenRefusal(created, "config");
    if (created && !refusal) {
      process.env.LOOM_API_KEY = created;
      token = created;
    } else {
      if (refusal) process.stdout.write(refusedStartOutput(refusal, { systemMessage: ownsMcpEntry() }));
      else if (firstSessionNotice) process.stdout.write(`${firstSessionNotice}\n`);
      scheduleExit(0);
      return;
    }
  }

  const scope = resolveScope(payload.cwd);
  // The range `context.pack` takes: it refuses a budget outside it, and a
  // refused pack is a session with no primer.
  const tokenBudget = Math.round(envNumber("LOOM_CONTEXT_TOKEN_BUDGET", 1200, { min: 200, max: 12000 }));

  // One GET /v1/health beside the primer: its round trip sets later hooks' bound,
  // its `version` feeds the minimum server version line, its body the
  // operator gaps of the attention section and the run flags the edit hooks
  // and the run's begin read (lib/run-flags.mjs).
  const serverUrl = resolveServerUrl();
  const health = probeHealth(serverUrl)
    .then(({ ms, body }) => {
      if (ms) recordRoundTrip(serverUrl, ms);
      writeRunFlags(serverUrl, body);
      return { versionLine: serverVersionLine(body, { serverUrl }), body };
    })
    .catch(() => ({ versionLine: "", body: null }));

  // The endpoint the hooks themselves use (`claudeEntryInUse`).
  const endpoint = claudeEntryInUse() ? claudeEndpoint() : null;
  const memory = planeEnabled("memory");
  const code = planeEnabled("code");
  const client = hookClient();
  const switches = promptHookWired(client);
  // The checkout's root, for the repository rules: their sync and their offer.
  const root = memory && scope.repo ? gitToplevel(checkoutDir(payload)) : "";
  // The markers of the attention section are kept per server and namespace.
  const scopeKey = `${serverUrl}|${scope.org}|${scope.namespace}`;
  const endedSince = scopedEndedSince(scopeKey);
  // The Loom markers of the default branch, recorded before the pack asks, so
  // the primer leaves out what the merged instruction file already says. Sent
  // only when the branch moved since the last sync (lib/instructions.mjs);
  // one that fails is retried at the next session.
  const synced = root ? syncFromDefaultBranch(scope, root, { token, serverUrl }).catch(() => null) : null;
  // The model must not log turns itself: the Stop hook does when the owner's
  // Record conversations switch is on. The plugin's own entry says it only
  // where its toolset lists the tools that would: `all`, or a toolset the URL
  // leaves to the server, whose default may be `all` (an extra line costs less
  // than a turn logged twice).
  const conversationTools = memory && (!endpoint || endpoint.toolset === "all" || endpoint.toolset === null);

  // The primer's parts are independent bounded reads: run them side by side,
  // so a hung server costs the session one request bound, not one per part
  // (two where the pack is asked again: startPack).
  // One namespace.get serves the recording line, the notices and capture
  // review's ownership (`captureReviewItems`), which waits for it.
  const nsRead = memory ? namespaceState(scope, token, serverUrl) : null;
  // The checkout's repository lookup (LOOM_CODE_MAP=false drops the code block
  // and the lookup): the code block builds on it, and under Codex the pack
  // waits for it and the namespace read (`slotDecision`).
  const codeLookup = code && envSwitch("LOOM_CODE_MAP", true) ? lookupCheckout(token, checkoutDir(payload)) : null;
  const attentionSlot = slotDecision({ scope, scopeKey, client, nsRead, codeLookup, view });
  const [
    { versionLine, body: healthBody },
    result,
    codeIndex,
    tasks,
    briefsLine,
    nsState,
    collectionsText,
    conflictTotal,
    corrections,
    providedItems,
  ] = await Promise.all([
    health,
    memory
      ? attentionSlot.then((slot) =>
          startPack(scope, payload, { tokenBudget, token, serverUrl, synced, endedSince, attentionSlot: slot }),
        )
      : null,
    // Code-plane orientation for an indexed checkout (the map's budget is
    // additive to the primer's).
    codeLookup ? buildCodeBlock(scope, token, codeLookup, endpoint, headerMay(payload) ? project : null) : null,
    memory && envSwitch("LOOM_TASK_INBOX_LINE", true) ? taskInbox(scope, token) : NO_TASKS,
    memory && briefPrimerEnabled() ? savedBriefsLine(scope, token) : "",
    // Read whenever memory runs, not only where the recording line is
    // printed: the notices read it too. `record_sessions` may turn recording
    // on from it (`recordOnce`), beside the other reads.
    nsRead ? nsRead.then((state) => recordOnce(scope, token, serverUrl, state)) : null,
    memory && envSwitch("LOOM_COLLECTIONS_LINE", true) ? collectionsLine(scope, token, endpoint) : "",
    memory ? conflictCount(scope, token, serverUrl) : null,
    // The person's open user-correction offers (lib/user-corrections.mjs).
    memory ? userCorrectionsReply({ scope, token, serverUrl }).catch(() => null) : null,
    Promise.all(
      attentionProviders.map((provide) =>
        provide({ scope, token, serverUrl, root, client, payload, namespaceState: nsRead }).catch(() => []),
      ),
    ).then((lists) => lists.flat()),
  ]);

  // A user-scope MCP entry duplicating this plugin's mount.
  const dup = client === "claude-code" ? duplicateNotice({ serverUrl }) : "";
  // A checkout whose instruction file lacks the block that makes the agent
  // call the code index (LOOM_SETUP_LINE=false drops the line). Only where
  // this session's own lookup found the checkout in an index, so the line
  // stays out where setup writes no block and where the session cannot tell:
  // memory mode and LOOM_CODE_MAP=false (no lookup), a checkout with no
  // remote or in no index, a lookup the server did not answer. Where this
  // session's prompts get the pointers (under `on`, and under `auto` where
  // the index is the checkout's own repository's; under neither while the
  // index is being built or after it stopped on an error) setup writes no
  // block either: nothing is said of a file without one, and a block the file
  // holds is named as one setup removes. Under `auto` a current block stays,
  // unless it is alone in a CLAUDE.md beside an AGENTS.md with text of its
  // own: the file is shared by checkouts whose index differs.
  const setup =
    ["claude-code", "codex"].includes(client) && envSwitch("LOOM_SETUP_LINE", true) && codeIndex?.indexed
      ? setupNotice(gitToplevel(checkoutDir(payload)), {
          client,
          pointers: promptsGetPointers(promptPointersSetting(), codeIndex.entry),
          shared: promptPointersSetting() === "auto",
        })
      : "";
  if (code) {
    try {
      // Spools a session left behind, a crash or a lost flusher among them, are posted now.
      (await import("../lib/code-events.mjs")).sweepIdleSpools();
    } catch {
      /* the next judged call sweeps */
    }
  }
  // Who sees the presence of the person's runs on this repository, told once
  // per audience before any run shares it; only where the client's wiring
  // begins runs, and for a repository in the code index, as this start's
  // lookup or the cached entry says.
  const presence =
    promptHookWired(client) && runLedgerEnabled()
      ? presenceNotice({
          health: healthBody,
          repo: scope.repo,
          indexed: codeIndex ? codeIndex.indexed === true : Boolean(root) && readCache(root)?.indexed === true,
          plugin: ownsMcpEntry(),
        })
      : null;
  // The agents' questions that wait for the person, and that the answers the
  // person gives in a session become team decisions, told while recording is off.
  const questions = questionsNotice(tasks.questions, { systemMessage: ownsMcpEntry() });
  const asked = askedDecisionsNotice({
    recording: nsState?.on ?? readRecording(serverUrl, scope.org, scope.namespace),
    namespace: scope.namespace,
    client,
    memory,
    ledger,
    plugin: ownsMcpEntry(),
  });
  const attention = attentionFor(scope, serverUrl, scopeKey, {
    codeNotices: codeIndex?.notices || [],
    presence,
    personNotices: [questions, asked],
    workstream: memory ? workStartNotice(view, payload.source, scope) : null,
    memory,
    healthBody,
    nsState,
    conflictTotal,
    corrections,
    providedItems,
    sessionId: payload.session_id,
    startWriteLost: view.startWriteLost,
    switches,
    native: memory ? nativeAttention(payload, { client }) : NO_NATIVE,
    ended: endedScopeAttention({ scopedEnded: result?.scoped_ended, since: endedSince }),
    outOfDate: outOfDateItems(result, { scopeKey }),
  });
  // A printed slot-1 memory takes the session's one question; a printed
  // once-gap is not shown again in this namespace.
  outOfDateShown(attention.printed, { sessionId: payload.session_id, scopeKey });
  // After compose, which marks a count whose line printed: none ended is asked again in
  // a week, a count left in "Also waiting" at the next start.
  scopedEndedAnswered(scopeKey, result?.scoped_ended);
  // An offer of the repository's rules counts once printed as its own line:
  // it takes the session's question and starts a count-only refresh.
  if (memory && scope.repo) {
    noteOfferPrinted(scope.repo.id, attention.printed, { root, client }, { sessionId: payload.session_id });
  }
  // A capture-review gap line is told once per token: marked once printed.
  captureReviewShown(attention.printed, { key: entryKey(serverUrl, scope.org, scope.namespace) });
  // After compose marked the capture's notice shown, which may let the capture run.
  const askedLine = askedDecisionsLine({ client, memory, ledger, serverUrl, scope });
  // Codex's MCP connection names no session: the agent is told its run's id.
  const runLine =
    client === "codex" && planeEnabled("ledger") && runLedgerEnabled() && payload.session_id
      ? codexRunLine(sessionRunId(payload.session_id), { unattended: !interactive() })
      : "";
  const primer = renderPrimer({
    notices: [firstSessionNotice, versionLine, dup, optionNotice, modeNotice, setup],
    project: scope.project,
    // The tag is for a memory save: a session that lists no memory tool is not told
    // it, nor one whose connection the header binds, where the server adds it.
    repo: memory && !codeIndex?.bound ? scope.repo : null,
    rendered: primerPackText(result),
    codeBlock: codeIndex?.text || "",
    bundle: codeIndex?.bundle || "",
    lines: [tasks.line, briefsLine, collectionsText, memory && switches ? SWITCHES_LINE : "", askedLine, runLine],
    // Without a namespace.get answer, the flusher's last append verdict. A
    // toolset without the conversation tools still hears how to stop
    // recording in an own namespace: no toolset lists the call.
    recordingLine: conversationTools
      ? recordingPrimerLine(nsState?.on ?? readRecording(serverUrl, scope.org, scope.namespace), scope.namespace, {
          own: nsState?.own === true,
        })
      : recordingStopLine(nsState, scope.namespace),
    ownEntry: Boolean(endpoint),
    attention: attention.section,
    tokenBudget,
  });
  process.stdout.write(sessionStartOutput(primer, attention.notice));
  scheduleExit(0);
}

/** The "needs attention" section and the person's notice (lib/attention.mjs):
 *  the conflicts line and review notice, the server's operator gaps, the
 *  person's user-correction offers and the notice that Loom counts them
 *  (lib/user-corrections.mjs), native memory beside Loom
 *  (lib/native-memory.mjs), the namespace's notices, who sees the presence of
 *  the person's runs (`presence`, lib/run-presence.mjs), the questions that
 *  wait for the person and the capture of their answers in a session
 *  (`personNotices`, first among the notices of their priority), the
 *  workstream a resumed, compacted or forked session continues
 *  (`workstream`, lib/workstream-start.mjs), what the
 *  providers found, the session and branch memories that ended (`ended`), a start that
 *  could not keep an off or copied session's record (`startWriteLost`), once
 *  the switches where the client's wiring applies them (`switches`), and the
 *  user's out-of-date memories with the out-of-date checks' gap (`outOfDate`,
 *  lib/out-of-date.mjs), after the other slot-6 items so their gaps print
 *  first. Only Claude Code's plugin shows the person a systemMessage; under
 *  Codex or a hand-wired client the notice is the section's first line. The
 *  rules offer gives way to the session's one question when it is taken
 *  (`offerYields`). */
function attentionFor(
  scope,
  serverUrl,
  scopeKey,
  {
    codeNotices,
    presence,
    personNotices,
    workstream,
    memory,
    healthBody,
    nsState,
    conflictTotal,
    corrections,
    providedItems,
    sessionId,
    startWriteLost,
    switches,
    native,
    ended,
    outOfDate,
  },
) {
  const conflicts = conflictsAttention({ count: conflictTotal, serverUrl, namespace: scope.namespace });
  const offers = userCorrectionsAttention(corrections, { serverUrl, namespace: scope.namespace });
  // Conflicts that come back after the queue was cleared are told at once.
  if (conflictTotal === 0) resetShown(scopeKey, "conflicts");
  const items = [
    ...conflicts.items,
    ...(memory ? serverGaps(healthBody) : []),
    ...offers.items,
    ...native.items,
    ...providedItems,
    ...ended,
    ...outOfDate,
  ];
  return compose({
    items: offerYields(items, sessionId),
    notices: [
      ...startNotices(scope, nsState, startWriteLost),
      ...(presence ? [presence] : []),
      ...offers.notices,
      ...personNotices.filter(Boolean),
      ...(workstream ? [workstream] : []),
      ...conflicts.notices,
      ...(switches ? [SWITCHES_NOTICE] : []),
      ...native.notices,
      ...codeNotices,
    ],
    systemMessage: ownsMcpEntry(),
    scopeKey,
  });
}

/** The notices of the start itself and of its namespace: a start that lost
 *  its record, the recording notice and the scope notices. */
function startNotices(scope, nsState, startWriteLost) {
  return [
    ...(startWriteLost ? [START_LOST_NOTICE] : []),
    ...namespaceNotices(nsState, { namespace: scope.namespace, recordSessions: recordSessions() }),
  ];
}

/** The promise of whether the startup pack may take slot 1's memories out of
 *  its sections (`attention_slot`); where it is false they stay in the primer
 *  with their label. Claude Code's plugin shows the notice as a systemMessage,
 *  outside the section: always true. Elsewhere the notice is the section's
 *  first line. Under Codex the server lists one item, beside which a
 *  priority-3 notice fits and a priority-4 one gives way (lib/attention.mjs
 *  `keptNotice`), but a due priority-1 or -2 notice leaves it no room: the pack
 *  waits for the namespace read and the repository lookup, which decide the
 *  start's and the code hook's notices of those priorities. A hand-wired
 *  client is served as the client it names (Claude Code by default), so the
 *  server lists two items, which a notice line can leave no room for: false. */
function slotDecision({ scope, scopeKey, client, nsRead, codeLookup, view }) {
  if (ownsMcpEntry() || !nsRead) return Promise.resolve(true);
  if (client !== "codex") return Promise.resolve(false);
  return Promise.all([nsRead, codeLookup]).then(([state, found]) => {
    const notices = [...startNotices(scope, state, view.startWriteLost), indexedRecordingNotice(found?.entry)];
    const due = dueNotice(notices, { scopeKey });
    return !(due && due.priority <= 2);
  });
}

/** The code hook's recording notice where the lookup found the checkout in an
 *  index (the code block carries it then); null otherwise. */
function indexedRecordingNotice(entry) {
  return entry?.indexed && !entry.unresolved ? codeRecordingNotice(entry) : null;
}

const SYNC_WAIT_MS = 1000;

/** `promise` (which never rejects) settled, or `ms` passed, whichever is first. */
function settledWithin(promise, ms) {
  if (!promise) return null;
  let timer;
  const bound = new Promise((done) => {
    timer = setTimeout(done, ms);
    timer.unref?.();
  });
  return Promise.race([promise, bound]).finally(() => clearTimeout(timer));
}

/** The session-start pack. A new or cleared conversation in a checkout on
 *  another branch than the project's bookmark names is not that note's
 *  session: the pack is asked again without it, and the first answer stands
 *  when the second fails. Such a conversation has had no prompt, so where the
 *  prompt recall follows (`recallFollows`) the pack runs no search and lists
 *  the pinned and newest memories; a continued one keeps the search, since
 *  under `first` its recall may be spent. */
async function startPack(scope, payload, { tokenBudget, token, serverUrl, synced, endedSince, attentionSlot }) {
  // The sync waits at most SYNC_WAIT_MS: a slow one is retried next session.
  await settledWithin(synced, SYNC_WAIT_MS);
  const recallAhead = opensConversation(payload) && recallFollows();
  const runId = sessionRunId(payload.session_id) || "";
  // The server leaves out what the checkout's instruction file already says.
  const headers = repoHeader(scope);
  const ask = (bookmark) =>
    postBounded(
      "context.pack",
      startPackBody(scope, payload, { tokenBudget, runId, bookmark, recallAhead, endedSince, attentionSlot }),
      {
        token,
        serverUrl,
        headers,
      },
    );
  const result = await ask(true);
  const noted = opensConversation(payload) ? bookmarkBranch(result, scope.project) : "";
  // symbolic-ref reads HEAD alone and names nothing when it is detached. The
  // full ref, as `git status` reads it for the note: the short form of a
  // branch that shares its name with a tag is `heads/<name>`.
  const ref = noted ? git(["symbolic-ref", "-q", "HEAD"], checkoutDir(payload)) : "";
  const here = ref.startsWith("refs/heads/") ? ref.slice("refs/heads/".length) : "";
  return here && here !== noted ? (await ask(false)) || result : result;
}

/** The Record conversations switch for this scope and whether the token
 *  owns the namespace (`namespaceStateFrom`): a fresh cache entry that holds
 *  the ownership, else one bounded `namespace.get`, cached the same way;
 *  null when neither answers. A cached "never set" is asked again where
 *  `record_sessions` would act on it: the switch may have been set since,
 *  on the dashboard or another machine, and that choice must stand. */
async function namespaceState(scope, token, serverUrl) {
  if (!scope || !scope.org || !scope.namespace) return null;
  const cached = readNamespaceState(serverUrl, scope.org, scope.namespace);
  if (cached && !(cached.neverSet && recordSessions())) return cached;
  const body = await postBounded("namespace.get", { org: scope.org, namespace: scope.namespace }, { token, serverUrl });
  const state = namespaceStateFrom(body);
  if (!state) return null;
  cacheNamespaceState(scope, serverUrl, state);
  return { ...state, fetched: true }; // this token's answer, this session
}

function cacheNamespaceState(scope, serverUrl, state) {
  writeRecording(serverUrl, scope.org, scope.namespace, state.on, {
    own: state.own,
    ownKnown: state.ownKnown,
    ownWithPersonalToken: state.ownWithPersonalToken,
    setAt: state.setAt,
    neverSet: state.neverSet,
    documentRulesNote: state.documentRulesNote,
  });
}

/** With `record_sessions` on, turn recording on in an own namespace whose
 *  switch nobody ever set (`neverSet`, which the server answers only for an
 *  own namespace). Once, in effect: the server then holds a change time, so
 *  a later turn-off is never undone. A refusal (403) or no answer changes
 *  nothing, and the next session asks again. Returns the state as it now
 *  stands. */
async function recordOnce(scope, token, serverUrl, state) {
  if (!state?.neverSet || !recordSessions()) return state;
  const reply = await postBounded(
    "conversation.set_logging",
    { org: scope.org, namespace: scope.namespace, enabled: true },
    { token, serverUrl },
  );
  if (reply?.enabled !== true) return state;
  const on = { ...state, on: true, neverSet: false, setAt: Number(reply.set_at) || 0 };
  cacheNamespaceState(scope, serverUrl, on);
  return on;
}

/** How many conflicted memory rows the scope holds (`conflicts.list`, count
 *  only); null when the server does not answer. */
async function conflictCount(scope, token, serverUrl) {
  if (!scope || !scope.org || !scope.namespace) return null;
  const counts = await postBounded(
    "conflicts.list",
    { org: scope.org, namespace: scope.namespace, count_only: true },
    { token, serverUrl },
  );
  return counts ? counts.total : null;
}

/** Where the task inbox line and the questions for a scope are cached: one file
 *  per server, org, namespace and token (`tokenId`, the token itself for one
 *  without a jti), since which questions are the caller's depends on who calls. */
function taskLineCachePath(scope, token) {
  return tmpStatePath("taskq", `${resolveServerUrl()}|${scope.org}|${scope.namespace}|${tokenId(token) || token}`);
}

/** No task inbox line and no question waiting. */
const NO_TASKS = { line: "", questions: { n: 0, inbox: "", inboxes: 0 } };

/** The task inbox line for this scope and the questions that wait for the
 *  person (lib/task-inbox.mjs): the cached ones when younger than a minute,
 *  else from one bounded `task.counts`. Neither on any error, an op the
 *  deployment does not serve (404), a token without the read (403), or an
 *  empty board — the result is cached too, so a failing call is repeated once
 *  a minute at most. */
async function taskInbox(scope, token) {
  if (!scope || !scope.org || !scope.namespace) return NO_TASKS;
  const cp = taskLineCachePath(scope, token);
  const cached = readJsonFile(cp, null);
  if (cacheIsFresh(cached)) return { line: cached.line, questions: cached.questions };
  const result = await postBounded("task.counts", countsBody(scope), { token, serverUrl: resolveServerUrl() });
  const tasks = { line: renderTaskLine(summarizeCounts(result)), questions: questionsWaiting(result) };
  writeJsonFile(cp, { ts: Date.now(), ...tasks });
  return tasks;
}

/** Ask the server each session so the line reflects the caller's current collection access. */
async function collectionsLine(scope, token, endpoint) {
  // A read-only toolset routes no write, and the assistant toolset neither tool the line names.
  // Without an endpoint, or with a roster left to the server, the line assumes both.
  if (!scope || !scope.org || (endpoint && !listsCollections(endpoint.toolset))) return "";
  const result = await postBounded("collection.list", listBody(scope), { token, serverUrl: resolveServerUrl() });
  try {
    return renderCollectionsLine(result, { writes: endpoint?.toolset !== "readonly" });
  } catch {
    // A Node built without Intl: the primer goes on without the lines.
    return "";
  }
}

/** This project's saved session briefs, so a session that starts after a
 *  compaction, a resume or a break knows it can load where the work stood: a
 *  heading, the briefs' keys and goals inside a recalled-data block (other
 *  members' briefs in a shared namespace), and the line saying how to resume
 *  one. Never the brief itself — it is loaded on request (the loom-session
 *  skill); the pointer costs about 170 tokens for three briefs. "" on any
 *  error, an op the deployment does not serve (404) or no briefs. */
async function savedBriefsLine(scope, token) {
  if (!scope || !scope.org || !scope.namespace || !scope.project) return "";
  const result = await postBounded(
    "session.brief_list",
    { org: scope.org, namespace: scope.namespace, agent: scope.agent, project: scope.project, limit: 3 },
    { token, serverUrl: resolveServerUrl() },
  );
  return primerLine(result && Array.isArray(result.briefs) ? result.briefs : []);
}

/** The checkout's repository lookup as {root, remotes, entry, status}: `cwd`
 *  is the payload's checkout (checkoutDir), never this process's own
 *  directory, since the hook's process.cwd() is the plugin's, not the
 *  project's. The checkout's candidates — origin, upstream, the other remotes
 *  (or the repository LOOM_CODE_REPO / `code_repo` names, which stands in for
 *  the checkout's remotes and works outside any checkout) — are resolved by
 *  the one lookup every hook shares (lib/repo-scope.mjs), which also fills the
 *  cache the shunt and the MCP headers helper read. A fork resolves to its
 *  upstream's index. Without a remote nothing is asked: `entry` is null. */
async function lookupCheckout(token, cwd) {
  const root = gitToplevel(cwd);
  const remotes = checkoutRemotes(root);
  if (!remotes.length) return { root, remotes, entry: null, status: null };
  const serverUrl = resolveServerUrl();
  const post = (op, body, o) => postBounded(op, body, { ...o, serverUrl });
  const { entry, status } = await lookupIndexedRepo(root, {
    token,
    post,
    consumer: "claude-code-session-start",
    timeoutMs: requestTimeoutMs(),
  });
  return { root, remotes, entry, status };
}

/** The primer's code block as {text, bundle, indexed, entry, bound, notices},
 *  from the promise of `lookupCheckout`: `bundle` is the primer bundle's text
 *  (primerBundle), `indexed` is true when this hook's lookup found
 *  the checkout in an index, `entry` that lookup's answer (what
 *  `promptsGetPointers` reads), `bound` when the MCP connection carries that
 *  repository (`project`: null unless `headerMay`), `notices` the code hook's
 *  for the person. When the block cannot be built, it says why in one line. */
async function buildCodeBlock(scope, token, lookup, endpoint, project) {
  const { root, remotes, entry, status } = await lookup;
  if (!entry) {
    // No index can hold a checkout without a remote: the entry every other
    // hook's lookup would write, so setup writes no block here either.
    if (root) writeCache(root, { ts: Date.now(), indexed: false });
    const text = root
      ? "# Loom code index: this checkout has no git remote, so no index was looked up.\n\n"
      : "# Loom code index: not inside a git checkout; set LOOM_CODE_REPO=<owner>/<name> " +
        "(or the plugin's code_repo option, or code_repo in ~/.loom/config.json) to use a repository's index.\n\n";
    return { text, indexed: false };
  }
  // Whether the headers helper gave the session's connection this repository.
  const key = entry.indexed ? projectReceiptKey(project, endpoint?.url) : null;
  const bound = key ? await awaitHeaderCarries(key, entry) : false;
  if (entry.unresolved) {
    const text =
      "# Loom code index: the repository lookup did not answer within the hook's bound; " +
      "loom_code_* tools still work — pass namespace explicitly.\n\n";
    return { text, indexed: false };
  }
  if (!entry.indexed) return { text: notIndexedLine(remotes, entry), indexed: false };
  // The bundle is the developer's choice, of an index with a commit, and
  // stands down with the code hook in local-first mode, where the working
  // tree is what is searched.
  const budget = localFirstOn() ? 0 : primerBundleBudget();
  const bundleOn = budget > 0 && Boolean(status?.git_head);
  const local = localState(root, entry, bundleOn);
  // An index that is not ready says so, also on a connection that carries it.
  const [block, { on, state }, bundle] = await Promise.all([
    indexedBlock(scope, token, { entry, status, remotes, bound, endpoint }),
    local,
    bundleOn ? primerBundle(token, entry, budget, local) : "",
  ]);
  const text = [block, buildingLine(entry)].filter(Boolean).join("\n");
  const notices = [indexedRecordingNotice(entry), on ? codeBaseNotice(root, state) : null];
  return { text, bundle, indexed: true, entry, bound, notices: notices.filter(Boolean) };
}

/** {on, state, changed}: whether the code hook runs here, the checkout's
 *  local changes against the indexed commit (lib/code-policy.mjs
 *  localChanges), computed now so the first judged call finds them cached,
 *  and, with `forBundle`, every path changed since the indexed commit,
 *  working tree included (null when they cannot be told). All empty when the
 *  hook is off and no bundle is asked for, and on a failure. */
async function localState(root, entry, forBundle) {
  const none = { on: false, state: null, changed: null };
  if (!root || !entry.namespace) return none;
  try {
    const policy = await import("../lib/code-policy.mjs");
    const deadline = Date.now() + 2500;
    const on = policy.shuntOn() && !policy.repositoryOff(root, deadline);
    if (!on && !forBundle) return none;
    const state = await policy.localChanges(root, entry, { deadline });
    const told = forBundle && (state.mode === "local" || state.mode === "server");
    const worktree = told ? policy.worktreeChanges(root, deadline) : null;
    return { on, state, changed: worktree && new Set([...state.committed, ...worktree]) };
  } catch {
    return none;
  }
}

// Below this, the bundle's read is not asked: it could not answer in time.
const BUNDLE_READ_MIN_MS = 200;

/** The primer bundle: once the files the checkout changed are told (`local`,
 *  the promise of localState), one `code.read` count of the repository's
 *  indexed files within `budget` tokens and, when they fit, one bundle of
 *  them, less those files. The sentence that says why when they do not fit;
 *  "" with no request where the changed files cannot be told, for a request
 *  that fails or times out, and with no read when the count left under
 *  BUNDLE_READ_MIN_MS of the one request bound both share. */
async function primerBundle(token, entry, budget, local) {
  const { changed } = await local;
  if (!changed) return "";
  const serverUrl = resolveServerUrl();
  const body = {
    ...indexStatusBody(entry),
    prefix: "",
    token_budget: budget,
    consumer: "claude-code-session-start",
  };
  // One bound for the count and the read: a slow server costs the bundle one.
  const end = Date.now() + requestTimeoutMs();
  const count = await postBounded(
    "code.read",
    { ...body, count_only: true },
    { token, serverUrl, timeoutMs: end - Date.now() },
  );
  if (!count?.counts) return "";
  if (count.counts.fits !== true) return unfitBundleLine(count.counts);
  const left = end - Date.now();
  if (left < BUNDLE_READ_MIN_MS) return "";
  const read = await postBounded("code.read", body, { token, serverUrl, timeoutMs: left });
  return bundleBlock(read?.bundle, changed);
}

/** The code block of a checkout the lookup found in an index. */
async function indexedBlock(scope, token, { entry, status, remotes, bound, endpoint }) {
  const serverUrl = resolveServerUrl();
  const hit = {
    org: entry.org,
    namespace: entry.namespace,
    repo: entry.repo,
    branch: entry.branch,
    git_head: entry.asOf,
  };
  // The scope line rides whenever the checkout matched a readable repository,
  // even if index_status is unreachable: the namespace is the fact the model
  // needs on a direct loom_code_* call no header bound.
  // A match through anything but origin says so first. A connection the
  // header binds needs neither line; a stalled mirror is still said, after
  // the line it reads with.
  const ownEntry = Boolean(endpoint);
  const quiet = bound && status?.fetch_overdue !== true;
  const scopeLines = (...after) =>
    [
      quiet ? "" : matchNoteLine(entry, remotes),
      [quiet ? "" : codeScopeLine(hit, { ownEntry }), ...after].filter(Boolean).join(" "),
      // The agent names the trunk on a team rule or decision it writes, so a bound connection hears it too.
      planeEnabled("memory") ? teamRulesLine(teamRulesNamespace(entry, scope)) : "",
      // No header or instruction names the groups, so a bound connection hears them too.
      groupsLine(status),
    ]
      .filter(Boolean)
      .join("\n");
  const scopeLine = scopeLines();
  const repo = status && typeof status.repo === "string" ? status.repo : "";
  if (!repo || !status.git_head) return scopeLine;
  // Local-first mode names the situation and
  // skips the map — the working tree is what this user wants searched, and
  // the guard stands down whatever the commits.
  if (localFirstOn()) return localFirstBlock(status.git_head, scopeLine);
  const repoName = repo.split("/").pop().toLowerCase();
  // Match on the project directory name OR the matched repository's basename
  // (a fork or an upstream remote matched it).
  const remoteName = String(entry.repo || "")
    .split("/")
    .pop()
    .toLowerCase();
  const project = (scope.project || "").toLowerCase();
  if (remoteName !== repoName && project !== repoName) return scopeLine;
  // The repo map is off unless LOOM_CODE_MAP_TOKEN_BUDGET names a budget (100 or more):
  // the primer is re-read on every turn of the session, and an agent locates code with
  // code.search, not with a hub list.
  const budget = Math.round(envNumber("LOOM_CODE_MAP_TOKEN_BUDGET", 0, { min: 0 }));
  // The map must come from the same repository as the status.
  const map =
    budget >= 100
      ? await postBounded("code.map", { token_budget: budget, ...indexStatusBody(hit) }, { token, serverUrl })
      : null;
  const mapText = map && typeof map.map === "string" ? map.map.trim() : "";
  // The plugin's own entry on a toolset with a `coding` part says how to route a
  // lookup, so its primer names the checkout and says when the mirror stalled;
  // any other toolset, and another wiring, gets the routing here.
  const head = instructionsRouteCode(endpoint)
    ? scopeLines(staleMirrorLine(status))
    : [scopeLine, codeArbitration(status).trim()].filter(Boolean).join("\n\n");
  return mapText ? `${head}\n\n${mapText}` : head;
}

runHookMain(main);
