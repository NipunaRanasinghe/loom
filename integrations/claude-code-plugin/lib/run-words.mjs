// The words of a run and of a question a person reads in a session: a run's state, its
// checks, its short id and worktree, whom a question is for, and the table the rows go
// in. `loom runs` (sdk/python/loom/cli_run_words.py) and the dashboard
// (frontend/src/lib/runWords.ts) word a run the same way: tests/fixtures/run_words.json
// holds the sentences, and each surface's tests answer its cases. Pure.

import { agoText, msOf } from "./run-intent.mjs";

// How long a run with no live signal reads "Starting" before "No live status": a plugin
// begins its run and reports its first state in two posts, and a read may fall between.
const STARTING_MS = 60_000;
// The clients whose runs a Loom plugin begins.
export const PLUGIN_CLIENTS = Object.freeze(["claude-code", "codex"]);
// What a run waits on, by the reason of its `waiting_on_person` state; a reason this
// build does not know reads as none.
const WAITING_DETAIL = new Map([
  ["question", "question, asked"],
  ["task_blocked", "task blocked"],
  ["permission", "permission prompt shown"],
  ["asked_in_session", "question in the session, asked"],
  ["turn_ended", "replied"],
]);
// A closed run's lead and detail. A completed run is one its client closed as done, which
// says nothing of whether it succeeded, so it reads "Ended"; a grade says that.
const CLOSED = new Map([
  ["completed", ["Ended", ""]],
  ["failed", ["Failed", "ended"]],
  ["cancelled", ["Cancelled", "ended"]],
]);
const NO_LIVE_STATUS = "No live status";
const FAILED = new Set(["fail", "error"]);
// A plugin run's id starts with its client's prefix; its short form keeps 8 characters
// after it, any other run's its first 12.
const PLUGIN_PREFIX = /^c[cx]-/;
const PLUGIN_SHORT = 11;
const SHORT = 12;
// A home directory at the start of a path: macOS, Linux, root's, Windows.
const HOME = /^(?:\/Users\/[^/]+|\/home\/[^/]+|\/root|[A-Za-z]:\\Users\\[^\\]+)(?=$|[/\\])/;

/** Whom a run's state names: "you" on your own run, a person by name, or "a person"
 *  for a run a service began (or one whose state names nobody). */
function who(actor, own) {
  if (own) return "you";
  return actor.startsWith("human:") ? actor.slice("human:".length) : "a person";
}

/** A run's state as its lead, its detail and the time the state names ("" for none),
 *  from a `run.active` row. */
export function stateWords(row, { own, now = Date.now() }) {
  const state = String(row.state || "");
  const reason = String(row.reason || "");
  if (CLOSED.has(state)) return [...CLOSED.get(state), row.state_since];
  if (state === "working") return ["Working", "last activity", row.last_activity_at];
  if (state === "waiting_on_person") {
    return [`Waiting on ${who(String(row.actor || ""), own)}`, WAITING_DETAIL.get(reason) ?? "", row.state_since];
  }
  if (state === "stuck") {
    if (reason === "idle") return ["Stuck", "last activity", row.last_activity_at];
    const failing = reason === "repeated_failure" ? failingCheck(row.checks || []) : null;
    return ["Stuck", failing ? checkPhrase(failing) : "", ""];
  }
  if (state === "unknown") {
    if (now - msOf(row.started_at) < STARTING_MS) return ["Starting", "", ""];
    const detail = PLUGIN_CLIENTS.includes(row.client)
      ? "update the Loom plugin and start a new session"
      : "this client does not report it";
    return [NO_LIVE_STATUS, detail, ""];
  }
  // A state this build does not know: its name, read as a lead.
  const name = state.replaceAll("_", " ");
  return [name.charAt(0).toUpperCase() + name.slice(1), "", ""];
}

/** A run's state on one line: its lead, its detail after a colon, and how long ago the
 *  time it names was ("Waiting on you: permission prompt shown 5 min ago"). */
export function stateText(row, { own, now = Date.now() }) {
  const [lead, detail, at] = stateWords(row, { own, now });
  const text = detail ? `${lead}: ${detail}` : lead;
  const when = msOf(at);
  return Number.isFinite(when) ? `${text} ${agoText(now - when)}` : text;
}

/** A check by its newest result and its streak: "pytest passing", "pytest skipped",
 *  "pytest failing" or "pytest failing, 3 in a row". */
export function checkPhrase(check) {
  const name = String(check.name || "");
  if (check.latest === "pass") return `${name} passing`;
  if (check.latest === "skipped") return `${name} skipped`;
  const streak = Number(check.streak) || 0;
  return streak > 1 ? `${name} failing, ${streak} in a row` : `${name} failing`;
}

/** A run's checks on one line, one phrase a name, a skipped name left out; "" for none. */
export function checksText(checks) {
  return (Array.isArray(checks) ? checks : [])
    .filter((c) => c && c.latest !== "skipped")
    .map(checkPhrase)
    .join("; ");
}

/** The failing check with the longest streak, the most recently run of a tie; null when
 *  none fails. */
export function failingCheck(checks) {
  const streak = (c) => Number(c.streak) || 0;
  const ranAt = (c) => msOf(c.last_ran_at) || 0;
  let best = null;
  for (const c of checks) {
    if (!c || !FAILED.has(c.latest)) continue;
    if (best === null || streak(c) > streak(best) || (streak(c) === streak(best) && ranAt(c) > ranAt(best))) best = c;
  }
  return best;
}

/** Each run id's short form, as a list prints it and `loom runs show` takes it back:
 *  `cc-` or `cx-` and the next 8 characters for a plugin's run, else the first 12, one
 *  character longer at a time for the ids whose short forms the others share. */
export function shortRunIds(runIds) {
  const ids = [...new Set(runIds)];
  const kept = new Map(ids.map((id) => [id, PLUGIN_PREFIX.test(id) ? PLUGIN_SHORT : SHORT]));
  for (;;) {
    const byShort = new Map();
    for (const id of ids) {
      const short = id.slice(0, kept.get(id));
      byShort.set(short, [...(byShort.get(short) || []), id]);
    }
    const shared = [...byShort.values()].filter((group) => group.length > 1).flat();
    if (!shared.length) return new Map(ids.map((id) => [id, id.slice(0, kept.get(id))]));
    // Distinct ids differ within the longer one's length, so this ends.
    for (const id of shared) kept.set(id, kept.get(id) + 1);
  }
}

/** The header, then one line a row: each column padded to its widest cell, columns two
 *  spaces apart, each line right-stripped. Nothing is cut: the skill shows the lines in
 *  a code block. */
export function table(header, rows) {
  const lines = [header, ...rows].map((line) => line.map(String));
  const widths = header.map((_, c) => Math.max(...lines.map((line) => line[c].length)));
  return lines.map((line) =>
    line
      .map((cell, c) => cell.padEnd(widths[c]))
      .join("  ")
      .trimEnd(),
  );
}

/** Whom a question row of `task.list` is for: "For anyone", "For you", or "For <person>";
 *  "" for a row without `q_addressed_to` (a server a release behind drops the name).
 *  `forMe` is true for a list read with `for_me`, or the Set of the ids such a read
 *  returned: only the server tells which questions are the caller's. */
export function forWhom(row, { forMe }) {
  if (!Object.hasOwn(row, "q_addressed_to")) return "";
  const to = String(row.q_addressed_to ?? "");
  if (!to) return "For anyone";
  if (forMe === true || (forMe instanceof Set && forMe.has(row.task_id))) return "For you";
  return `For ${to.replace(/^human:/, "")}`;
}

/** A run's worktree as a person reads it: its `cwd` with the home directory written `~`,
 *  else "-". */
export function worktree(row) {
  const cwd = typeof row.cwd === "string" ? row.cwd : "";
  return cwd ? cwd.replace(HOME, "~") : "-";
}
