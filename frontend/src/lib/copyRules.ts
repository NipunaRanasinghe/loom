// What a copy rule selects, in words, what the rule dialog's fields and the schedule form
// send, and what a preview, a run, a schedule, a rule's last unattended run and a past run
// say. The one place the wording lives: the Copy rules page and its dialogs read it.
import type { CopyRule, CopyRuleConditions, CopyRuleLastRun, CopyRuleRun } from "../api/copyRules";
import { ApiError } from "./errors";
import { fmtInt } from "./format";
import { isRecord } from "./guards";

/** A rule's name as the server takes one (`server/memory/domain/copy_rules.py`). */
export const RULE_ID = /^[a-z0-9][a-z0-9_-]{0,63}$/;

/** The server's bounds on a condition's text, a tag list, the update window, and the
 *  readers and the window of a served-to condition. */
export const LIMITS = { text: 256, tags: 50, days: 3650, readers: 20, servedDays: 90 } as const;

/** The types the dialog offers. A profile and a definition are never copied by a rule, and
 *  a rule saved elsewhere with another type keeps it. */
export const RULE_TYPES = ["semantic", "preference", "procedural", "decision", "reflection", "episodic"] as const;

/** What a row says in place of a rule's conditions when they cannot be read. */
export const UNREADABLE = "This server cannot read what this rule selects.";

/** What the page, and its dialog, say on a server that does not serve copy rules (a replica
 *  of the build before them, during a rolling upgrade). */
export const COPY_RULES_ABSENT = "Copy rules are not available on this deployment yet.";

const isText = (v: unknown): v is string => typeof v === "string" && v !== "";
const isTags = (v: unknown): v is string[] => Array.isArray(v) && v.length > 0 && v.every(isText);
const isCount = (v: unknown): v is number => typeof v === "number" && Number.isInteger(v) && v >= 1;

/** A served-to condition in words; null unless it holds its two numbers and nothing else. */
function servedWords(v: unknown): string | null {
  if (!isRecord(v) || Object.keys(v).some((k) => k !== "readers" && k !== "within_days")) return null;
  const { readers, within_days: days } = v;
  if (!isCount(readers) || !isCount(days)) return null;
  return `served to at least ${readers} ${readers === 1 ? "reader" : "readers"} in ${days} ${days === 1 ? "day" : "days"}`;
}

/** Each condition's words, in the order a rule states them; null for a value the condition
 *  does not take. */
const WORDS: Record<keyof CopyRuleConditions, (v: unknown) => string | null> = {
  memory_type: (v) => (isText(v) ? `type ${v}` : null),
  key_prefix: (v) => (isText(v) ? `key starts with ${v}` : null),
  tags_all: (v) => (isTags(v) ? `has all of: ${v.join(", ")}` : null),
  tags_any: (v) => (isTags(v) ? `has any of: ${v.join(", ")}` : null),
  pinned: (v) => (v === true ? "pinned" : null),
  verified: (v) => (v === true ? "verified by another person" : null),
  updated_within_days: (v) =>
    typeof v === "number" && Number.isInteger(v) && v >= 1
      ? v === 1
        ? "updated in the last day"
        : `updated in the last ${v} days`
      : null,
  agent: (v) => (isText(v) ? `from agent ${v}` : null),
  served_to: servedWords,
};

const KNOWN = Object.keys(WORDS) as (keyof CopyRuleConditions)[];

/** The conditions that select; the update window, the agent and served-to only narrow a
 *  rule. */
const SELECTING = ["memory_type", "key_prefix", "tags_all", "tags_any", "pinned", "verified"] as const;

/** Whether the conditions hold one that selects. */
export function selects(conditions: Record<string, unknown>): boolean {
  return SELECTING.some((k) => conditions[k] !== undefined);
}

/** The sentence for what `conditions` select, or null when they cannot be read: a condition
 *  this dashboard does not know, a value a condition does not take, or none that selects.
 *  Never the conditions it does know alone: they would read as a wider rule. */
export function conditionsWords(conditions: Record<string, unknown>): string | null {
  if (!selects(conditions) || Object.keys(conditions).some((k) => !Object.hasOwn(WORDS, k))) return null;
  const parts = KNOWN.filter((k) => conditions[k] !== undefined).map((k) => WORDS[k](conditions[k]));
  return parts.every((p) => p !== null) ? parts.join("; ") : null;
}

/** What `rule` selects, or null for a rule the server marks unreadable or whose conditions
 *  this dashboard cannot word. */
export function ruleWords(rule: Pick<CopyRule, "conditions" | "readable">): string | null {
  return rule.readable === true ? conditionsWords(rule.conditions) : null;
}

/** The dialog's condition fields. */
export interface ConditionsForm {
  /** "" for any type. */
  type: string;
  keyPrefix: string;
  tagsAll: string[];
  tagsAny: string[];
  pinned: boolean;
  verified: boolean;
  /** The window as typed; "" for none. */
  days: string;
  agent: string;
  /** The served-to condition's readers and days as typed; "" for none. Both or neither. */
  servedReaders: string;
  servedDays: string;
}

export const EMPTY_FORM: ConditionsForm = {
  type: "",
  keyPrefix: "",
  tagsAll: [],
  tagsAny: [],
  pinned: false,
  verified: false,
  days: "",
  agent: "",
  servedReaders: "",
  servedDays: "",
};

/** The conditions the fields state: only the ones that are set. A key prefix and an agent
 *  go as the field holds them: the server stores and matches both as given, so a stored
 *  space at either end is part of the rule, and a save without it would select other keys. */
export function toConditions(form: ConditionsForm): CopyRuleConditions {
  const days = form.days.trim();
  const readers = form.servedReaders.trim();
  const servedDays = form.servedDays.trim();
  return {
    ...(form.type && { memory_type: form.type }),
    ...(form.keyPrefix.trim() && { key_prefix: form.keyPrefix }),
    ...(form.tagsAll.length > 0 && { tags_all: form.tagsAll }),
    ...(form.tagsAny.length > 0 && { tags_any: form.tagsAny }),
    ...(form.pinned && { pinned: true as const }),
    ...(form.verified && { verified: true as const }),
    ...(days && { updated_within_days: Number(days) }),
    ...(form.agent.trim() && { agent: form.agent }),
    ...(readers && servedDays && { served_to: { readers: Number(readers), within_days: Number(servedDays) } }),
  };
}

/** The fields for a readable rule's stored conditions. */
export function formOf(conditions: CopyRuleConditions): ConditionsForm {
  return {
    type: conditions.memory_type ?? "",
    keyPrefix: conditions.key_prefix ?? "",
    tagsAll: conditions.tags_all ?? [],
    tagsAny: conditions.tags_any ?? [],
    pinned: conditions.pinned === true,
    verified: conditions.verified === true,
    days: conditions.updated_within_days === undefined ? "" : String(conditions.updated_within_days),
    agent: conditions.agent ?? "",
    servedReaders: conditions.served_to === undefined ? "" : String(conditions.served_to.readers),
    servedDays: conditions.served_to === undefined ? "" : String(conditions.served_to.within_days),
  };
}

/** The conditions as the server stores them: tags sorted without repeats, keys in order. */
function stored(conditions: Record<string, unknown>): string {
  const body = Object.entries(conditions)
    .map(([k, v]) => [k, Array.isArray(v) ? [...new Set(v)].sort() : v] as const)
    .sort(([a], [b]) => (a < b ? -1 : 1));
  return JSON.stringify(body);
}

/** Whether two bodies select the same memories, as the server compares them: a save of the
 *  same conditions keeps the rule's revision. */
export function sameConditions(a: Record<string, unknown>, b: Record<string, unknown>): boolean {
  return stored(a) === stored(b);
}

// What a preview, a run and a past run say.

/** The server's bounds on one evaluation of a rule (`server/memory/domain/copy_rules.py`):
 *  the source memories it judges, and the undecided proposals a rule holds. */
export const RUN_BOUNDS = { candidates: 1000, pending: 25 } as const;

/** What a row says for a status or a code this dashboard does not know. */
export const UNKNOWN_OUTCOME = "Held back for a reason this dashboard does not know";

/** What a write that failed says, whatever the error. */
export const FAILED_OUTCOME = "Could not be written. Run again to retry.";

/** What a run does with one memory, by the row's status and the code that says why
 *  (`server/memory/api/models_copy_rules.py`). A status that carries no code is worded
 *  under "". `copyRules.test.ts` reads the server's source for both lists. */
export const OUTCOME_WORDS: Record<string, Record<string, string>> = {
  would_apply: { "": "Would be proposed" },
  applied: { "": "Proposed" },
  noop: {
    pending: "Already proposed and undecided",
    deferred: "Waits for room among undecided proposals",
    diverged: "The copy here and the source differ. The copy is kept as it is.",
    stopped_matching: "No longer selected. Its copy stays.",
  },
  refused: {
    collision: "The key is used here by another memory",
    removed: "Its copy was deleted here",
    rejected: "Its copy was rejected here",
    pending_review: "Awaiting review in the source",
    not_served: "Not current in the source",
    sensitive: "Marked highly sensitive",
    redacted: "Redacted",
    type_not_copied: "Profiles and definitions are not copied",
    is_a_copy: "Already a copy from another namespace",
    changed: "Changed while the rule ran. The next run looks again.",
    blacklisted: "Blocked by a guardrail of this namespace",
    held: "The key here is locked",
  },
};

/** What a row says of its memory. A status or code this dashboard does not know reads as
 *  held back, never as proposed. */
export function outcomeWords(status: string, reason: string): string {
  if (status === "failed") return FAILED_OUTCOME;
  const codes = Object.hasOwn(OUTCOME_WORDS, status) ? OUTCOME_WORDS[status] : {};
  return Object.hasOwn(codes, reason) ? codes[reason] : UNKNOWN_OUTCOME;
}

/** A count as the server sends one; anything else counts as none. */
const whole = (v: unknown): number => (typeof v === "number" && Number.isInteger(v) && v > 0 ? v : 0);

type Counts = { noop: unknown; refused: unknown; reasons: Record<string, unknown> | null | undefined };

/** What stands where a count over the source would: the server withheld it from a caller
 *  who does not read the rule's source. A withheld count is never worded as 0. */
export const SOURCE_COUNTS_WITHHELD = "Source counts withheld.";

/** Whether the server withheld the answer's counts over the source. */
export const countsWithheld = (answer: Pick<CopyRuleRun, "source_counts" | "noop" | "refused">): boolean =>
  answer.source_counts === "withheld" || answer.noop === null || answer.refused === null;

/** The memories that wait for room among the rule's undecided proposals. */
const waiting = (counts: Pick<Counts, "reasons">): number => whole(counts.reasons?.deferred);

/** The selected memories a run does not propose, apart from the ones that only wait for
 *  room: the ones it leaves as they are and the ones it does not copy. Null when the
 *  server withheld either count. */
export function heldBack(counts: Counts): number | null {
  if (counts.noop === null || counts.refused === null) return null;
  return Math.max(0, whole(counts.noop) + whole(counts.refused) - waiting(counts));
}

const isAre = (n: number) => (n === 1 ? "is" : "are");

export interface PreviewSummary {
  /** The lines over the rows; a count of zero has no line. */
  lines: string[];
  /** Under the last line when memories are held back: how many each reason holds. */
  reasons: { words: string; count: number }[];
}

/** What a preview says over its rows: what a run would propose, what `namespace` holds
 *  already, what waits for room, and what is held back, by reason. */
export function previewSummary(answer: CopyRuleRun, namespace: string): PreviewSummary {
  const held = heldBack(answer);
  if (held === null || countsWithheld(answer)) return { lines: [SOURCE_COUNTS_WITHHELD], reasons: [] };
  const would = whole(answer.would_apply);
  const copied = whole(answer.already_copied);
  const waits = waiting(answer);
  const undecided = whole(answer.pending);
  const lines = [
    would > 0
      ? `${fmtInt(would)} ${would === 1 ? "memory" : "memories"} would be proposed to ${namespace}'s reviewers.`
      : "Nothing new to propose.",
  ];
  if (copied > 0) lines.push(`${fmtInt(copied)} ${isAre(copied)} already in ${namespace}.`);
  if (waits > 0)
    lines.push(
      `${fmtInt(waits)} ${waits === 1 ? "waits" : "wait"}: a rule holds at most ${RUN_BOUNDS.pending} undecided proposals` +
        (undecided > 0 ? ` and ${fmtInt(undecided)} ${isAre(undecided)} undecided now.` : "."),
    );
  if (held > 0) lines.push(`${fmtInt(held)} ${isAre(held)} held back.`);
  // A count is worded by its code alone: no code is both left as it is and not copied.
  const known = { ...OUTCOME_WORDS.noop, ...OUTCOME_WORDS.refused };
  const counted = Object.entries(answer.reasons ?? {}).filter(([code]) => code !== "deferred");
  const reasons = Object.keys(known)
    .map((code) => ({ words: known[code], count: whole(counted.find(([c]) => c === code)?.[1]) }))
    .filter((r) => r.count > 0);
  const unknown = counted.reduce((sum, [code, n]) => sum + (Object.hasOwn(known, code) ? 0 : whole(n)), 0);
  if (unknown > 0) reasons.push({ words: UNKNOWN_OUTCOME, count: unknown });
  return { lines, reasons: held > 0 ? reasons : [] };
}

/** What a run that wrote says of itself. */
export function runSummary(answer: CopyRuleRun): string {
  const held = heldBack(answer);
  const wrote = `${fmtInt(whole(answer.applied))} proposed. ${fmtInt(whole(answer.failed))} could not be written. `;
  if (held === null || countsWithheld(answer)) return wrote + SOURCE_COUNTS_WITHHELD;
  const waits = waiting(answer);
  return (
    wrote +
    `${fmtInt(held)} ${held === 1 ? "was" : "were"} held back.` +
    (waits > 0 ? ` ${fmtInt(waits)} ${waits === 1 ? "waits" : "wait"} for room among undecided proposals.` : "")
  );
}

/** How many of the counted memories the rows list, when fewer; null when all are listed. A
 *  memory the namespace already holds is counted apart and never listed. */
export function shownOf(answer: CopyRuleRun): string | null {
  const listed = answer.rows.length;
  const counted =
    whole(answer.would_apply) +
    whole(answer.applied) +
    whole(answer.failed) +
    whole(answer.noop) +
    whole(answer.refused);
  if (listed >= counted) return null;
  return answer.dry_run === false
    ? `Showing ${fmtInt(listed)} of ${fmtInt(counted)}, every proposed memory among them.`
    : `Showing the first ${fmtInt(listed)} of ${fmtInt(counted)}.`;
}

const MOST = fmtInt(RUN_BOUNDS.candidates);

/** What a preview cut at the server's bound says: its counts cover the first 1,000. */
export const TRUNCATED = `This rule selects more than ${MOST} memories. The first ${MOST} are counted and the rule cannot be run. Narrow what it selects.`;

/** The Run button's words for `count` memories a run would propose. */
export function proposeLabel(count: number | null): string {
  const n = whole(count);
  return n > 0 ? `Propose ${fmtInt(n)} ${n === 1 ? "memory" : "memories"}` : "Propose memories";
}

/** Why the preview's Run is unavailable to `subject`, or null: the rule's owner runs it,
 *  while it is enabled, when the preview is whole and holds something to propose. An answer
 *  that does not say it is whole, or how many it would propose, enables nothing. */
export function runUnavailable(
  rule: Pick<CopyRule, "owner" | "enabled">,
  subject: string,
  answer: Pick<CopyRuleRun, "truncated" | "would_apply">,
): string | null {
  if (subject === "" || subject !== rule.owner) return `Only its owner, ${rule.owner}, runs this rule.`;
  if (!rule.enabled) return "Enable the rule to run it.";
  if (answer.truncated === null || answer.would_apply === null) return SOURCE_COUNTS_WITHHELD;
  if (answer.truncated !== false) return "Narrow the rule first.";
  return whole(answer.would_apply) > 0 ? null : "Nothing new to propose.";
}

export const whoReads = (namespace: string) =>
  `Everyone who can read ${namespace} can read a proposal before it is decided.`;

export const whoDecides = (namespace: string) =>
  `An administrator of ${namespace} accepts or rejects each one in the review queue: one other than the rule's owner where ${namespace} requires independent review.`;

/** What a run answered by a server that only previews says. */
export const ONLY_PREVIEWS = "Nothing was proposed: this server only previews. Try again in a moment.";

/** The server's words for a run sent while another run of the rule holds its claim, and its
 *  reason for a rule that selects more than a run covers (`server/memory/app/copy_rules.py`;
 *  `copyRules.test.ts` reads both there). */
export const RUN_BUSY = "another run of this copy rule is writing";
export const RUN_TOO_WIDE = "rule_too_wide";

/** The refused runs the dialog words itself; any other refusal is said in the server's words. */
export const RUN_REFUSED = {
  changed: "The rule changed since this preview.",
  busy: "Another run of this rule is in progress. Try again in a moment.",
  wide: `This rule now selects more than ${MOST} memories. Narrow what it selects.`,
} as const;

/** Which of `RUN_REFUSED` a refused run is, or null: the rule was revised or paused since
 *  the preview, another run of it is writing, or it now selects more than a run covers. */
export function runRefusal(e: unknown): keyof typeof RUN_REFUSED | null {
  if (!(e instanceof ApiError)) return null;
  if (e.status === 409) return "changed";
  if (e.detail.reason === RUN_TOO_WIDE) return "wide";
  return e.serverMessage.includes(RUN_BUSY) ? "busy" : null;
}

// What a rule's schedule and its last unattended run say, and what the schedule form sends.

/** The hours in a day. */
const DAY_HOURS = 24;

/** The longest interval a schedule takes, in hours: the upper bound of `schedule_hours` on
 *  `MemoryCopyRuleSetInput` (`server/memory/api/models_copy_rules.py`; `copyRules.test.ts`
 *  reads it there). */
export const SCHEDULE_MAX_HOURS = 720;

/** The label of the row's Schedule switch and of the consent's checkbox. */
export const SCHEDULE_ON = "Run on a schedule";

/** The button that stores what the consent's schedule form holds. */
export const SCHEDULE_LABEL = "Save schedule";

/** The legend of the interval's two fields, and the name of its number field. */
export const SCHEDULE_EVERY = "Every";

/** The units an interval is typed in. A unit's on-screen text is the unit itself. */
export const SCHEDULE_UNITS = ["hours", "days"] as const;
export type ScheduleUnit = (typeof SCHEDULE_UNITS)[number];

/** The accessible name of the unit select, which draws no label. */
export const SCHEDULE_UNIT_NAME = "Hours or days";

/** The largest number the interval's field takes in each unit. */
export const SCHEDULE_UNIT_MAX: Record<ScheduleUnit, number> = {
  hours: SCHEDULE_MAX_HOURS,
  days: SCHEDULE_MAX_HOURS / DAY_HOURS,
};

/** What the interval's field says of a value the server does not take. */
export const SCHEDULE_RANGE = `Enter 1 hour to ${fmtInt(SCHEDULE_UNIT_MAX.days)} days.`;

/** The consent's schedule fields. */
export interface ScheduleForm {
  on: boolean;
  /** The interval as typed. */
  every: string;
  unit: ScheduleUnit;
}

/** The form as the consent opens it: a daily schedule. */
export const DAILY_FORM: ScheduleForm = { on: true, every: "1", unit: "days" };

/** What the form sends as the schedule's hours: 0 with the schedule off, else the interval
 *  typed when it is a whole number from 1 hour to `SCHEDULE_MAX_HOURS`, else null. A value
 *  out of range is never clamped into it: the owner consents to the interval they typed. */
export function scheduleHours(form: ScheduleForm): number | null {
  if (!form.on) return 0;
  const typed = form.every.trim();
  if (!/^\d+$/.test(typed)) return null;
  const hours = Number(typed) * (form.unit === "days" ? DAY_HOURS : 1);
  return hours >= 1 && hours <= SCHEDULE_MAX_HOURS ? hours : null;
}

/** Under the owner's switch: a scheduled run accepts nothing. */
export const SCHEDULE_HINT = "Runs propose; an administrator accepts";

/** Why the owner's switch is off-limits while the rule is paused. */
export const SCHEDULE_NEEDS_ENABLED = "Enable the rule to schedule it.";

/** Above the rules while the deployment makes no scheduled run. */
export const RUNS_OFF = "Scheduled runs are turned off on this deployment. Schedules are kept.";

/** What the Revise dialog says of a rule that holds a schedule. */
export const REVISE_ENDS_SCHEDULE = "Editing the conditions turns the schedule off";

/** What a consent says when the answering server names the schedule among the fields it
 *  does not know (a replica of the build before schedules, during a rolling upgrade). */
export const SCHEDULE_IGNORED =
  "Nothing was scheduled: this server does not store schedules yet. Try again in a moment.";

/** Whether `rule` holds a schedule, live or paused. A rule a server answers without one
 *  holds none. */
export const scheduled = (rule: Pick<CopyRule, "schedule">): boolean => whole(rule.schedule?.every_hours) > 0;

/** A rule's schedule in words: in days when its hours are whole days, else in hours. */
export function scheduleWords(rule: Pick<CopyRule, "schedule" | "enabled">): string {
  const hours = whole(rule.schedule?.every_hours);
  if (hours === 0) return "Not scheduled";
  const days = hours / DAY_HOURS;
  const every =
    days === 1
      ? "Runs daily"
      : Number.isInteger(days)
        ? `Runs every ${fmtInt(days)} days`
        : hours === 1
          ? "Runs every hour"
          : `Runs every ${fmtInt(hours)} hours`;
  return rule.enabled ? every : `${every}; paused`;
}

/** Why the previewed rule cannot be scheduled, or null: the preview is whole. A preview with
 *  nothing new to propose can be: a schedule is for what matches later. */
export function scheduleUnavailable(answer: Pick<CopyRuleRun, "truncated">): string | null {
  if (answer.truncated === null) return SOURCE_COUNTS_WITHHELD;
  return answer.truncated === false ? null : "Narrow the rule first.";
}

/** What the last run proposed, with the writes that failed when there were any. */
export function lastRunCounts(run: Pick<CopyRuleLastRun, "applied" | "failed">): string {
  const failed = whole(run.failed);
  return `proposed ${fmtInt(whole(run.applied))}` + (failed > 0 ? `, ${fmtInt(failed)} could not be written` : "");
}

/** The rule's undecided proposals when its last run ended. */
export const undecidedWords = (run: Pick<CopyRuleLastRun, "pending">) => `Undecided: ${fmtInt(whole(run.pending))}`;

/** Why a run was refused, by its code (`RUN_REASONS` in
 *  `server/memory/domain/copy_rules.py`; `copyRules.test.ts` reads the codes there). */
const RUN_STOPPED: Record<string, string> = {
  owner_lost_access: "Stopped: the owner no longer reads the source or writes here by a grant.",
  owner_revoked: "Stopped: the owner's sign-in was revoked or deactivated after they scheduled it.",
  restricted: "Stopped: a scheduled run never reads a restricted namespace.",
  rule_too_wide: `Stopped: the rule selects more than ${MOST} memories. Narrow it.`,
  usage_unavailable: "Stopped: read receipts are off, so the served-to condition cannot be checked.",
  conditions_unreadable: "Stopped: this server cannot read what the rule selects.",
};

/** A failed run is tried again whatever its code; one code says what failed. */
const RUN_FAILED = "Failed. It is tried again within the hour.";
const RUN_FAILED_BY: Record<string, string> = {
  standing_unverified: "Failed: the owner's access could not be checked. It is tried again within the hour.",
};

/** What the last run's outcome and reason say under its line; null for a run that ran,
 *  whose line says what it proposed. A null reason is one the server withheld from a viewer
 *  who neither owns the rule nor reads its source: it is said so, never guessed from the
 *  outcome. A refused run's code, or an outcome, this dashboard does not know is said with
 *  the code. */
export function runWords(outcome: string, reason: string | null | undefined): string | null {
  const unknown = (code: string) => `Stopped for a reason this dashboard does not know (${code}).`;
  if (outcome === "ran") return null;
  if (outcome === "waiting")
    return `Waiting: ${RUN_BOUNDS.pending} proposals undecided. Decide some and the next run proposes more.`;
  if (outcome !== "refused" && outcome !== "failed") return unknown(outcome);
  if (reason == null) return "Stopped. The reason is shown to the rule's owner and to readers of the source.";
  if (outcome === "failed") return Object.hasOwn(RUN_FAILED_BY, reason) ? RUN_FAILED_BY[reason] : RUN_FAILED;
  return Object.hasOwn(RUN_STOPPED, reason) ? RUN_STOPPED[reason] : unknown(reason || outcome);
}

/** One preview's or run's record, as Past runs lists it. */
export interface PastRun {
  rule: string;
  revision: number;
  /** True only for a record that says it wrote. */
  run: boolean;
  /** What started a run (`manual`, `schedule` or `request`); null for a record that does
   *  not say. */
  trigger: string | null;
  /** The owner on whose authority a run was made; null for a record that does not say. */
  authorizedBy: string | null;
  /** What the run proposed, or what the preview would have; null when the record
   *  withholds it. */
  proposed: number | null;
  /** Null when the record withholds it. */
  held: number | null;
  failed: number;
  /** True when the server withheld the counts of the rule's source namespace: the
   *  reader does not read that namespace. */
  withheld: boolean;
}

/** What a cell of Past runs reads for a count the record withholds, and the mark such a
 *  record's subject carries as `source_counts`. */
export const WITHHELD = "withheld";

/** What the record of a preview or a run says, from its audit subject; null for a subject
 *  this dashboard cannot read, whose row then shows when and by whom alone. A record
 *  without its source counts still says its rule and revision, and what a run proposed
 *  into this namespace. */
export function pastRun(subject: Record<string, unknown>): PastRun | null {
  const count = (field: string) => {
    const v = subject[field];
    return typeof v === "number" && Number.isInteger(v) && v >= 0 ? v : null;
  };
  const text = (field: string) => {
    const v = subject[field];
    return isText(v) ? v : null;
  };
  const rule = subject.rule_id;
  const revision = count("revision");
  const run = subject.dry_run === false;
  if (typeof rule !== "string" || rule === "" || revision === null) return null;
  // Every reader of the namespace reads the two, with or without the source's counts.
  const made = { trigger: text("trigger"), authorizedBy: text("authorized_by") };
  const failed = count("failed") ?? 0;
  if (subject.source_counts === WITHHELD) {
    const applied = run ? count("applied") : null;
    if (run && applied === null) return null;
    return { rule, revision, run, ...made, proposed: applied, held: null, failed, withheld: true };
  }
  const noop = count("noop");
  const refused = count("refused");
  const proposed = count(run ? "applied" : "would_apply");
  if (noop === null || refused === null || proposed === null) return null;
  const reasons = isRecord(subject.reasons) ? subject.reasons : {};
  const held = heldBack({ noop, refused, reasons });
  return { rule, revision, run, ...made, proposed, held, failed, withheld: false };
}

/** A past record's kind: a preview, the owner's own run (a record that names no trigger
 *  is one), a run the schedule started, or one a service account asked for. */
export function pastKind(past: Pick<PastRun, "run" | "trigger">): string {
  if (!past.run) return "Preview";
  return past.trigger === "schedule" ? "Scheduled" : past.trigger === "request" ? "Requested" : "Run";
}

/** Who a past record's By names: the owner on whose authority the run was made when the
 *  record says, else `actor`, who made the call; and for a run a service account asked
 *  for, that account beside the owner. */
export function pastBy(past: PastRun | null, actor: string): { authorizer: string; requester: string | null } {
  return {
    authorizer: past?.authorizedBy ?? actor,
    requester: past?.trigger === "request" && past.authorizedBy !== null && actor !== "" ? actor : null,
  };
}

/** A past record's count of proposals: a preview proposed none, so its count says so. */
export const pastProposed = (past: PastRun) => {
  if (past.proposed === null) return WITHHELD;
  return past.run ? fmtInt(past.proposed) : `${fmtInt(past.proposed)} would be`;
};

/** What Past runs says with no record in its window of `days`. */
export const noPastRuns = (days: number) => `No previews or runs in the last ${fmtInt(days)} days.`;
