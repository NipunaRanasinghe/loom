import {
  isSingleUser,
  type SkillDetail,
  type SkillForkedFrom,
  type SkillHistoryEntry,
  type SkillSaveResponse,
  type SkillSource,
  type WhoAmI,
} from "../../api";
import { errorToastMs, toast } from "../../components/Toast";
import { relativeTime, sentenceCase } from "../../lib/format";
import { displaySubject } from "../../lib/grantSubject";
import type { AppState } from "../../lib/state";

/** Who saved a revision, as a name: the server records `kind:subject`. Here rather than
 *  from the tasks client's module, which the Skills page would load for this one line. */
export function authorName(author: string): string {
  return displaySubject(author.replace(/^(human|process):/, ""));
}

/** "Revision 3 by alice, saved 2h ago": a revision, who saved it and when, each part when
 *  the server answered it. */
export function revisionLine(revision: number, author: string, savedAt: string | null): string {
  const by = author ? ` by ${authorName(author)}` : "";
  const when = relativeTime(savedAt);
  return `Revision ${revision}${by}${when ? `, saved ${when}` : ""}`;
}

/** The address of a skill's page on Changes at one revision: where a draft is read and
 *  decided. */
export const reviewQuery = (namespace: string, name: string, revision: number) => ({
  skill: `${namespace}/${name}`,
  revision: String(revision),
  tab: "changes",
});

/** A line with its first letter in lower case, for the middle of a sentence. */
export const lowerFirst = (line: string) => line.charAt(0).toLowerCase() + line.slice(1);

/** The page's word for each state of a revision, and what the two less plain ones mean. A
 *  rejected revision reads "Sent back", as the button that rejects it does. */
const REVISION_STATE: Record<string, { label: string; means?: string }> = {
  draft: { label: "Waiting for review" },
  published: { label: "Published" },
  rejected: { label: "Sent back" },
  superseded: { label: "Superseded", means: "Replaced by a newer published revision." },
  withdrawn: { label: "Withdrawn", means: "Was published before the skill was archived." },
};

/** The word for a revision's state; a state a later build answers shows as it is named. */
export function revisionState(state: string): { label: string; means?: string } {
  return REVISION_STATE[state] ?? { label: sentenceCase(state) };
}

/** The notice above a revision's text: the server's, in the page's one word for a revision
 *  that was sent back, which the server's notice calls rejected. The rest stands as the
 *  server wrote it: what the namespace token in the text names is said nowhere else. */
export function revisionNotice(detail: SkillDetail): string {
  return detail.notice.replace(/^(Revision \d+) was rejected:/, "$1 was sent back:");
}

/** The page's word for each act of a skill's history. */
const ACT: Record<string, string> = {
  save: "Saved",
  publish: "Published",
  reject: "Sent back",
  archive: "Archived",
  delete: "Deleted",
};

/** The word for an act; one a later build records shows as it is named. */
export const actLabel = (act: string) => ACT[act] ?? sentenceCase(act);

/** The last decision recorded on `revision`: its publish, its rejection or the archive
 *  that stopped it being served. Null when no decision names it. */
export function lastDecision(detail: SkillDetail, revision: number): SkillHistoryEntry | null {
  const decisions = (detail.history ?? []).filter(
    (h) => h.revision === revision && (h.act === "publish" || h.act === "reject" || h.act === "archive"),
  );
  return decisions.at(-1) ?? null;
}

/** A declared source in one line, or "" for a revision that declares none. */
export function sourceLine(source: SkillSource | undefined): string {
  if (!source) return "";
  const commit = source.commit ? `at ${source.commit.slice(0, 12)}` : "";
  return [source.repo, source.path, commit].filter(Boolean).join(" ");
}

type SourceLabel = "Built into this server" | "Repository-backed" | "Loom-managed";

/** Where the text of the revision a read answered lives. The kind is read first: a built-in
 *  answers a source too, its tracked path at the serving build's commit. A revision whose
 *  answer holds no origin declares no repository. */
export function sourceLabel(detail: SkillDetail): SourceLabel {
  if (detail.kind === "builtin") return "Built into this server";
  return sourceLine(detail.origin?.source) ? "Repository-backed" : "Loom-managed";
}

/** How the text under each `sourceLabel` changes; a name in backticks is code. */
const SOURCE_NOTE: Record<SourceLabel, string> = {
  "Built into this server": "Changes with the server's version.",
  "Repository-backed":
    "Loom does not fetch the repository: the text changes only when someone saves it. Two saves from one revision conflict.",
  "Loom-managed":
    "No repository was declared for this revision (`--source-repo` declares one). The text changes only by a save here.",
};

/** The sentence under a revision's `sourceLabel`. */
export const sourceNote = (detail: SkillDetail) => SOURCE_NOTE[sourceLabel(detail)];

/** Where a forked revision's text came from. `lead` is the words before the original's
 *  name, or the whole sentence when the server withholds the original. `changed` says the
 *  revision's text is no longer the original's. */
export interface Lineage {
  lead: string;
  original: SkillForkedFrom | null;
  changed: boolean;
}

/** The lineage of the revision a read answered, or null for one that is no fork. The two
 *  hashes of the answer say whether the text changed: the page reads no other skill for it. */
export function lineageLine(detail: SkillDetail): Lineage | null {
  const original = detail.forked_from ?? null;
  if (original === null)
    return detail.forked
      ? { lead: "A fork. The original is in a namespace you cannot read.", original, changed: false }
      : null;
  const changed = detail.content_sha256 !== original.content_sha256;
  return { lead: changed ? "Changed since it was forked from" : "Forked from", original, changed };
}

/** The single user of a server only this machine reaches, with sign-in off: the one person
 *  there, who publishes its own drafts (`isSingleUser`). */
export const singleUser = (whoami: WhoAmI | null) => whoami?.authenticated === false && isSingleUser();

/** A server without sign-in that anyone else may reach: its callers are no person, so
 *  nothing is published there. */
export const signInOff = (whoami: WhoAmI | null) => whoami?.authenticated === false && !isSingleUser();

/** What a server without sign-in does with a saved skill. */
export const STAYS_DRAFT = "This server runs without sign-in, so skills saved here stay drafts.";

/** Why a draft may have nobody to publish it, and what fixes it, by the code the server
 *  answers (`no_publisher`). The command line prints the same sentences
 *  (`no_publisher_line` in sdk/python/loom/cli_skill.py). */
const NO_PUBLISHER: Record<string, (namespace: string) => string> = {
  sign_in_off: () =>
    "Nobody can publish this draft: the server runs without sign-in, so no caller is a person. Turn sign-in on.",
  no_other_admin: (namespace) =>
    `No other administrator of ${namespace} holds a grant, so this draft may have nobody to publish it. Grant the admin role to a second person; an administrator whose token carries the role can publish it now.`,
};

/** The sentence for a `no_publisher` code; "" for no code, and for one a later server
 *  answers that this page has no words for. */
export function noPublisherLine(code: string | undefined, namespace: string): string {
  return code && Object.hasOwn(NO_PUBLISHER, code) ? NO_PUBLISHER[code](namespace) : "";
}

/** What becomes of a revision sent for review: who reads it, and who publishes it. Who
 *  may publish it depends on the namespace's review rule, which the save's answer names. */
export function reviewLine(whoami: WhoAmI | null, namespace: string): string {
  if (signInOff(whoami)) return STAYS_DRAFT;
  if (singleUser(whoami))
    return "You publish this draft yourself: this server has one user, so no other administrator reviews it.";
  return `The revision becomes visible to the writers of ${namespace}. It is served once an administrator of ${namespace}, signed in as a person, publishes it.`;
}

/** The toast of a save that stored a draft, after `lead` ("Saved revision 2 of x as a
 *  draft"): it is not served yet, and who may publish it, as the server answered it. */
export function draftSavedLine(lead: string, answer: SkillSaveResponse, namespace: string): string {
  if (answer.self_publish) return `${lead}, not served yet. You can publish it now.`;
  const names = (answer.publishers ?? []).map(displaySubject);
  if (names.length > 0) {
    const either = names.length > 1 ? `${names.slice(0, -1).join(", ")} or ${names.at(-1)}` : names[0];
    return `${lead}, not served yet; ${either} can publish it.`;
  }
  const none = noPublisherLine(answer.no_publisher, namespace);
  return `${lead}, not served yet.${none ? ` ${none}` : ""}`;
}

/** The toast of a save that stored a draft. When the caller may publish it themselves, its
 *  action opens the draft on Changes, where Publish is. */
export function savedToast(answer: SkillSaveResponse, namespace: string, navigate: AppState["navigate"]): void {
  const line = draftSavedLine(`Saved revision ${answer.revision} of ${answer.name} as a draft`, answer, namespace);
  const open = () => navigate("skills", { query: reviewQuery(namespace, answer.name, answer.revision) });
  toast(line, "ok", {
    durationMs: errorToastMs(line),
    ...(answer.self_publish ? { action: { label: "Open draft", run: open } } : {}),
  });
}
