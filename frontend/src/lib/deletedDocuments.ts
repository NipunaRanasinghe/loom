// The words of a removal and of what it does to the decisions mined from the documents:
// the Library's delete, bulk delete and Recently deleted rows, the move dialog, a source's
// retirement and details, and the restore notice. Pure: no request, no state.
import type { KnowledgeEntry, KnowledgeRestoreResult } from "../api";
import type { CascadeCounts } from "../api/assistant";
import { parseChTime } from "./chTime";
import { utcDate } from "./format";
import { causeBy, causeWords } from "./legalHolds";

/** What removing documents would do to the decisions mined from them: those retired, and
 *  those a person stood behind that stay. */
export interface Effects {
  unfrozen: number;
  frozen: number;
}

const plural = (n: number, one: string, many = `${one}s`) => `${n.toLocaleString()} ${n === 1 ? one : many}`;

/** A document named in words: its title, else its address. */
export function labelOf(row: Pick<KnowledgeEntry, "title" | "source_uri">): string {
  return row.title || row.source_uri;
}

/** "{n} decisions mined from {it} will be retired; {k} a person kept stays." with either
 *  part alone when the other is zero; '' when both are. `marked` adds that a kept one is
 *  marked 'Source gone'. */
function decisionsSentence(e: Effects, it: "it" | "them", marked: boolean): string {
  const retired = e.unfrozen > 0 ? `${plural(e.unfrozen, "decision")} mined from ${it} will be retired` : "";
  const one = e.frozen === 1;
  const kept =
    e.frozen > 0
      ? `${retired ? e.frozen.toLocaleString() : plural(e.frozen, "decision")} a person kept ${one ? "stays" : "stay"}${
          marked ? ` and ${one ? "is" : "are"} marked 'Source gone'` : ""
        }`
      : "";
  if (!retired && !kept) return "";
  return `${[retired, kept].filter(Boolean).join("; ")}.`;
}

/** The confirm's message for one document's delete. `effects` null (the read failed, or
 *  the server does not know it): what a delete does without the decisions. `source`: the
 *  source whose copy it is, which writes it again at its next sync. */
export function deleteMessage(effects: Effects | null, source: string | null, excludeItem: string): string {
  const parts = ["Its chunks leave search at once."];
  if (effects === null) {
    parts.push("Undo on the notice that follows brings it back; its uploaded file may not come back.");
  } else {
    const said = decisionsSentence(effects, "it", true);
    if (said) parts.push(said);
    if (effects.unfrozen > 0) {
      parts.push(
        "A copy is kept for 89 days.",
        `Restoring it within 14 days also brings back its ${plural(effects.unfrozen, "decision")}; after that, only the document comes back.`,
      );
    } else {
      parts.push("A copy is kept for 89 days; restore it from Recently deleted.");
    }
  }
  if (source) parts.push(`${source} writes it again at its next sync. To keep it out, use ${excludeItem} instead.`);
  return parts.join(" ");
}

/** The confirm's message for a bulk delete, `fromSources` of the documents a source's
 *  copies. `effects` null: what a bulk delete does without the decisions. */
export function bulkDeleteMessage(effects: Effects | null, fromSources: number, excludeItem: string): string {
  const parts: string[] = [];
  if (effects === null) {
    parts.push(
      "Their chunks leave search at once. A bulk delete has no Undo here: each document can be restored from Recently deleted, though its uploaded file may not come back.",
    );
  } else {
    const said = decisionsSentence(effects, "them", false);
    parts.push(said || "Their chunks leave search at once.");
    parts.push(
      effects.unfrozen > 0
        ? "Restore the documents from Recently deleted within 89 days; restoring within 14 days also brings back their decisions."
        : "Restore the documents from Recently deleted within 89 days.",
    );
  }
  if (fromSources > 0) {
    parts.push(
      `${fromSources.toLocaleString()} of them came from sources, which write them again at their next sync. To keep one out, use ${excludeItem} on its row instead.`,
    );
  }
  return parts.join(" ");
}

/** The confirm's title for a bulk delete. */
export function bulkDeleteTitle(count: number): string {
  return `Delete ${plural(count, "document")}?`;
}

/** What a move adds to its confirm: the decisions mined from the documents here are
 *  retired, and those a person kept stay. '' with nothing mined or the effects unread. */
export function moveEffects(effects: Effects | null, place: string, count: number): string {
  if (!effects || (effects.unfrozen === 0 && effects.frozen === 0)) return "";
  const it = count === 1 ? "it" : "them";
  const parts: string[] = [];
  if (effects.unfrozen > 0) {
    parts.push(
      `${plural(effects.unfrozen, "decision")} mined from ${it} here will be retired, and can be restored from Memories → Recently deleted for 14 days. ${place} mines ${it} again if its mining is on.`,
    );
  }
  if (effects.frozen > 0) {
    parts.push(
      `${plural(effects.frozen, "decision")} a person kept ${effects.frozen === 1 ? "stays" : "stay"} here, marked 'Source gone'.`,
    );
  }
  return parts.join(" ");
}

/** What a source's retirement with its documents does to their decisions; '' when the
 *  server sent no count or none was mined. */
export function retireEffects(decisions: Effects | undefined): string {
  if (!decisions) return "";
  const said = decisionsSentence(decisions, "them", false);
  if (!said) return "";
  return `${said} The documents can be restored for 89 days${
    decisions.unfrozen > 0 ? "; restoring within 14 days also brings back their decisions" : ""
  }.`;
}

/** "Decisions after removals: 3 retired · 1 deleted for good · 2 kept by a person"; '' when
 *  every count is zero or none was sent. */
export function cascadeLine(c: CascadeCounts | null | undefined): string {
  if (!c || (c.retired === 0 && c.deleted === 0 && c.kept === 0)) return "";
  return `Decisions after removals: ${c.retired.toLocaleString()} retired · ${c.deleted.toLocaleString()} deleted for good · ${c.kept.toLocaleString()} kept by a person`;
}

/** What a restore brings back of a deleted document's decisions, beside its Restore: "· 4
 *  decisions come back if restored by Dec 17, 2026", "· its decisions won't come back", or
 *  ''. */
export function decisionsPart(row: KnowledgeEntry): string {
  const n = row.decisions_restorable ?? 0;
  if (n > 0) {
    const until = utcDate(row.decisions_restorable_until);
    const verb = n === 1 ? "comes" : "come";
    return ` · ${plural(n, "decision")} ${verb} back if restored${until ? ` by ${until}` : ""}`;
  }
  return (row.decisions_retired ?? 0) > 0 ? " · its decisions won't come back" : "";
}

/** The source whose retention the server judged for a row: its first `source:` tag, by
 *  name, else the source its reason names. */
export function retentionSource(row: Pick<KnowledgeEntry, "tags" | "deleted_source">): string {
  const names = (row.tags ?? [])
    .filter((t) => t.startsWith("source:"))
    .map((t) => t.slice("source:".length))
    .sort();
  return names[0] ?? row.deleted_source ?? "";
}

/** Why a row past its source's retention can't be restored. */
export function pastRetentionReason(row: Pick<KnowledgeEntry, "tags" | "deleted_source" | "retention_days">): string {
  return `Past ${retentionSource(row)}'s ${row.retention_days ?? 0}-day retention: restoring it would delete it for good at the next retention pass`;
}

/** A namespace in words (`placeLabel`), for where a move took a row. */
type NameOf = (namespace: string) => string;
const asIs: NameOf = (namespace) => namespace;

/** A Recently deleted row's line: when and why it was deleted, and by whom, and with a
 *  Restore what comes back of its decisions. A row past its source's retention says so in
 *  place of the decisions, which no restore brings back. */
export function deletedLine(row: KnowledgeEntry, nameOf: NameOf = asIs): string {
  if (row.past_retention)
    return `${reasonLine({ ...row, decisions_restorable: 0, decisions_retired: 0 }, nameOf)} · ${pastRetentionReason(row)}`;
  return reasonLine(row, nameOf);
}

function reasonLine(row: KnowledgeEntry, nameOf: NameOf): string {
  const day = utcDate(row.deleted_at);
  const on = day ? ` ${day}` : "";
  const who = row.deleted_by ? ` by ${row.deleted_by}` : "";
  const source = row.deleted_source ?? "";
  switch (row.deleted_reason) {
    case "moved":
      return `Moved to ${row.moved_to ? nameOf(row.moved_to) : "another namespace"}${day ? ` on ${day}` : ""}${who}`;
    case "excluded":
      return `Excluded from ${source}${day ? ` on ${day}` : ""}${who}`;
    case "source_retired":
      return `Deleted${on}${who} · ${causeWords("source_retired")}: ${source} was removed${decisionsPart(row)}`;
    case "store_retired":
      return `Deleted${on} · ${causeWords("store_retired")}: ${source} no longer lists it${decisionsPart(row)}`;
    case "copy_expired":
      return `Deleted${on} · ${causeWords("copy_expired")}: ${source}'s connection expired or lost access${decisionsPart(row)}`;
    default:
      return `Deleted${on}${who}${decisionsPart(row)}`;
  }
}

/** A Recently deleted row's button: Restore, Restore… with a confirm first (its source may
 *  delete it again), or Let back in… for a copy its source's exclusion list names (a
 *  restored copy would be retired again at the source's next claim). `disabled` keeps the
 *  row's button, unavailable, with the reason: a restore past its source's retention
 *  would be deleted for good at the next retention pass, and a moved document is restored
 *  from the place it went to, never here (it would be live in both places). */
export type DeletedAction =
  | { kind: "restore" }
  | { kind: "confirm"; confirm: { title: string; message: string; confirmLabel: string } }
  | { kind: "let-in"; source: string }
  | { kind: "disabled"; reason: string; letIn: boolean };

/** Where a moved row is restored from: the place it went to, named when the caller reads it. */
function movedBack(where: string): string {
  return where
    ? `A move took it to ${where}: restore it from ${where}'s Recently deleted, or move it back.`
    : "A move took it to another place: restore it from that place's Recently deleted, or move it back.";
}

export function deletedAction(row: KnowledgeEntry, nameOf: NameOf = asIs): DeletedAction {
  const source = row.deleted_source ?? "";
  const label = labelOf(row);
  if (row.past_retention)
    return { kind: "disabled", reason: pastRetentionReason(row), letIn: row.deleted_reason === "excluded" && !!source };
  if (row.deleted_reason === "excluded" && source) return { kind: "let-in", source };
  if (row.deleted_reason === "moved")
    return { kind: "disabled", reason: movedBack(row.moved_to ? nameOf(row.moved_to) : ""), letIn: false };
  if (row.deleted_reason === "store_retired") {
    return {
      kind: "confirm",
      confirm: {
        title: `Restore ${label}?`,
        message: `${source} no longer lists it, so its next sync may delete it again.`,
        confirmLabel: "Restore",
      },
    };
  }
  if (row.deleted_reason === "copy_expired") {
    return {
      kind: "confirm",
      confirm: {
        title: `Restore ${label}?`,
        message: `${source}'s next sync imports a fresh copy once its access is verified, and may delete this one.`,
        confirmLabel: "Restore",
      },
    };
  }
  return { kind: "restore" };
}

/** The notice of a restore that came back: the document, and what came back of the
 *  decisions the cascade retired for it. */
export function restoreToast(
  label: string,
  answer: Pick<KnowledgeRestoreResult, "decisions_restored" | "decisions_not_restored">,
): string {
  const restored = answer.decisions_restored ?? 0;
  const replaced = answer.decisions_not_restored?.replaced ?? 0;
  const expired = answer.decisions_not_restored?.expired ?? 0;
  const t = restored + replaced + expired;
  if (t === 0) return `Restored ${label}`;
  if (restored === t) return `Restored ${label} and its ${plural(t, "decision")}`;
  if (replaced > 0) {
    return `Restored ${label} and ${restored.toLocaleString()} of its ${plural(t, "decision")}; ${replaced.toLocaleString()} ${replaced === 1 ? "was" : "were"} replaced since.`;
  }
  if (expired === t) {
    return `Restored ${label}. Its ${plural(t, "decision")} ${t === 1 ? "was" : "were"} retired more than 14 days ago and won't come back.`;
  }
  return `Restored ${label} and ${restored.toLocaleString()} of its ${plural(t, "decision")}; ${expired.toLocaleString()} ${expired === 1 ? "was" : "were"} retired more than 14 days ago.`;
}

/** Why a document deleted for good cannot be restored, with what removed it (the Library
 *  reads no source list, so a store reads "the source"). */
export function purgedText(label: string, cause: string | undefined, purgedAt: string | null | undefined): string {
  const by = causeBy(cause ?? "");
  const day = utcDate(purgedAt);
  return day
    ? `${label} was deleted for good ${by} on ${day}, so it can't be restored.`
    : `${label} was deleted for good ${by}, so it can't be restored.`;
}

/** The trace a privacy purge's tombstone carries, and that of every cascade tombstone. */
export const CASCADE_PRIVACY_TRACE = "decision_cascade:privacy:";
export const CASCADE_TRACE = "decision_cascade:";

/** A decision the cascade deleted for good (its document was removed for privacy), one it
 *  retired (restorable), or neither. */
export function cascadeKind(sourceTrace: string | undefined): "privacy" | "retired" | null {
  if (!sourceTrace) return null;
  if (sourceTrace.startsWith(CASCADE_PRIVACY_TRACE)) return "privacy";
  if (sourceTrace.startsWith(CASCADE_TRACE)) return "retired";
  return null;
}

/** The deleted document each restorable decision id maps to, from pages of `deleted_only`.
 *  A document past its source's retention maps none: its restore would be deleted for good. */
export function documentsOfDecisions(rows: KnowledgeEntry[]): Map<string, KnowledgeEntry> {
  const out = new Map<string, KnowledgeEntry>();
  for (const r of rows) {
    if (r.past_retention) continue;
    for (const id of r.decisions_restorable_ids ?? []) if (!out.has(id)) out.set(id, r);
  }
  return out;
}

/** Whether another page of deleted documents may still hold a decision a restore brings
 *  back: the last row read was deleted less than 14 days ago. */
export function newerThanRestoreWindow(rows: KnowledgeEntry[], now = Date.now()): boolean {
  const last = rows.at(-1)?.deleted_at;
  if (!last) return false;
  const at = parseChTime(last);
  return at !== null && now - at.getTime() < 14 * 24 * 3600 * 1000;
}
