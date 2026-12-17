import { describe, expect, it } from "vitest";
import type { KnowledgeEntry } from "../api";
import {
  bulkDeleteMessage,
  cascadeKind,
  cascadeLine,
  decisionsPart,
  deleteMessage,
  deletedAction,
  deletedLine,
  documentsOfDecisions,
  moveEffects,
  newerThanRestoreWindow,
  purgedText,
  restoreToast,
  retireEffects,
} from "./deletedDocuments";

const EXCLUDE = "Exclude from its source…";

function row(over: Partial<KnowledgeEntry> = {}): KnowledgeEntry {
  return {
    source_uri: "docs/q4-review.md",
    title: "Q4 review",
    tags: [],
    ingested_at: "2026-11-01T10:00:00Z",
    chunk_count: 0,
    superseded: true,
    deleted_at: "2026-12-03T14:12:00Z",
    deleted_reason: "person",
    deleted_source: "",
    deleted_by: "",
    decisions_retired: 0,
    decisions_restorable: 0,
    decisions_restorable_until: null,
    decisions_restorable_ids: [],
    ...over,
  };
}

describe("a delete's confirm", () => {
  it("says what a delete does when the decisions could not be read", () => {
    expect(deleteMessage(null, null, EXCLUDE)).toBe(
      "Its chunks leave search at once. Undo on the notice that follows brings it back; its uploaded file may not come back.",
    );
  });

  it("names no decision when none was mined", () => {
    expect(deleteMessage({ unfrozen: 0, frozen: 0 }, null, EXCLUDE)).toBe(
      "Its chunks leave search at once. A copy is kept for 89 days; restore it from Recently deleted.",
    );
  });

  it("counts the decisions retired and those a person kept", () => {
    expect(deleteMessage({ unfrozen: 3, frozen: 1 }, null, EXCLUDE)).toBe(
      "Its chunks leave search at once. 3 decisions mined from it will be retired; 1 a person kept stays and is marked 'Source gone'. A copy is kept for 89 days. Restoring it within 14 days also brings back its 3 decisions; after that, only the document comes back.",
    );
    expect(deleteMessage({ unfrozen: 1, frozen: 0 }, null, EXCLUDE)).toBe(
      "Its chunks leave search at once. 1 decision mined from it will be retired. A copy is kept for 89 days. Restoring it within 14 days also brings back its 1 decision; after that, only the document comes back.",
    );
    expect(deleteMessage({ unfrozen: 0, frozen: 2 }, null, EXCLUDE)).toBe(
      "Its chunks leave search at once. 2 decisions a person kept stay and are marked 'Source gone'. A copy is kept for 89 days; restore it from Recently deleted.",
    );
  });

  it("points a source's copy to its exclusion", () => {
    expect(deleteMessage({ unfrozen: 0, frozen: 0 }, "drive", EXCLUDE)).toMatch(
      / drive writes it again at its next sync\. To keep it out, use Exclude from its source… instead\.$/,
    );
  });
});

describe("a bulk delete's confirm", () => {
  it("counts the decisions and the sources' copies", () => {
    expect(bulkDeleteMessage({ unfrozen: 4, frozen: 2 }, 3, EXCLUDE)).toBe(
      "4 decisions mined from them will be retired; 2 a person kept stay. Restore the documents from Recently deleted within 89 days; restoring within 14 days also brings back their decisions. 3 of them came from sources, which write them again at their next sync. To keep one out, use Exclude from its source… on its row instead.",
    );
  });

  it("falls back without the decisions", () => {
    expect(bulkDeleteMessage(null, 0, EXCLUDE)).toMatch(/^Their chunks leave search at once\./);
    expect(bulkDeleteMessage({ unfrozen: 0, frozen: 0 }, 0, EXCLUDE)).toBe(
      "Their chunks leave search at once. Restore the documents from Recently deleted within 89 days.",
    );
  });
});

describe("a move and a source's retirement", () => {
  it("says what a move does to the decisions here", () => {
    expect(moveEffects({ unfrozen: 2, frozen: 1 }, "Specs", 1)).toBe(
      "2 decisions mined from it here will be retired, and can be restored from Memories → Recently deleted for 14 days. Specs mines it again if its mining is on. 1 decision a person kept stays here, marked 'Source gone'.",
    );
    expect(moveEffects({ unfrozen: 0, frozen: 0 }, "Specs", 1)).toBe("");
    expect(moveEffects(null, "Specs", 2)).toBe("");
  });

  it("says what retiring a source's documents does to their decisions", () => {
    expect(retireEffects({ unfrozen: 5, frozen: 1 })).toBe(
      "5 decisions mined from them will be retired; 1 a person kept stays. The documents can be restored for 89 days; restoring within 14 days also brings back their decisions.",
    );
    expect(retireEffects({ unfrozen: 0, frozen: 0 })).toBe("");
    expect(retireEffects(undefined)).toBe("");
  });

  it("says what the cascade did, or nothing at zero", () => {
    expect(cascadeLine({ retired: 3, deleted: 1, kept: 2 })).toBe(
      "Decisions after removals: 3 retired · 1 deleted for good · 2 kept by a person",
    );
    expect(cascadeLine({ retired: 0, deleted: 0, kept: 0 })).toBe("");
    expect(cascadeLine(null)).toBe("");
  });
});

describe("a Recently deleted row", () => {
  it("words every reason", () => {
    expect(deletedLine(row({ deleted_by: "ana" }))).toBe("Deleted Dec 3, 2026 by ana");
    expect(deletedLine(row({ deleted_reason: "" }))).toBe("Deleted Dec 3, 2026");
    expect(deletedLine(row({ deleted_reason: "moved", deleted_by: "ana" }))).toBe(
      "Moved to another namespace on Dec 3, 2026 by ana",
    );
    expect(deletedLine(row({ deleted_reason: "excluded", deleted_source: "board-calls" }))).toBe(
      "Excluded from board-calls on Dec 3, 2026",
    );
    expect(deletedLine(row({ deleted_reason: "source_retired", deleted_source: "board-calls" }))).toBe(
      "Deleted Dec 3, 2026 · source retired: board-calls was removed",
    );
    expect(deletedLine(row({ deleted_reason: "store_retired", deleted_source: "board-calls" }))).toBe(
      "Deleted Dec 3, 2026 · gone from the source: board-calls no longer lists it",
    );
    expect(deletedLine(row({ deleted_reason: "copy_expired", deleted_source: "board-calls" }))).toBe(
      "Deleted Dec 3, 2026 · copy expired: board-calls's connection expired or lost access",
    );
  });

  it("says what comes back of the decisions", () => {
    expect(decisionsPart(row())).toBe("");
    expect(
      decisionsPart(
        row({ decisions_retired: 4, decisions_restorable: 4, decisions_restorable_until: "2026-12-17T14:12:00Z" }),
      ),
    ).toBe(" · 4 decisions come back if restored by Dec 17, 2026");
    expect(decisionsPart(row({ decisions_restorable: 1, decisions_restorable_until: "2026-12-17T14:12:00Z" }))).toBe(
      " · 1 decision comes back if restored by Dec 17, 2026",
    );
    expect(decisionsPart(row({ decisions_retired: 2 }))).toBe(" · its decisions won't come back");
    // An excluded copy offers no Restore: no decisions part.
    expect(deletedLine(row({ deleted_reason: "excluded", deleted_source: "s", decisions_retired: 2 }))).not.toMatch(
      /decisions/,
    );
  });

  it("offers Restore, Restore… with a confirm, or Let back in…", () => {
    expect(deletedAction(row()).kind).toBe("restore");
    expect(deletedAction(row({ deleted_reason: "source_retired", deleted_source: "s" })).kind).toBe("restore");
    const store = deletedAction(row({ deleted_reason: "store_retired", deleted_source: "board-calls" }));
    expect(store).toEqual({
      kind: "confirm",
      confirm: {
        title: "Restore Q4 review?",
        message: "board-calls no longer lists it, so its next sync may delete it again.",
        confirmLabel: "Restore",
      },
    });
    const copy = deletedAction(row({ deleted_reason: "copy_expired", deleted_source: "board-calls" }));
    expect(copy.kind === "confirm" && copy.confirm.message).toBe(
      "board-calls's next sync imports a fresh copy once its access is verified, and may delete this one.",
    );
    expect(deletedAction(row({ deleted_reason: "excluded", deleted_source: "board-calls" }))).toEqual({
      kind: "let-in",
      source: "board-calls",
    });
  });

  it("offers a moved document no Restore, which would leave it in both places", () => {
    expect(deletedAction(row({ deleted_reason: "moved", decisions_retired: 2 }))).toEqual({
      kind: "disabled",
      reason: "A move took it to another place: restore it from that place's Recently deleted, or move it back.",
      letIn: false,
    });
    expect(deletedLine(row({ deleted_reason: "moved", decisions_retired: 2 }))).not.toMatch(/decisions/);
  });

  it("names the place a move took it to, in words, as the one it is restored from", () => {
    const moved = row({ deleted_reason: "moved", moved_to: "col-q3" });
    const nameOf = (ns: string) => (ns === "col-q3" ? "Roadmap" : ns);
    expect(deletedLine(moved, nameOf)).toMatch(/^Moved to Roadmap/);
    expect(deletedAction(moved, nameOf)).toEqual({
      kind: "disabled",
      reason: "A move took it to Roadmap: restore it from Roadmap's Recently deleted, or move it back.",
      letIn: false,
    });
  });
});

describe("a Recently deleted row past its source's retention", () => {
  const past = (over: Partial<KnowledgeEntry> = {}) =>
    row({
      deleted_reason: "source_retired",
      deleted_source: "board-calls",
      tags: ["topic:q4", "source:weekly", "source:board-calls"],
      past_retention: true,
      retention_days: 30,
      decisions_retired: 4,
      decisions_restorable: 4,
      decisions_restorable_until: "2026-12-17T14:12:00Z",
      ...over,
    });
  const REASON =
    "Past board-calls's 30-day retention: restoring it would delete it for good at the next retention pass";

  // Fails when the line offers decisions back, or names a source the server did not judge.
  it("says retention has passed in place of the decisions", () => {
    expect(deletedLine(past())).toBe(`Deleted Dec 3, 2026 · source retired: board-calls was removed · ${REASON}`);
    expect(deletedLine(past())).not.toMatch(/come back/);
  });

  // Fails when Restore or Let back in stays available on a copy the next pass would delete.
  it("keeps the button unavailable with its reason", () => {
    expect(deletedAction(past())).toEqual({ kind: "disabled", reason: REASON, letIn: false });
    expect(deletedAction(past({ deleted_reason: "excluded" }))).toEqual({
      kind: "disabled",
      reason: REASON,
      letIn: true,
    });
    expect(deletedAction(past({ past_retention: false })).kind).toBe("restore");
  });

  // Fails when a decision offers to restore a document whose restore would be deleted.
  it("maps none of its decisions", () => {
    const got = documentsOfDecisions([
      past({ decisions_restorable_ids: ["m1"] }),
      row({ decisions_restorable_ids: ["m2"] }),
    ]);
    expect([...got.keys()]).toEqual(["m2"]);
  });
});

describe("a restore's notice", () => {
  it("says what came back of the decisions", () => {
    expect(restoreToast("Q4 review", {})).toBe("Restored Q4 review");
    expect(
      restoreToast("Q4 review", { decisions_restored: 3, decisions_not_restored: { replaced: 0, expired: 0 } }),
    ).toBe("Restored Q4 review and its 3 decisions");
    expect(
      restoreToast("Q4 review", { decisions_restored: 2, decisions_not_restored: { replaced: 1, expired: 0 } }),
    ).toBe("Restored Q4 review and 2 of its 3 decisions; 1 was replaced since.");
    expect(
      restoreToast("Q4 review", { decisions_restored: 0, decisions_not_restored: { replaced: 0, expired: 2 } }),
    ).toBe("Restored Q4 review. Its 2 decisions were retired more than 14 days ago and won't come back.");
  });

  it("names what deleted a document for good", () => {
    expect(purgedText("Q4 review", "channel_change", "2026-12-03T09:15:00Z")).toBe(
      "Q4 review was deleted for good after a Slack channel change on Dec 3, 2026, so it can't be restored.",
    );
    expect(purgedText("Q4 review", "unheard_of", null)).toBe(
      "Q4 review was deleted for good for privacy, so it can't be restored.",
    );
  });
});

describe("Memories → Recently deleted", () => {
  it("tells a privacy purge from a retirement", () => {
    expect(cascadeKind("decision_cascade:privacy:retention")).toBe("privacy");
    expect(cascadeKind("decision_cascade:deleted")).toBe("retired");
    expect(cascadeKind("memory.delete_version:3")).toBeNull();
    expect(cascadeKind(undefined)).toBeNull();
  });

  it("maps each restorable decision id to its document, the newest deletion first", () => {
    const a = row({ source_uri: "a.md", decisions_restorable_ids: ["m1", "m2"] });
    const b = row({ source_uri: "b.md", decisions_restorable_ids: ["m2", "m3"] });
    const got = documentsOfDecisions([a, b]);
    expect(got.get("m1")?.source_uri).toBe("a.md");
    expect(got.get("m2")?.source_uri).toBe("a.md");
    expect(got.get("m3")?.source_uri).toBe("b.md");
  });

  it("reads another page only while the last deletion is inside the restore window", () => {
    const now = Date.parse("2026-12-10T00:00:00Z");
    expect(newerThanRestoreWindow([row({ deleted_at: "2026-12-03T00:00:00Z" })], now)).toBe(true);
    expect(newerThanRestoreWindow([row({ deleted_at: "2026-11-20T00:00:00Z" })], now)).toBe(false);
    expect(newerThanRestoreWindow([], now)).toBe(false);
  });
});
