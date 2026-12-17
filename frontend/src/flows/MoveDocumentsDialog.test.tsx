// Move to…: pick a place the person writes, see whose sharing the documents take, move them,
// and hear how many went and why the rest stayed.
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { axeViolations } from "../test/axe";
import { cleanup, render, screen, waitFor } from "../test/rtl";
import type { KnowledgeMoveResult } from "../api";
import { ApiError } from "../lib/errors";
import { MoveDocumentsDialog, moveSummary, type MovePlace } from "./MoveDocumentsDialog";

const api = vi.hoisted(() => ({ moveKnowledge: vi.fn(), inspectRemovalEffects: vi.fn() }));
vi.mock("../api", async (importOriginal) => ({ ...(await importOriginal<typeof import("../api")>()), ...api }));
const toast = vi.hoisted(() => vi.fn());
vi.mock("../components/Toast", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../components/Toast")>()),
  toast,
}));

const PLACES: MovePlace[] = [
  { namespace: "bench", label: "Namespace bench", depth: 0, kind: "namespace" },
  { namespace: "col-me-1", label: "My files", depth: 0, kind: "personal" },
  { namespace: "col-eng", label: "Engineering", depth: 0, kind: "collection" },
  { namespace: "col-storage", label: "Storage", depth: 1, kind: "collection" },
];

/** `moveKnowledge` answering `value`, each call's answers handed to `onCall` first. */
function answers(value: { found: boolean; results: KnowledgeMoveResult[]; error?: unknown }) {
  api.moveKnowledge.mockImplementation(
    async (_id: unknown, _to: unknown, _uris: unknown, _s: unknown, onCall?: (r: KnowledgeMoveResult[]) => void) => {
      // The calls before a failed one answered what moved; the failed one answers nothing.
      if (value.results.length || value.error === undefined) onCall?.(value.results);
      if (value.error !== undefined) onCall?.([]);
      return value;
    },
  );
}

beforeEach(() => {
  api.moveKnowledge.mockReset();
  api.inspectRemovalEffects.mockReset();
  api.inspectRemovalEffects.mockResolvedValue(null);
  toast.mockReset();
});
afterEach(cleanup);

function dialog(
  uris = ["doc://a.md", "doc://b.md"],
  places = PLACES,
  placesReading: "loading" | "failed" | "truncated" | null = null,
) {
  const onMoved = vi.fn();
  const onClose = vi.fn();
  const view = render(
    <MoveDocumentsDialog
      org="acme"
      from="col-ingest"
      fromLabel="Ingest"
      sourceUris={uris}
      places={places}
      placesReading={placesReading}
      onMoved={onMoved}
      onClose={onClose}
    />,
  );
  return { onMoved, onClose, unmount: view.unmount };
}

async function pick(label: string) {
  await userEvent.click(screen.getByRole("button", { name: /To/ }));
  await userEvent.click(await screen.findByText(label));
}

describe("moveSummary", () => {
  it("counts what moved and says why the rest stayed", () => {
    expect(moveSummary([{ source_uri: "a", moved: true, reason: "" }], "Storage")).toEqual({
      text: "Moved 1 document to Storage",
      ok: true,
    });
    expect(
      moveSummary(
        [
          { source_uri: "a", moved: true, reason: "" },
          { source_uri: "b", moved: false, reason: "exists" },
          { source_uri: "c", moved: false, reason: "exists" },
        ],
        "Storage",
      ),
    ).toEqual({
      text: "Moved 1 document to Storage; 2 documents stayed (a document with the same source is already there)",
      ok: false,
    });
    expect(moveSummary([{ source_uri: "a", moved: false, reason: "busy" }], "Storage").text).toBe(
      "Nothing moved: 1 document stayed (busy, or cut off partway; try moving it again shortly)",
    );
    expect(
      moveSummary([{ source_uri: "a", moved: false, reason: "suppressed", suppression_entry: "sx_1" }], "Storage").text,
    ).toBe("Nothing moved: 1 document stayed (the target namespace keeps out a person's words this document holds)");
  });
});

describe("MoveDocumentsDialog", () => {
  it("says what the move does to the decisions mined from the document here", async () => {
    api.inspectRemovalEffects.mockResolvedValue({ unfrozen: 2, frozen: 1 });
    dialog(["doc://a.md"]);
    await pick("Storage");
    expect(
      await screen.findByText(
        "It is written there whole and deleted here. 2 decisions mined from it here will be retired, and can be restored from Memories → Recently deleted for 14 days. Storage mines it again if its mining is on. 1 decision a person kept stays here, marked 'Source gone'.",
      ),
    ).toBeInTheDocument();
    expect(api.inspectRemovalEffects).toHaveBeenCalledWith(
      { org: "acme", namespace: "col-ingest" },
      ["doc://a.md"],
      expect.anything(),
    );
  });

  it("offers collections and namespaces in one list, and says whose sharing they take", async () => {
    answers({ found: true, results: [{ source_uri: "doc://a.md", moved: true, reason: "" }] });
    const { onMoved, onClose } = dialog(["doc://a.md"]);
    expect(screen.getByRole("dialog", { name: "Move 1 document" })).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: /To/ }));
    expect(screen.getByText("Namespace bench")).toBeInTheDocument();
    expect(screen.getByText("My files")).toBeInTheDocument();
    await userEvent.click(screen.getByText("Engineering"));
    expect(screen.getByText("They take Engineering's sharing: whoever reads it reads them.")).toBeInTheDocument();
    expect(await axeViolations(screen.getByRole("dialog"))).toEqual([]);
    await userEvent.click(screen.getByRole("button", { name: "Move" }));
    expect(api.moveKnowledge).toHaveBeenCalledWith(
      { org: "acme", namespace: "col-ingest" },
      "col-eng",
      ["doc://a.md"],
      expect.any(AbortSignal),
      expect.any(Function),
    );
    await waitFor(() => expect(onMoved).toHaveBeenCalledWith(["doc://a.md"]));
    expect(toast).toHaveBeenCalledWith("Moved 1 document to Engineering", "ok");
    expect(onClose).toHaveBeenCalled();
  });

  it("moves to the place picked and says whose sharing they take", async () => {
    answers({
      found: true,
      results: [
        { source_uri: "doc://a.md", moved: true, reason: "" },
        { source_uri: "doc://b.md", moved: true, reason: "" },
      ],
    });
    const { onMoved, onClose } = dialog();
    expect(screen.getByRole("dialog", { name: "Move 2 documents" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Move" })).toBeDisabled();
    await pick("Storage");
    expect(screen.getByText(/They take Storage's sharing/)).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Move" }));
    expect(api.moveKnowledge).toHaveBeenCalledWith(
      { org: "acme", namespace: "col-ingest" },
      "col-storage",
      ["doc://a.md", "doc://b.md"],
      expect.any(AbortSignal),
      expect.any(Function),
    );
    await waitFor(() => expect(onMoved).toHaveBeenCalledWith(["doc://a.md", "doc://b.md"]));
    expect(toast).toHaveBeenCalledWith("Moved 2 documents to Storage", "ok");
    expect(onClose).toHaveBeenCalled();
  });

  it("says who reads them in the person's own files and in a namespace", async () => {
    dialog(["doc://a.md"]);
    await pick("My files");
    expect(screen.getByText("Only you read them there.")).toBeInTheDocument();
    await pick("Namespace bench");
    expect(screen.getByText("Whoever reads the namespace bench reads them there.")).toBeInTheDocument();
  });

  it("stays open with the reason when the place cannot take them", async () => {
    answers({ found: false, results: [] });
    const { onMoved, onClose } = dialog();
    await pick("Engineering");
    await userEvent.click(screen.getByRole("button", { name: "Move" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("You can no longer move documents to Engineering.");
    // The list is read again whatever the answer.
    expect(onMoved).toHaveBeenCalledWith([]);
    expect(onClose).not.toHaveBeenCalled();
  });

  it("words a failed call and keeps the pick", async () => {
    answers({
      found: true,
      results: [],
      error: new Error("boom"),
    });
    const { onMoved } = dialog();
    await pick("Engineering");
    await userEvent.click(screen.getByRole("button", { name: "Move" }));
    expect(await screen.findByRole("alert")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Move" })).toBeEnabled();
    expect(onMoved).toHaveBeenCalledWith([]);
  });

  it("says what moved before a later call failed", async () => {
    answers({
      found: true,
      results: [{ source_uri: "doc://a.md", moved: true, reason: "" }],
      error: new Error("boom"),
    });
    const { onMoved, onClose } = dialog();
    await pick("Engineering");
    await userEvent.click(screen.getByRole("button", { name: "Move" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(
      /^1 document moved before the call that failed\. Some documents of that call may have moved too; the list shows where each one is now\. .*boom/,
    );
    expect(onMoved).toHaveBeenCalledWith(["doc://a.md"]);
    expect(onClose).not.toHaveBeenCalled();
    // Move again sends only what is left.
    expect(screen.getByRole("dialog", { name: "Move 1 document" })).toBeInTheDocument();
    answers({ found: true, results: [] });
    await userEvent.click(screen.getByRole("button", { name: "Move" }));
    expect(api.moveKnowledge).toHaveBeenLastCalledWith(
      { org: "acme", namespace: "col-ingest" },
      "col-eng",
      ["doc://b.md"],
      expect.any(AbortSignal),
      expect.any(Function),
    );
  });

  it("keeps the words of a call refused under one document's claims, and drops what it moved", async () => {
    const words =
      "'B' was not moved; the call moved 1 of its 2 documents. A namespace admin has preserved this document.";
    answers({
      found: true,
      results: [],
      error: new ApiError({
        status: 423,
        code: "LEGAL_HOLD",
        message: words,
        detail: { namespace: "col-ingest", held: ["doc://b.md"], held_count: 1, moved: ["doc://a.md"] },
      }),
    });
    dialog();
    await pick("Engineering");
    await userEvent.click(screen.getByRole("button", { name: "Move" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(words);
    // Move again sends only the refused one.
    expect(screen.getByRole("dialog", { name: "Move 1 document" })).toBeInTheDocument();
  });

  it("hands on what each call moved as it lands", async () => {
    api.moveKnowledge.mockImplementation(
      async (_id: unknown, _to: unknown, _uris: unknown, _s: unknown, onCall: (r: KnowledgeMoveResult[]) => void) => {
        onCall([{ source_uri: "doc://a.md", moved: true, reason: "" }]);
        onCall([{ source_uri: "doc://b.md", moved: true, reason: "" }]);
        return {
          found: true,
          results: [
            { source_uri: "doc://a.md", moved: true, reason: "" },
            { source_uri: "doc://b.md", moved: true, reason: "" },
          ],
        };
      },
    );
    const { onMoved } = dialog();
    await pick("Engineering");
    await userEvent.click(screen.getByRole("button", { name: "Move" }));
    await waitFor(() => expect(onMoved).toHaveBeenCalledTimes(2));
    expect(onMoved.mock.calls).toEqual([[["doc://a.md"]], [["doc://b.md"]]]);
  });

  it("stops the calls still to send once it closes mid-move", async () => {
    let signal: AbortSignal | undefined;
    let answer: (v: unknown) => void = () => {};
    api.moveKnowledge.mockImplementation(
      (_id: unknown, _to: unknown, _uris: unknown, s: AbortSignal, onCall: (r: KnowledgeMoveResult[]) => void) => {
        signal = s;
        return new Promise((resolve) => {
          answer = (v) => {
            onCall((v as { results: KnowledgeMoveResult[] }).results);
            resolve(v);
          };
        });
      },
    );
    const { onMoved, onClose, unmount } = dialog();
    await pick("Engineering");
    await userEvent.click(screen.getByRole("button", { name: "Move" }));
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(onClose).toHaveBeenCalled();
    unmount();
    expect(signal?.aborted).toBe(true);
    // The call in flight still answers: the list is read again, nothing else happens.
    answer({ found: true, results: [{ source_uri: "doc://a.md", moved: true, reason: "" }] });
    await waitFor(() => expect(onMoved).toHaveBeenCalledWith(["doc://a.md"]));
    expect(toast).not.toHaveBeenCalled();
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it("says the collections are still being read, could not be, or are not all listed", () => {
    dialog(["doc://a.md"], [], "loading");
    expect(screen.getByText("Reading the collections…")).toBeInTheDocument();
    expect(screen.queryByText(/no other place/)).not.toBeInTheDocument();
    cleanup();
    dialog(["doc://a.md"], [], "failed");
    expect(screen.getByText("The collections could not be read, so they are not listed here.")).toBeInTheDocument();
    cleanup();
    dialog(["doc://a.md"], PLACES, "truncated");
    expect(
      screen.getByText("Not every collection is listed: there are more than the Library reads."),
    ).toBeInTheDocument();
    cleanup();
    dialog(["doc://a.md"], []);
    expect(screen.getByText("There is no other place you can move documents to.")).toBeInTheDocument();
  });

  it("says what moved before the place closed partway through", async () => {
    answers({
      found: false,
      results: [{ source_uri: "doc://a.md", moved: true, reason: "" }],
    });
    const { onMoved, onClose } = dialog();
    await pick("Engineering");
    await userEvent.click(screen.getByRole("button", { name: "Move" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "You can no longer move documents to Engineering. 1 document moved before that.",
    );
    expect(onMoved).toHaveBeenCalledWith(["doc://a.md"]);
    expect(onClose).not.toHaveBeenCalled();
  });

  it("has no axe violations", async () => {
    dialog();
    expect(await axeViolations(screen.getByRole("dialog"))).toEqual([]);
  });
});
