import { act, cleanup, render, screen, waitFor } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { useStore } from "../lib/state";
import { toast, ToastViewport } from "../components/Toast";
import { Documents } from "./Documents";
import { axeViolations } from "../test/axe";
import { ApiError } from "../lib/errors";

// A delete's notice carries Undo, which calls knowledge.restore for the place the document
// was deleted from, and says why when nothing came back. The notices name the document by
// its title, and by its address only when it has none.

const api = vi.hoisted(() => ({
  listKnowledge: vi.fn(),
  deleteKnowledge: vi.fn(async () => ({})),
  liveRevision: vi.fn(async () => ({
    revision: 2,
    ingested_at: "2026-09-28T12:00:00Z",
    title: "Refund escalation",
    tags: [],
  })),
  restoreKnowledge: vi.fn(),
  getKnowledge: vi.fn(async () => ({ found: true, content: "text" })),
  fetchKnowledgePreview: vi.fn(async () => null),
}));
vi.mock("../api", async (importOriginal) => ({ ...(await importOriginal<typeof import("../api")>()), ...api }));
vi.mock("../components/ConfirmDialog", () => ({ confirmAction: vi.fn(async () => true) }));

const ROW = {
  source_uri: "docs/refunds.md",
  title: "Refund escalation",
  description: "",
  tags: [],
  ingested_at: "2026-09-28T12:00:00Z",
  chunk_count: 3,
  superseded: false,
  has_blob: false,
  blob_size: 0,
  blob_content_type: "",
  original_filename: "",
};

async function deleteRow(name = "Refund escalation") {
  render(
    <>
      <ToastViewport />
      <Documents />
    </>,
  );
  await screen.findByText(name);
  await userEvent.click(screen.getByRole("button", { name: `Actions for ${name}` }));
  await userEvent.click(await screen.findByRole("menuitem", { name: "Delete" }));
  return screen.findByRole("button", { name: "Undo" });
}

describe("Library delete Undo", () => {
  beforeEach(() => {
    api.listKnowledge.mockResolvedValue({ rows: [ROW], next_cursor: null });
    useStore.setState({
      identity: { org: "acme", namespace: "team", agent: "loom-ui" },
      view: "knowledge",
      whoami: { authenticated: false },
    });
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    vi.useRealTimers();
    useStore.setState({ identity: null, whoami: null });
  });

  it("restores into the namespace the delete ran in and reads the list again", async () => {
    api.restoreKnowledge.mockResolvedValue({
      restored: true,
      reason: "",
      doc_id: "d1",
      revision: 2,
      chunks_restored: 3,
      original: "none",
    });
    const undo = await deleteRow();
    const reads = api.listKnowledge.mock.calls.length;
    act(() => useStore.setState({ identity: { org: "acme", namespace: "other", agent: "loom-ui" } }));
    await userEvent.click(undo);
    expect(api.restoreKnowledge).toHaveBeenCalledWith({ org: "acme", namespace: "team" }, "docs/refunds.md");
    expect(await screen.findByText("Restored Refund escalation")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Undo" })).toBeNull();
    expect(screen.getByLabelText("Search library")).toHaveFocus();
    await waitFor(() => expect(api.listKnowledge.mock.calls.length).toBeGreaterThan(reads));
  });

  it("keeps Undo for a delete that committed with only lists and search behind", async () => {
    api.deleteKnowledge.mockRejectedValueOnce(
      new ApiError({ status: 503, code: "PUBLICATION_PENDING", detail: { category: "dependency", retryable: false } }),
    );
    const undo = await deleteRow();
    expect(undo).toBeInTheDocument();
    expect(
      screen.getByText("Deleted docs/refunds.md; the list may show it for a moment, and Undo may need a moment too"),
    ).toBeInTheDocument();
    expect(screen.queryByText(/Delete failed/)).toBeNull();
    // Undo while the delete is still being recorded: refused for now, and the notice comes back
    // with its Undo, which works once the server has caught up.
    api.restoreKnowledge.mockRejectedValueOnce(
      new ApiError({
        status: 503,
        code: "BACKEND_UNAVAILABLE",
        requestId: "req-r",
        detail: { category: "dependency", retryable: true },
      }),
    );
    await userEvent.click(undo);
    expect(await screen.findByText("Refund escalation is not restored yet; try Undo again later")).toBeInTheDocument();
    expect(screen.getByText("request id req-r")).toBeInTheDocument();
    api.restoreKnowledge.mockResolvedValueOnce({
      restored: true,
      reason: "",
      doc_id: "d1",
      revision: 2,
      chunks_restored: 3,
      original: "none",
    });
    await userEvent.click(screen.getByRole("button", { name: "Undo" }));
    expect(await screen.findByText("Restored Refund escalation")).toBeInTheDocument();
    expect(api.restoreKnowledge).toHaveBeenCalledTimes(2);
  });

  it("says why a refused restore left the document deleted", async () => {
    api.restoreKnowledge.mockResolvedValue({
      restored: false,
      reason: "not_restorable",
      doc_id: "d1",
      revision: 2,
      chunks_restored: 0,
      original: "none",
    });
    await userEvent.click(await deleteRow());
    expect(
      await screen.findByText("Refund escalation was not restored: an erasure reached it, or no delete retired it"),
    ).toBeInTheDocument();
  });

  it("names the place a move took the document to as the one it is restored from", async () => {
    api.restoreKnowledge.mockResolvedValue({
      restored: false,
      reason: "moved",
      moved_to: "archive",
      doc_id: "d1",
      revision: 2,
      chunks_restored: 0,
      original: "none",
    });
    await userEvent.click(await deleteRow());
    expect(
      await screen.findByText(
        "Refund escalation was not restored: it was moved to archive; restore it from archive's Recently deleted, or move it back",
      ),
    ).toBeInTheDocument();
  });

  it("says a document deleted for good for privacy can't be restored, what removed it and when", async () => {
    api.restoreKnowledge.mockResolvedValue({
      restored: false,
      reason: "purged",
      purge_cause: "retention",
      purged_at: "2026-12-03T09:15:00Z",
      doc_id: "d1",
      revision: null,
      chunks_restored: 0,
      original: "none",
    });
    await userEvent.click(await deleteRow());
    expect(
      await screen.findByText(
        "Refund escalation was deleted for good by the source's retention on Dec 3, 2026, so it can't be restored.",
      ),
    ).toBeInTheDocument();
  });

  it("names an untitled document by its address", async () => {
    api.listKnowledge.mockResolvedValue({ rows: [{ ...ROW, title: "" }], next_cursor: null });
    api.liveRevision.mockResolvedValueOnce({
      revision: 2,
      ingested_at: "2026-09-28T12:00:00Z",
      title: "",
      tags: [],
    });
    api.restoreKnowledge.mockResolvedValue({
      restored: false,
      reason: "expired",
      doc_id: "d1",
      revision: 2,
      chunks_restored: 0,
      original: "none",
    });
    await userEvent.click(await deleteRow("docs/refunds.md"));
    expect(
      await screen.findByText("docs/refunds.md was not restored: the delete is too old to undo"),
    ).toBeInTheDocument();
  });

  it.each([
    ["not_found", "the namespace no longer holds it"],
    ["live", "a live version is already there"],
    ["revision_mismatch", "it changed since it was deleted"],
  ])("says why a restore refused with %s", async (reason, words) => {
    api.restoreKnowledge.mockResolvedValue({
      restored: false,
      reason,
      doc_id: "d1",
      revision: 2,
      chunks_restored: 0,
      original: "none",
    });
    await userEvent.click(await deleteRow());
    expect(await screen.findByText(`Refund escalation was not restored: ${words}`)).toBeInTheDocument();
  });

  it("replaces a document's Undo notice when it is deleted again", async () => {
    await deleteRow();
    await userEvent.click(screen.getByRole("button", { name: "Actions for Refund escalation" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Delete" }));
    await waitFor(() => expect(api.deleteKnowledge).toHaveBeenCalledTimes(2));
    expect(screen.getAllByRole("button", { name: "Undo" })).toHaveLength(1);
  });

  it("passes axe with the Undo notice showing", async () => {
    const undo = await deleteRow();
    expect(await axeViolations(undo.closest("[data-toast-viewport]") as HTMLElement)).toEqual([]);
  });

  it("keeps the Undo notice past the clock that takes a plain notice away", async () => {
    // Fake from the first render, so the cards' timers run on the clock advanced here.
    vi.useFakeTimers({ shouldAdvanceTime: true });
    await deleteRow();
    act(() => toast("Saved elsewhere"));
    expect(screen.getByText("Saved elsewhere")).toBeInTheDocument();
    act(() => vi.advanceTimersByTime(60_000));
    expect(screen.queryByText("Saved elsewhere")).toBeNull();
    expect(screen.getByRole("button", { name: "Undo" })).toBeInTheDocument();
  });
});
