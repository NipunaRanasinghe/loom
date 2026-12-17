// "Served revisions" in the Library's document preview: offered for a document whose text
// was read, and read only when a person opens it, for that document in the place its row
// lives in.
import { cleanup, fireEvent, render, screen, within } from "../test/rtl";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { useStore } from "../lib/state";
import { resetNamespaceRoleCache } from "../lib/namespaceRole";
import { Documents } from "./Documents";
// Loaded with the file: the preview imports the section when it opens, and a test's time
// bound is not for that first load.
import "../flows/ServedRevisions";

const api = vi.hoisted(() => ({
  listKnowledge: vi.fn(),
  listCollections: vi.fn(),
  getKnowledge: vi.fn(),
  fetchKnowledgePreview: vi.fn(),
  getRevisionRuns: vi.fn(),
}));
vi.mock("../api", async (importOriginal) => ({ ...(await importOriginal<typeof import("../api")>()), ...api }));

// A row of another namespace than the page's, as a list that reads several places holds it.
const RUNBOOK = {
  source_uri: "notes/runbook.md",
  title: "Runbook",
  original_filename: "",
  tags: [],
  has_blob: false,
  namespace: "kb",
};
// A row of the page's namespace, and one whose address is longer than a served key run.list takes.
const HANDBOOK = { ...RUNBOOK, source_uri: "notes/handbook.md", title: "Handbook", namespace: "team" };
const LONG = { ...HANDBOOK, source_uri: `notes/${"x".repeat(2043)}`, title: "Long address" };
const STATEMENT = "The record holds reads of 1 revision of this document.";
// How long a wait on an element may take: the list and the preview each make a read.
const WAIT = { timeout: 10_000 };

describe("Served revisions in the document preview", () => {
  beforeEach(() => {
    resetNamespaceRoleCache();
    sessionStorage.clear();
    localStorage.clear();
    api.listKnowledge.mockResolvedValue({ rows: [RUNBOOK], total: 1, next_cursor: null });
    api.listCollections.mockResolvedValue({ collections: [], next_cursor: null });
    api.getKnowledge.mockResolvedValue({
      found: true,
      content: "Restart the worker.",
      source_uri: RUNBOOK.source_uri,
      doc_id: "doc-runbook",
      revision: 3,
      content_sha256: "c".repeat(64),
    });
    api.getRevisionRuns.mockResolvedValue({
      found: true,
      kind: "document",
      key: RUNBOOK.source_uri,
      since: "2026-11-10T00:00:00Z",
      until: "2026-12-10T00:00:00Z",
      revisions: [
        {
          versions: ["3"],
          written_at: null,
          comparable: true,
          revision_recorded: true,
          first_served_at: "2026-12-04T09:00:00.000Z",
          last_served_at: "2026-12-05T10:00:00.000Z",
          receipts: 4,
          unlabelled_receipts: 0,
          runs: 2,
          runs_readable: 2,
          grades: { pass: 1, fail: 0, ungraded: 1 },
          runs_elsewhere: 0,
          runs_ambiguous: 0,
          flags: [],
          runs_listed: [],
          session_runs: 0,
          readers: 2,
          statement: "Revision 3. The record holds 4 reads of it by 2 readers.",
        },
      ],
      revisions_total: 1,
      truncated: false,
      statement: STATEMENT,
    });
    useStore.setState({
      authed: true,
      whoami: { authenticated: true, subject: "v", org: "acme", roles: ["VIEWER"], namespaces: ["team", "kb"] },
      myNamespaces: [
        { namespace: "team", role: "viewer", status: "active", kind: "memory" } as never,
        { namespace: "kb", role: "viewer", status: "active", kind: "memory" } as never,
      ],
      identity: { org: "acme", namespace: "team", agent: "loom-ui" },
      view: "knowledge",
    });
    history.replaceState(null, "", "/library");
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  // Fails when opening a document reads its served revisions, when the read's kind is not
  // `document`, its key is not the document's address or its namespace is not the document's own.
  it("shows served revisions in a document's preview", async () => {
    render(<Documents />);
    fireEvent.click(await screen.findByRole("button", { name: "Preview Runbook" }, WAIT));
    const dialog = await screen.findByRole("dialog", { name: "Runbook" }, WAIT);
    const fold = await within(dialog).findByRole("button", { name: "Served revisions" }, WAIT);
    expect(fold).toHaveAttribute("aria-expanded", "false");
    expect(api.getRevisionRuns).not.toHaveBeenCalled();
    fireEvent.click(fold);
    expect(await within(dialog).findByText(STATEMENT, {}, WAIT)).toBeVisible();
    const rows = within(within(dialog).getByRole("table", { name: "Served revisions" })).getAllByRole("row");
    expect(rows[0].textContent).toBe("VersionsFirst servedLast servedRunsGradesReaders");
    expect(api.getRevisionRuns).toHaveBeenCalledTimes(1);
    expect(api.getRevisionRuns.mock.calls[0][0]).toEqual({ org: "acme", namespace: "kb" });
    expect(api.getRevisionRuns.mock.calls[0][1]).toMatchObject({ kind: "document", key: "notes/runbook.md" });
    // The page's namespace is another the person reads: its runs are read too, the document's own is not named.
    expect(api.getRevisionRuns.mock.calls[0][1].runNamespaces).toEqual(["team"]);
  });

  // Fails when a document the Runs page can list has no way to its runs, when the link
  // names another kind, key or namespace, or when a document the page cannot list (a row
  // of another place, an address over the op's bound) gets a link that opens on nothing.
  it("an opened document of the page's namespace links to the runs that were served it; a collection's document does not", async () => {
    expect(LONG.source_uri).toHaveLength(2049);
    api.listKnowledge.mockResolvedValue({ rows: [RUNBOOK, HANDBOOK, LONG], total: 3, next_cursor: null });
    const NAME = "Runs that were served this";
    render(<Documents />);
    fireEvent.click(await screen.findByRole("button", { name: "Preview Handbook" }, WAIT));
    const own = await screen.findByRole("dialog", { name: "Handbook" }, WAIT);
    const link = await within(own).findByRole("link", { name: NAME }, WAIT);
    const to = new URL(link.getAttribute("href") ?? "", window.location.origin);
    expect(to.pathname).toBe("/runs");
    expect(Object.fromEntries(to.searchParams)).toEqual({
      namespace: "team",
      served_kind: "document",
      served_key: "notes/handbook.md",
    });
    cleanup();

    for (const title of ["Runbook", "Long address"]) {
      render(<Documents />);
      fireEvent.click(await screen.findByRole("button", { name: `Preview ${title}` }, WAIT));
      const dialog = await screen.findByRole("dialog", { name: title }, WAIT);
      // The section stands where the link would follow it.
      await within(dialog).findByRole("button", { name: "Served revisions" }, WAIT);
      expect(within(dialog).queryByRole("link", { name: NAME })).toBeNull();
      cleanup();
    }
  });

  it("is not offered for a document whose text could not be read", async () => {
    api.getKnowledge.mockResolvedValue({ found: false, source_uri: RUNBOOK.source_uri });
    render(<Documents />);
    fireEvent.click(await screen.findByRole("button", { name: "Preview Runbook" }, WAIT));
    const dialog = await screen.findByRole("dialog", { name: "Runbook" }, WAIT);
    await within(dialog).findByText(/Document not found/, {}, WAIT);
    expect(within(dialog).queryByRole("button", { name: "Served revisions" })).not.toBeInTheDocument();
  });
});
