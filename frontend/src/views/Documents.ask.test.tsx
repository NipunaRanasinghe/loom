// "Ask about this" in the Library's document preview: secondary, before Download; it closes
// the preview first, with no focus handed back to its opener, then the assistant panel
// opens with the document in its chip and the focus in its field.
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { useStore } from "../lib/state";
import { useDock } from "../lib/assistantDock";
import { resetNamespaceRoleCache } from "../lib/namespaceRole";
import { AssistantPanel } from "../layout/AssistantPanel";
import { Documents } from "./Documents";

const api = vi.hoisted(() => ({
  listKnowledge: vi.fn(),
  listCollections: vi.fn(),
  getKnowledge: vi.fn(),
  fetchKnowledgePreview: vi.fn(),
  deleteKnowledge: vi.fn(),
}));
vi.mock("../api", async (importOriginal) => ({ ...(await importOriginal<typeof import("../api")>()), ...api }));

const ROW = {
  source_uri: "notes/billing.md",
  title: "Billing notes",
  original_filename: "",
  tags: [],
  has_blob: false,
};

async function settle() {
  for (let i = 0; i < 3; i++)
    await act(async () => {
      await new Promise((r) => setTimeout(r, 30));
    });
}

describe("Ask about this in the document preview", () => {
  beforeEach(() => {
    resetNamespaceRoleCache();
    api.listKnowledge.mockResolvedValue({ rows: [ROW], total: 1, next_cursor: null });
    api.listCollections.mockResolvedValue({
      collections: [
        { namespace: "col-plans", parent: "", personal: false, role: "viewer", description: "", title: "Plans" },
      ],
      next_cursor: null,
    });
    api.getKnowledge.mockResolvedValue({
      found: true,
      content: "Invoices go out on Fridays.",
      source_uri: ROW.source_uri,
    });
    useStore.setState({
      authed: true,
      whoami: { authenticated: true, subject: "v", org: "acme", roles: ["VIEWER"], namespaces: ["team"] },
      myNamespaces: [{ namespace: "team", role: "viewer", status: "active", kind: "memory" } as never],
      identity: { org: "acme", namespace: "team", agent: "loom-ui" },
      view: "knowledge",
    });
    useDock.setState({
      open: false,
      mounted: false,
      draft: "",
      item: null,
      pageOff: false,
      viewport: 1440,
      reason: null,
      reasonShort: "",
    });
    history.replaceState(null, "", "/library");
    const real = globalThis.fetch;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) =>
        String(input).startsWith("/v1/health/ready")
          ? new Response(JSON.stringify({ ready: true, checks: { assistant: { ok: true } } }))
          : real(input, init),
      ),
    );
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    vi.unstubAllGlobals();
  });

  it("closes the preview, then the panel opens on its field with the document in the chip", async () => {
    render(
      <>
        <Documents />
        <AssistantPanel />
        <p id="loom-assistant-status" role="status" />
      </>,
    );
    await settle();
    fireEvent.click(screen.getByRole("button", { name: "Preview Billing notes" }));
    await settle();
    const preview = screen.getByRole("dialog", { name: "Billing notes" });
    const ask = within(preview).getByRole("button", { name: "Ask AI about this document" });
    expect(ask).toHaveTextContent("Ask about this");
    // Secondary, then the report of the document, then the primary Download.
    const actions = within(preview)
      .getAllByRole("button")
      .map((b) => b.getAttribute("aria-label") || b.textContent);
    const at = actions.indexOf("Ask AI about this document");
    expect(actions.slice(at, at + 3)).toEqual([
      "Ask AI about this document",
      "Report a problem…: Billing notes",
      "Download text (.md)",
    ]);
    await userEvent.setup().click(ask);
    await waitFor(() => expect(screen.getByLabelText("Question")).toHaveFocus());
    expect(screen.queryByRole("dialog", { name: "Billing notes" })).not.toBeInTheDocument();
    expect(useDock.getState().item).toMatchObject({
      view: "knowledge",
      chip: "document Billing notes",
      line: 'document "notes/billing.md" (title "Billing notes")',
    });
    expect(screen.getByTestId("assistant-page-chip")).toHaveTextContent("Includes: Library · document Billing notes");
  });

  it("quotes a source URI and a title written by others, quotes and line breaks included", async () => {
    const title = 'Say "hi"\nthen stop';
    api.listKnowledge.mockResolvedValue({
      rows: [{ ...ROW, source_uri: 'notes/"q".md', title }],
      total: 1,
      next_cursor: null,
    });
    render(<Documents />);
    await settle();
    fireEvent.click(screen.getByRole("button", { name: /^Preview Say/ }));
    await settle();
    await userEvent.setup().click(screen.getByRole("button", { name: "Ask AI about this document" }));
    await waitFor(() =>
      expect(useDock.getState().item?.line).toBe('document "notes/\\"q\\".md" (title "Say \\"hi\\" then stop")'),
    );
  });

  it("names a source URI past 200 characters exactly, uncut", async () => {
    const uri = `notes/${"long-".repeat(60)}end.md`;
    api.listKnowledge.mockResolvedValue({ rows: [{ ...ROW, source_uri: uri }], total: 1, next_cursor: null });
    render(<Documents />);
    await settle();
    fireEvent.click(screen.getByRole("button", { name: "Preview Billing notes" }));
    await settle();
    await userEvent.setup().click(screen.getByRole("button", { name: "Ask AI about this document" }));
    await waitFor(() => expect(useDock.getState().item).not.toBeNull());
    expect(uri.length).toBeGreaterThan(200);
    expect(useDock.getState().item?.line).toBe(`document ${JSON.stringify(uri)} (title "Billing notes")`);
  });

  it("is unavailable on a linked collection's document: the answer reads the header's namespace", async () => {
    history.replaceState(null, "", "/library?collection=col-plans");
    render(<Documents />);
    await settle();
    expect(api.listKnowledge.mock.calls.at(-1)?.[0]).toMatchObject({ namespace: "col-plans" });
    fireEvent.click(screen.getByRole("button", { name: "Preview Billing notes" }));
    await settle();
    const ask = screen.getByRole("button", { name: "Ask AI about this document" });
    expect(ask).toHaveAttribute("aria-disabled", "true");
    // The collection by its title: its address is no name a person reads.
    expect(ask).toHaveAccessibleDescription("Ask AI answers about team; this document is in the collection Plans.");
    await userEvent.setup().click(ask);
    await new Promise((r) => setTimeout(r, 20));
    expect(useDock.getState().item).toBeNull();
    expect(screen.getByRole("dialog", { name: "Billing notes" })).toBeInTheDocument();
  });

  it("is unavailable while the header's namespace holds no memories", async () => {
    useStore.setState({
      identity: { org: "acme", namespace: "repo", agent: "loom-ui" },
      myNamespaces: [{ namespace: "repo", role: "viewer", status: "active", kind: "code" } as never],
    });
    history.replaceState(null, "", "/library?collection=col-plans");
    render(<Documents />);
    await settle();
    fireEvent.click(screen.getByRole("button", { name: "Preview Billing notes" }));
    await settle();
    const ask = screen.getByRole("button", { name: "Ask AI about this document" });
    expect(ask).toHaveAttribute("aria-disabled", "true");
    expect(ask).toHaveAccessibleDescription("Ask AI answers about a memory namespace.");
  });

  it.each([
    ["a `*` writer claim with no row", { roles: ["WRITER"], namespaces: ["*"] }, []],
    ["a scoped token with no direct row", { roles: [], namespaces: ["team"] }, []],
    [
      "a `*` writer claim over a viewer grant",
      { roles: ["WRITER"], namespaces: ["*"] },
      [{ namespace: "team", role: "viewer", status: "active", kind: "memory" }],
    ],
  ])("keeps the writes and the selection for %s: the server decides", async (_label, token, rows) => {
    useStore.setState({
      whoami: { authenticated: true, subject: "v", org: "acme", ...token },
      myNamespaces: rows as never,
    });
    render(<Documents />);
    await settle();
    expect(screen.getByRole("button", { name: "Add document" })).not.toHaveAttribute("aria-disabled");
    expect(screen.getByRole("checkbox", { name: "Select Billing notes" })).toBeInTheDocument();
    fireEvent.pointerDown(screen.getByRole("button", { name: "Actions for Billing notes" }), {
      button: 0,
      ctrlKey: false,
    });
    await settle();
    for (const name of ["Replace content", "Edit details", "Delete"])
      expect(screen.getByRole("menuitem", { name })).not.toHaveAttribute("aria-disabled");
  });

  it("while the role loads, an empty Library gives the writer's words with Add unavailable", async () => {
    useStore.setState({ whoami: null });
    api.listKnowledge.mockResolvedValue({ rows: [], total: 0, next_cursor: null });
    render(<Documents />);
    await settle();
    expect(screen.queryByText(/Its members who write can add documents/)).toBeNull();
    const adds = screen.getAllByRole("button", { name: "Add document" });
    for (const add of adds) expect(add).toHaveAccessibleDescription("Your role on this namespace is still loading.");
    fireEvent.click(adds[0]);
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("an empty Library shows a known viewer Add unavailable, with the role it needs", async () => {
    api.listKnowledge.mockResolvedValue({ rows: [], total: 0, next_cursor: null });
    render(<Documents />);
    await settle();
    expect(screen.getByText(/Its members who write can add documents/)).toBeInTheDocument();
    const add = screen.getByRole("button", { name: "Add document" });
    expect(add).toHaveAccessibleDescription("Needs writer on team. An admin of it can grant that.");
    fireEvent.click(add);
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("while the role loads, says so on the writes and holds the selection back", async () => {
    useStore.setState({ whoami: null });
    render(<Documents />);
    await settle();
    expect(screen.getByRole("button", { name: "Add document" })).toHaveAccessibleDescription(
      "Your role on this namespace is still loading.",
    );
    expect(screen.queryByRole("checkbox", { name: "Select Billing notes" })).toBeNull();
  });

  it("shows a viewer of the namespace its row writes unavailable, no selection, and a click sends nothing", async () => {
    render(<Documents />);
    await settle();
    const reason = "Needs writer on team. An admin of it can grant that.";
    expect(screen.queryByRole("checkbox", { name: "Select Billing notes" })).toBeNull();
    expect(screen.getByRole("button", { name: "Add document" })).toHaveAccessibleDescription(reason);
    fireEvent.pointerDown(screen.getByRole("button", { name: "Actions for Billing notes" }), {
      button: 0,
      ctrlKey: false,
    });
    await settle();
    for (const name of ["Replace content", "Edit details", "Delete"]) {
      const item = screen.getByRole("menuitem", { name });
      expect(item).toHaveAttribute("aria-disabled", "true");
      expect(item).toHaveAccessibleDescription(reason);
    }
    fireEvent.click(screen.getByRole("menuitem", { name: "Delete" }));
    await settle();
    expect(api.deleteKnowledge).not.toHaveBeenCalled();
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("shows a viewer of a collection its writes unavailable, with the role they need", async () => {
    history.replaceState(null, "", "/library?collection=col-plans");
    render(<Documents />);
    await settle();
    const reason = "Needs writer on Plans. An admin of it can grant that.";
    const add = screen.getByRole("button", { name: "Add document" });
    expect(add).toHaveAttribute("aria-disabled", "true");
    expect(add).toHaveAccessibleDescription(reason);
    fireEvent.click(add);
    expect(screen.queryByRole("dialog", { name: /Add/ })).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Preview Billing notes" }));
    await settle();
    const edit = screen.getByRole("button", { name: "Edit content" });
    expect(edit).toHaveAttribute("aria-disabled", "true");
    expect(edit).toHaveAccessibleDescription(reason);
  });

  it("shows Ask about this unavailable, with the role it needs, to a role the assistant's route does not admit", async () => {
    useStore.setState({ myNamespaces: [] });
    render(<Documents />);
    await settle();
    fireEvent.click(screen.getByRole("button", { name: "Preview Billing notes" }));
    await settle();
    const preview = screen.getByRole("dialog", { name: "Billing notes" });
    expect(within(preview).getByRole("button", { name: "Download text (.md)" })).toBeInTheDocument();
    const ask = within(preview).getByRole("button", { name: "Ask AI about this document" });
    expect(ask).toHaveAttribute("aria-disabled", "true");
    expect(ask).toHaveAccessibleDescription(/^Needs viewer on .+\. An admin of it can grant that\.$/);
  });
});
