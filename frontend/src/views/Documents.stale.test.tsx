// The Library's living-documents pieces: the Possibly stale and Assigned to me filters, the
// check-state header, a row's trust word, the empty and not-supported views, and the
// preview's jump list and callouts above their sections.
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { check, mark } from "../components/docs/fixtures";
import { ApiError } from "../lib/errors";
import { resetNamespaceRoleCache } from "../lib/namespaceRole";
import { useStore } from "../lib/state";
import { axeViolations } from "../test/axe";
import { act, cleanup, render, screen, waitFor, within } from "../test/rtl";
import { Documents } from "./Documents";

const api = vi.hoisted(() => ({
  listKnowledge: vi.fn(),
  getKnowledge: vi.fn(),
  fetchKnowledgePreview: vi.fn(),
  searchKnowledge: vi.fn(),
  documentRevisions: vi.fn(),
  getDatasets: vi.fn(),
  addKnowledge: vi.fn(),
}));
vi.mock("../api", async (importOriginal) => ({ ...(await importOriginal<typeof import("../api")>()), ...api }));
vi.mock("../api/stewardship", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/stewardship")>()),
  listStewardship: vi.fn(async () => ({ items: [] })),
}));
vi.mock("../lib/sharedReads", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../lib/sharedReads")>()),
  sharedCodeRepos: vi.fn(async () => []),
}));
// The document's panels read on their own: their own tests cover them.
vi.mock("../components/docs/DocumentPanels", () => ({ DocumentPanels: () => null }));

const URI = "docs/setup.md";
const TEXT = ["# Setup", "Intro.", "## Install", "Run the installer.", "## Config", "Edit config.yaml."].join("\n");
const CONFIG = mark({ mark_id: "m-cfg", section: "Setup > Config", line: 5 });
const MOVED = mark({ mark_id: "m-mv", section: "Setup > Install", line: 3, trust: "code_moved" });
const ROW = {
  source_uri: URI,
  title: "Setup",
  original_filename: "setup.md",
  description: "",
  tags: [],
  has_blob: false,
  ingested_at: "2026-12-01T10:00:00Z",
  marks: [MOVED, CONFIG],
  tracks_code_in: ["r-1"],
};
const DOC = {
  found: true,
  source_uri: URI,
  title: "Setup",
  tags: [],
  ingested_at: ROW.ingested_at,
  content: TEXT,
  revision: 4,
  text_owner: { kind: "loom" },
  stale_sections: [MOVED, CONFIG],
};
const CHECKED = [check({ note: "Loom has checked acme/api up to 0123456789ab" })];

async function settle() {
  for (let i = 0; i < 3; i++)
    await act(async () => {
      await new Promise((r) => setTimeout(r, 30));
    });
}

const lastOpts = () => api.listKnowledge.mock.calls.at(-1)?.[1] as Record<string, unknown>;

async function library() {
  render(<Documents />);
  await settle();
}

async function openSetup() {
  await library();
  await userEvent.click(screen.getByRole("button", { name: "Preview Setup" }));
  await settle();
  return screen.getByRole("dialog");
}

describe("The Library's stale sections", () => {
  beforeEach(() => {
    api.listKnowledge.mockResolvedValue({ rows: [ROW], next_cursor: null, checked: CHECKED });
    api.getKnowledge.mockResolvedValue(DOC);
    api.fetchKnowledgePreview.mockResolvedValue(null);
    api.documentRevisions.mockResolvedValue([]);
    resetNamespaceRoleCache();
    useStore.setState({
      authed: true,
      whoami: { authenticated: true, subject: "w", org: "acme", roles: ["WRITER"], namespaces: ["team"] },
      identity: { org: "acme", namespace: "team", agent: "loom-ui" },
      view: "knowledge",
      pendingDocSourceUri: null,
    });
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    history.replaceState(null, "", "/");
  });

  it("sends the filters with the stale list's order and names no new field in fields", async () => {
    await library();
    const fields = lastOpts().fields;
    expect(lastOpts()).not.toHaveProperty("stale");
    await userEvent.click(screen.getByRole("button", { name: "Possibly stale" }));
    await settle();
    expect(lastOpts()).toMatchObject({ stale: true, order: "stale_since", fields });
    expect(lastOpts()).not.toHaveProperty("mine");
    await userEvent.click(screen.getByRole("button", { name: "Assigned to me" }));
    await settle();
    expect(lastOpts()).toMatchObject({ stale: true, order: "stale_since", mine: true, fields });
    for (const call of api.listKnowledge.mock.calls) {
      const sent = (call[1] as { fields?: string[] }).fields ?? [];
      for (const field of ["marks", "text_owner", "tracks_code_in", "steward", "responsible"])
        expect(sent).not.toContain(field);
    }
  });

  it("spends no row on the filters in a library with no tracked or stewarded document", async () => {
    const plain = { ...ROW, marks: [], tracks_code_in: [] };
    api.listKnowledge.mockResolvedValue({ rows: [plain], next_cursor: null, checked: [] });
    await library();
    expect(screen.getByRole("button", { name: "Preview Setup" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Possibly stale" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Assigned to me" })).toBeNull();
  });

  it("shows each row's trust word, and the check state above the stale list", async () => {
    await library();
    expect(screen.getByText("Possibly stale (1)")).toBeInTheDocument();
    expect(screen.getByText("Code moved (1)")).toBeInTheDocument();
    expect(screen.queryByText("Loom has checked acme/api up to 0123456789ab")).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Possibly stale" }));
    await settle();
    expect(screen.getByText("Loom has checked acme/api up to 0123456789ab")).toBeInTheDocument();
  });

  it("names the Stewardship dialog when nothing listed is the caller's to act on", async () => {
    await library();
    api.listKnowledge.mockResolvedValue({ rows: [], next_cursor: null, checked: [] });
    await userEvent.click(screen.getByRole("button", { name: "Assigned to me" }));
    await settle();
    const empty = screen.getByText(/^Nothing here is assigned to you; set stewards with/);
    expect(empty).toHaveTextContent("Nothing here is assigned to you; set stewards with Stewardship…");
    expect(within(empty).getByRole("button", { name: "Stewardship…" })).toBeInTheDocument();
  });

  it("says no library is empty while the read after a filter is turned off is out", async () => {
    await library();
    api.listKnowledge.mockResolvedValue({ rows: [], next_cursor: null, checked: CHECKED });
    await userEvent.click(screen.getByRole("button", { name: "Possibly stale" }));
    await settle();
    let land: (answer: unknown) => void = () => {};
    api.listKnowledge.mockReturnValue(new Promise((resolve) => (land = resolve)));
    await userEvent.click(screen.getByRole("button", { name: "Possibly stale" }));
    await settle();
    expect(lastOpts()).not.toHaveProperty("stale");
    expect(screen.queryByText("Your library is empty")).toBeNull();
    expect(screen.getByRole("button", { name: "Possibly stale" })).toBeInTheDocument();
    await act(async () => land({ rows: [ROW], next_cursor: null, checked: CHECKED }));
    await settle();
    expect(screen.getByRole("button", { name: "Preview Setup" })).toBeInTheDocument();
  });

  it("keeps no check state of an earlier read after a failed one", async () => {
    await library();
    expect(screen.getByRole("button", { name: "Possibly stale" })).toBeInTheDocument();
    api.listKnowledge.mockRejectedValue(new Error("unavailable"));
    await userEvent.type(screen.getByLabelText("Search library"), "tag:spec");
    await waitFor(() => expect(lastOpts()).toMatchObject({ tags: ["spec"] }));
    await settle();
    expect(screen.queryByRole("button", { name: "Preview Setup" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Possibly stale" })).toBeNull();
  });

  it("lists nothing from a server that ignores the filter, and offers no more of it", async () => {
    await library();
    api.listKnowledge.mockResolvedValue({ rows: [ROW], next_cursor: "c2", ignored_args: ["stale", "order"] });
    await userEvent.click(screen.getByRole("button", { name: "Possibly stale" }));
    await settle();
    expect(screen.getByText("This server does not support stale; nothing was listed.")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Preview Setup" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Load more" })).toBeNull();
  });

  it("adds no page a server that ignores the filter answers to Load more, and says so", async () => {
    await library();
    api.listKnowledge.mockResolvedValue({ rows: [ROW], next_cursor: "c2", checked: CHECKED });
    await userEvent.click(screen.getByRole("button", { name: "Possibly stale" }));
    await settle();
    const other = { ...ROW, source_uri: "docs/other.md", title: "Other", marks: [] };
    api.listKnowledge.mockResolvedValue({ rows: [other], next_cursor: "c3", ignored_args: ["stale", "order"] });
    await userEvent.click(screen.getByRole("button", { name: "Load more" }));
    await settle();
    expect(lastOpts()).toMatchObject({ cursor: "c2", stale: true });
    expect(screen.getByText("This server does not support stale; nothing was listed.")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Preview Other" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Load more" })).toBeNull();
  });

  it("lists nothing from a server that refuses the stale list's order, and says so", async () => {
    await library();
    api.listKnowledge.mockRejectedValue(
      new ApiError({ status: 422, detail: { code: "VALIDATION_FAILED", errors: [{ loc: ["order"] }] } }),
    );
    await userEvent.click(screen.getByRole("button", { name: "Possibly stale" }));
    await settle();
    expect(screen.getByText("This server does not support order; nothing was listed.")).toBeInTheDocument();
  });

  it("opens a marked document on its text, each callout above its section, with no axe violation", async () => {
    const dialog = await openSetup();
    const disclosure = within(dialog).getByRole("button", { name: /Extracted text/ });
    expect(disclosure).toHaveAttribute("aria-expanded", "true");
    // The text stands where the original file would be: no placeholder for a missing one.
    expect(within(dialog).queryByText(/No original file/)).toBeNull();
    const order = [...dialog.querySelectorAll("section[id^='mark-callout-'], pre")].map((el) =>
      el.tagName === "PRE" ? el.textContent?.split("\n")[0] : el.getAttribute("aria-labelledby"),
    );
    expect(order).toEqual([
      "# Setup",
      "mark-callout-m-mv-title",
      "## Install",
      "mark-callout-m-cfg-title",
      "## Config",
    ]);
    expect(within(dialog).getByRole("region", { name: "Setup > Config" })).toHaveTextContent(CONFIG.note ?? "");
    expect(await axeViolations(dialog)).toEqual([]);
  });

  it("puts the jump list above the disclosure and outside it, titled by the trust word", async () => {
    const dialog = await openSetup();
    const jump = within(dialog).getByRole("region", { name: "Possibly stale (1) · Code moved (1)" });
    const disclosure = within(dialog).getByRole("button", { name: /Extracted text/ });
    expect(disclosure.parentElement?.contains(jump)).toBe(false);
    expect(jump.compareDocumentPosition(disclosure) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    await userEvent.click(disclosure);
    expect(disclosure).toHaveAttribute("aria-expanded", "false");
    expect(within(dialog).getByRole("region", { name: "Possibly stale (1) · Code moved (1)" })).toBeVisible();
  });

  it.each([
    [4, { expected_revision: 4 }],
    // A document stored before revisions were numbered reads as 0, which no guard names.
    [0, {}],
  ])("sends a callout's Replace… of text at revision %i over the revision read", async (revision, guard) => {
    api.getKnowledge.mockResolvedValue({ ...DOC, revision });
    api.addKnowledge.mockResolvedValue({ doc_id: "d", chunks_created: 1, embedding_model: "", embedding_dim: 0 });
    const dialog = await openSetup();
    const callout = within(dialog).getByRole("region", { name: "Setup > Config" });
    await userEvent.click(within(callout).getByRole("button", { name: "Replace…" }));
    await settle();
    const form = screen.getByRole("dialog", { name: "Replace content" });
    await userEvent.click(within(form).getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(api.addKnowledge).toHaveBeenCalledTimes(1));
    const sent = api.addKnowledge.mock.calls[0][1] as Record<string, unknown>;
    expect(sent.content).toBe(TEXT);
    expect(Object.hasOwn(sent, "expected_revision") ? { expected_revision: sent.expected_revision } : {}).toEqual(
      guard,
    );
  });

  it("opens a link to a marked section (the worklist's) at its callout, and drops the mark from the address", async () => {
    history.replaceState(null, "", `/knowledge?doc=${encodeURIComponent(URI)}&mark=m-cfg`);
    useStore.setState({ pendingDocSourceUri: URI });
    await library();
    const dialog = screen.getByRole("dialog");
    await waitFor(() => expect(within(dialog).getByRole("region", { name: "Setup > Config" })).toHaveFocus());
    expect(new URLSearchParams(window.location.search).get("mark")).toBeNull();
    expect(new URLSearchParams(window.location.search).get("doc")).toBe(URI);
  });

  it("focuses an entry's callout, opening the disclosure when it is closed", async () => {
    const dialog = await openSetup();
    const jump = within(dialog).getByRole("region", { name: "Possibly stale (1) · Code moved (1)" });
    await userEvent.click(within(jump).getByRole("button", { name: /Setup > Install/ }));
    expect(within(dialog).getByRole("region", { name: "Setup > Install" })).toHaveFocus();
    const disclosure = within(dialog).getByRole("button", { name: /Extracted text/ });
    await userEvent.click(disclosure);
    expect(within(dialog).queryByRole("region", { name: "Setup > Config" })).toBeNull();
    await userEvent.click(within(jump).getByRole("button", { name: /Setup > Config/ }));
    expect(disclosure).toHaveAttribute("aria-expanded", "true");
    await waitFor(() => expect(within(dialog).getByRole("region", { name: "Setup > Config" })).toHaveFocus());
  });
});
