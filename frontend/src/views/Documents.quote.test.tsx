// "Check a quote" in the Library's document preview: offered for a document whose text was
// read, sent for that document at the revision the preview read, started again empty for
// another document, and worded for a document a connected source serves.
import { act, cleanup, fireEvent, render, screen, within } from "../test/rtl";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { useStore } from "../lib/state";
import { resetNamespaceRoleCache } from "../lib/namespaceRole";
import { Documents } from "./Documents";

const api = vi.hoisted(() => ({
  listKnowledge: vi.fn(),
  listCollections: vi.fn(),
  getKnowledge: vi.fn(),
  fetchKnowledgePreview: vi.fn(),
  checkQuote: vi.fn(),
}));
vi.mock("../api", async (importOriginal) => ({ ...(await importOriginal<typeof import("../api")>()), ...api }));

const BILLING = {
  source_uri: "notes/billing.md",
  title: "Billing notes",
  original_filename: "",
  tags: [],
  has_blob: false,
};
const PLAN = { ...BILLING, source_uri: "notes/plan.md", title: "Plan" };
const QUOTE = "Invoices go out on Fridays";
const TEXT = `Billing.\n${QUOTE} unless the month ends.`;
// How long a wait on an element may take: the list and the preview each make a read.
const WAIT = { timeout: 10_000 };

/** The preview dialog of a listed document, once the preview has read its text. */
async function preview(title: string) {
  fireEvent.click(await screen.findByRole("button", { name: `Preview ${title}` }, WAIT));
  const dialog = await screen.findByRole("dialog", { name: title }, WAIT);
  await within(dialog).findByRole("button", { name: "Extracted text (what your agents search)", expanded: true }, WAIT);
  return dialog;
}

async function check(dialog: HTMLElement) {
  fireEvent.click(within(dialog).getByRole("button", { name: "Check a quote" }));
  fireEvent.change(within(dialog).getByLabelText("Quote"), { target: { value: QUOTE } });
  await act(async () => {
    fireEvent.click(within(dialog).getByRole("button", { name: "Check quote" }));
  });
  return within(dialog).getByRole("status");
}

describe("Check a quote in the document preview", () => {
  beforeEach(() => {
    resetNamespaceRoleCache();
    api.listKnowledge.mockResolvedValue({ rows: [BILLING, PLAN], total: 2, next_cursor: null });
    api.listCollections.mockResolvedValue({ collections: [], next_cursor: null });
    api.getKnowledge.mockImplementation(async (_place: unknown, uri: string) => ({
      found: true,
      content: TEXT,
      source_uri: uri,
      revision: uri === BILLING.source_uri ? 4 : 1,
    }));
    api.checkQuote.mockResolvedValue({ verdict: "found", reason: "" });
    useStore.setState({
      authed: true,
      whoami: { authenticated: true, subject: "v", org: "acme", roles: ["VIEWER"], namespaces: ["team"] },
      myNamespaces: [{ namespace: "team", role: "viewer", status: "active", kind: "memory" } as never],
      identity: { org: "acme", namespace: "team", agent: "loom-ui" },
      view: "knowledge",
    });
    history.replaceState(null, "", "/library");
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  it("checks the quote against the previewed document at the revision the preview read", async () => {
    render(<Documents />);
    // A viewer reads the document, so a viewer checks a quote of it.
    const status = await check(await preview("Billing notes"));
    expect(api.checkQuote).toHaveBeenCalledWith(
      { org: "acme", namespace: "team" },
      "notes/billing.md",
      4,
      QUOTE,
      expect.any(AbortSignal),
    );
    // The place is found in the text the preview read.
    expect(status).toHaveTextContent(`${QUOTE} unless the month ends.`);
    expect(status.querySelector("mark")).toHaveTextContent(QUOTE);
  });

  it("starts empty for another document", async () => {
    render(<Documents />);
    let dialog = await preview("Billing notes");
    fireEvent.click(within(dialog).getByRole("button", { name: "Check a quote" }));
    fireEvent.change(within(dialog).getByLabelText("Quote"), { target: { value: QUOTE } });
    fireEvent.click(within(dialog).getByRole("button", { name: "Close" }));
    dialog = await preview("Plan");
    const toggle = within(dialog).getByRole("button", { name: "Check a quote" });
    expect(toggle).toHaveAttribute("aria-expanded", "false");
    fireEvent.click(toggle);
    expect(within(dialog).getByLabelText("Quote")).toHaveValue("");
  });

  it("is not offered for a document whose text could not be read", async () => {
    api.getKnowledge.mockResolvedValue({ found: false, source_uri: BILLING.source_uri });
    render(<Documents />);
    const dialog = await preview("Billing notes");
    expect(within(dialog).queryByRole("button", { name: "Check a quote" })).not.toBeInTheDocument();
  });

  it("says a connected source's document is not checked, beside the document it shows", async () => {
    // The Library lists and previews a document a connected source serves as it does one
    // it stores, and the check compares only what Loom stores: it answers `missing`.
    api.checkQuote.mockResolvedValue({ verdict: "unchecked", reason: "missing" });
    render(<Documents />);
    const status = await check(await preview("Billing notes"));
    expect(status).toHaveTextContent("Not checked");
    expect(status).toHaveTextContent("This library stores no live document at this address.");
    expect(status).toHaveTextContent(
      "a connected source serves it, and a connected source's documents are not checked",
    );
    expect(status).not.toHaveTextContent("no longer");
  });
});
