// "Schema check" in the Library's document preview: offered for a document whose text was
// read, read only when a person opens it, for that document in the place its row lives in,
// kept open for the next document, and out of reach while the preview shows the document
// of a record time or of a picked revision.
import { cleanup, fireEvent, render, screen, waitFor, within } from "../test/rtl";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { getSchemaCheck, type SchemaCheckRead } from "../api/schemaChecks";
import type { SchemaCheckProps } from "../flows/SchemaCheckPanel";
import { useStore } from "../lib/state";
import { resetNamespaceRoleCache } from "../lib/namespaceRole";
import { Documents } from "./Documents";

const api = vi.hoisted(() => ({
  listKnowledge: vi.fn(),
  listCollections: vi.fn(),
  getKnowledge: vi.fn(),
  fetchKnowledgePreview: vi.fn(),
}));
vi.mock("../api", async (importOriginal) => ({ ...(await importOriginal<typeof import("../api")>()), ...api }));
vi.mock("../api/schemaChecks", () => ({ getSchemaCheck: vi.fn(), runSchemaCheck: vi.fn() }));
// The panel as it is, with what the preview handed it kept for the test.
const handed = vi.hoisted(() => ({ props: [] as SchemaCheckProps[] }));
vi.mock("../flows/SchemaCheckPanel", async (importOriginal) => {
  const real = await importOriginal<typeof import("../flows/SchemaCheckPanel")>();
  return {
    SchemaCheckPanel: (props: SchemaCheckProps) => {
      handed.props.push(props);
      return <real.SchemaCheckPanel {...props} />;
    },
  };
});

const BILLING = {
  source_uri: "notes/billing.md",
  title: "Billing notes",
  original_filename: "",
  tags: [],
  has_blob: false,
};
const PLAN = { ...BILLING, source_uri: "notes/plan.md", title: "Plan" };
const SHA = "c".repeat(64);
const PLACE = { org: "acme", namespace: "team" };
const THEN = "2030-01-01T09:00:00Z";
/** The document as a read at `THEN`, or of an earlier revision, serves it. */
const EARLIER = {
  found: true,
  source_uri: BILLING.source_uri,
  title: BILLING.title,
  content: null,
  doc_id: "doc-billing",
  revision: 2,
  as_recorded: "identified",
  passages: [{ chunk_idx: 0, doc_version: 7, revision: 2, content: "Billing, as it was." }],
  recorded_at: "2029-12-30T10:00:00Z",
  since: "unchanged",
  history_coverage: {
    clock: "record",
    known_as_of: THEN,
    namespace: "team",
    complete: true,
    gaps: [],
    todays: ["access", "title", "tags"],
    summary: "Documents as recorded at 2030-01-01 09:00:00 UTC in namespace team: complete.",
  },
};
/** A check in state drift, whose newest result is of the content of now. */
const DRIFTED: SchemaCheckRead = {
  found: true,
  item: {
    target_kind: "document",
    target_key: BILLING.source_uri,
    agent: "-",
    source: "warehouse",
    objects: [{ database: "sales", table: "orders", column: "amount", type: "Float" }],
    definition_id: "def-1",
    defined_by: "human:ana@example.com",
    defined_at: "2026-03-01T10:00:00Z",
    of_current_content: true,
    state: "drift",
    last_result: { result_id: "r-1" },
  },
  results: [
    {
      result_id: "r-1",
      outcome: "drift",
      reason: null,
      checked_at: "2026-03-02T10:00:00Z",
      checked_by: "human:ana@example.com",
      of_current_content: true,
      of_current_definition: true,
      ok_count: 0,
      findings: [
        { database: "sales", table: "orders", column: "amount", finding: "column_missing", expected: "Float" },
      ],
    },
  ],
  next_before: null,
};
// How long a wait on an element may take: the list and the preview each make a read.
const WAIT = { timeout: 10_000 };

/** The preview dialog of a listed document, once the preview has read its text. */
async function preview(title: string) {
  fireEvent.click(await screen.findByRole("button", { name: `Preview ${title}` }, WAIT));
  const dialog = await screen.findByRole("dialog", { name: title }, WAIT);
  await within(dialog).findByRole("button", { name: "Extracted text (what your agents search)", expanded: true }, WAIT);
  return dialog;
}

describe("Schema check in the document preview", () => {
  beforeEach(() => {
    resetNamespaceRoleCache();
    sessionStorage.clear();
    handed.props.length = 0;
    api.listKnowledge.mockResolvedValue({ rows: [BILLING, PLAN], total: 2, next_cursor: null });
    api.listCollections.mockResolvedValue({ collections: [], next_cursor: null });
    api.getKnowledge.mockImplementation(async (_place: unknown, uri: string) => ({
      found: true,
      content: "Billing.",
      source_uri: uri,
      doc_id: uri === BILLING.source_uri ? "doc-billing" : "doc-plan",
      revision: uri === BILLING.source_uri ? 4 : 1,
      content_sha256: SHA,
    }));
    vi.mocked(getSchemaCheck).mockResolvedValue({ found: false, item: null, results: [], next_before: null });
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

  // Fails when opening a document reads its check, when the check is read in another place
  // or under another name than the row's, or when the panel loses the write the preview read.
  it("the preview offers Schema check and reads when it is opened", async () => {
    render(<Documents />);
    const dialog = await preview("Billing notes");
    const heading = within(dialog).getByRole("button", { name: "Schema check" });
    expect(heading).toHaveAttribute("aria-expanded", "false");
    expect(getSchemaCheck).not.toHaveBeenCalled();
    fireEvent.click(heading);
    expect(heading).toHaveAttribute("aria-expanded", "true");
    expect(await within(dialog).findByText("No schema check is attached.", {}, WAIT)).toBeVisible();
    expect(getSchemaCheck).toHaveBeenCalledTimes(1);
    expect(getSchemaCheck).toHaveBeenCalledWith(
      PLACE,
      { kind: "document", uri: "notes/billing.md" },
      { signal: expect.any(AbortSignal) },
    );
    expect(handed.props.at(-1)?.read).toEqual({
      sha: SHA,
      write: { kind: "document", docId: "doc-billing", revision: 4 },
    });
  });

  // Fails when the choice is kept per document, or not kept at all.
  it("an open section is remembered for the next document", async () => {
    render(<Documents />);
    let dialog = await preview("Billing notes");
    fireEvent.click(within(dialog).getByRole("button", { name: "Schema check" }));
    await within(dialog).findByText("No schema check is attached.", {}, WAIT);
    fireEvent.click(within(dialog).getByRole("button", { name: "Close" }));
    dialog = await preview("Plan");
    expect(within(dialog).getByRole("button", { name: "Schema check" })).toHaveAttribute("aria-expanded", "true");
    await waitFor(() =>
      expect(getSchemaCheck).toHaveBeenLastCalledWith(
        PLACE,
        { kind: "document", uri: "notes/plan.md" },
        { signal: expect.any(AbortSignal) },
      ),
    );
    expect(getSchemaCheck).toHaveBeenCalledTimes(2);
    // Closed again, the next document reads nothing.
    fireEvent.click(within(dialog).getByRole("button", { name: "Schema check" }));
    fireEvent.click(within(dialog).getByRole("button", { name: "Close" }));
    dialog = await preview("Billing notes");
    expect(within(dialog).getByRole("button", { name: "Schema check" })).toHaveAttribute("aria-expanded", "false");
    expect(getSchemaCheck).toHaveBeenCalledTimes(2);
  });

  it("is not offered for a document whose text could not be read", async () => {
    api.getKnowledge.mockResolvedValue({ found: false, source_uri: BILLING.source_uri });
    render(<Documents />);
    const dialog = await preview("Billing notes");
    expect(within(dialog).queryByRole("button", { name: "Schema check" })).not.toBeInTheDocument();
  });

  // Fails when the section can be reached while the preview shows the document of a record
  // time or of a picked revision: the check's newest result is of the content of now, and
  // "Report this result…" would cite it in a report that names the revision on screen.
  it.each([
    ["at a record time", `/library?known_as_of=${THEN}`],
    ["on a picked revision", "/library"],
  ])("%s the section and its report are out of reach", async (_name, url) => {
    api.getKnowledge.mockResolvedValue(EARLIER);
    vi.mocked(getSchemaCheck).mockResolvedValue(DRIFTED);
    history.replaceState(null, "", url);
    render(<Documents />);
    fireEvent.click(await screen.findByRole("button", { name: "Preview Billing notes" }, WAIT));
    const dialog = await screen.findByRole("dialog", { name: "Billing notes" }, WAIT);
    await within(dialog).findByText("Billing, as it was.", {}, WAIT);
    expect(within(dialog).queryByRole("button", { name: "Schema check" })).toBeNull();
    // Opened all the same, with a drift read: the control is drawn in the part of the panel
    // that is hidden, where no pointer and no key reaches it.
    fireEvent.click(within(dialog).getByRole("button", { name: "Schema check", hidden: true }));
    const report = await within(dialog).findByRole("button", { name: /^Report this result…/, hidden: true }, WAIT);
    expect(report).not.toBeVisible();
    expect(within(dialog).queryByRole("button", { name: /^Report this result…/ })).toBeNull();
  });
});
