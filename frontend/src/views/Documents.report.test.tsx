// "Report a problem…" in the Library's document preview: it reports the document on
// screen at the revision the preview read, in the place its row lives in, and at a record
// time it is offered only once the preview holds the document of that time.
import { cleanup, fireEvent, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Coverage } from "../api";
import { getKnowledge as dialogRead } from "../api/knowledge";
import { submitReport } from "../api/reports";
import type { ReportProblemProps } from "../flows/ReportProblemDialog";
import { useStore } from "../lib/state";
import { resetNamespaceRoleCache } from "../lib/namespaceRole";
import { Documents } from "./Documents";
// Loaded with the file: the button imports the dialog on its first press, and a test's
// time bound is not for that first load.
import "../flows/ReportProblemDialog";

const api = vi.hoisted(() => ({
  listKnowledge: vi.fn(),
  listCollections: vi.fn(),
  getKnowledge: vi.fn(),
  fetchKnowledgePreview: vi.fn(),
}));
vi.mock("../api", async (importOriginal) => ({ ...(await importOriginal<typeof import("../api")>()), ...api }));
// The dialog reads a document through this module and the preview through the barrel
// above: a spy of its own tells the dialog's read from the preview's.
vi.mock("../api/knowledge", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/knowledge")>()),
  getKnowledge: vi.fn(),
}));
vi.mock("../api/reports", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/reports")>()),
  submitReport: vi.fn(),
}));
// The button as it is, with what the preview handed it kept for the test.
type Handed = Omit<ReportProblemProps, "onClose">;
const handed = vi.hoisted(() => ({ props: [] as unknown[] }));
vi.mock("../flows/ReportProblemButton", async (importOriginal) => {
  const real = await importOriginal<typeof import("../flows/ReportProblemButton")>();
  return {
    ...real,
    ReportProblemButton: (props: Handed) => {
      handed.props.push(props);
      return <real.ReportProblemButton {...props} />;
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
const PLACE = { org: "acme", namespace: "team" };
const TARGET = { kind: "document", uri: BILLING.source_uri };
const THEN = "2030-01-01T09:00:00Z";
const COVERAGE: Coverage = {
  clock: "record",
  known_as_of: THEN,
  namespace: "team",
  complete: true,
  gaps: [],
  todays: ["access", "title", "tags"],
  summary: "Documents as recorded at 2030-01-01 09:00:00 UTC in namespace team: complete.",
};
/** The document as today's read serves it, and as a read at `THEN` does. */
const TODAY = { found: true, content: "Billing.", source_uri: BILLING.source_uri, doc_id: "doc-billing", revision: 4 };
const AT_THEN = {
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
  history_coverage: COVERAGE,
};
// How long a wait on an element may take: the list and the preview each make a read.
const WAIT = { timeout: 10_000 };
const BUTTON = "Report a problem…: Billing notes";

function signIn(role: "viewer" | "writer") {
  useStore.setState({
    authed: true,
    whoami: { authenticated: true, subject: "p", org: "acme", roles: [role.toUpperCase()], namespaces: ["team"] },
    myNamespaces: [{ namespace: "team", role, status: "active", kind: "memory" } as never],
    identity: { org: "acme", namespace: "team", agent: "loom-ui" },
    view: "knowledge",
  });
}

/** The preview dialog of the listed document, as soon as it is open. */
async function openPreview() {
  fireEvent.click(await screen.findByRole("button", { name: "Preview Billing notes" }, WAIT));
  return screen.findByRole("dialog", { name: "Billing notes" }, WAIT);
}

/** What the preview last handed the button. */
const lastHanded = () => handed.props.at(-1) as Handed | undefined;
const reportButton = (dialog: HTMLElement) => within(dialog).queryByRole("button", { name: BUTTON });

describe("Report a problem in the document preview", () => {
  beforeEach(() => {
    resetNamespaceRoleCache();
    sessionStorage.clear();
    handed.props.length = 0;
    api.listKnowledge.mockResolvedValue({ rows: [BILLING], total: 1, next_cursor: null });
    api.listCollections.mockResolvedValue({ collections: [], next_cursor: null });
    api.getKnowledge.mockResolvedValue(TODAY);
    api.fetchKnowledgePreview.mockResolvedValue(null);
    signIn("writer");
    history.replaceState(null, "", "/library");
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    history.replaceState(null, "", "/");
  });

  // Fails when the report is filed in the page's namespace and not the row's, under the
  // address in place of the title, or without the copy and the revision the preview read.
  it("the preview hands the report the document, its place, its name and the revision it read", async () => {
    render(<Documents />);
    const dialog = await openPreview();
    await within(dialog).findByRole(
      "button",
      { name: "Extracted text (what your agents search)", expanded: true },
      WAIT,
    );
    expect(reportButton(dialog)).toBeVisible();
    expect(lastHanded()).toEqual({
      place: PLACE,
      target: TARGET,
      name: "Billing notes",
      read: { write: { kind: "document", docId: "doc-billing", revision: 4 } },
    });
  });

  // Fails when the dialog reads the document again and reports what it finds, when the
  // report names another copy or revision than the one on screen, or when closing the
  // dialog drops the focus or the preview under it.
  it("a writer files the previewed revision, and the focus returns to the button", async () => {
    vi.mocked(submitReport).mockResolvedValue({ report_id: "rep-1", state: "open", version: 1 });
    const user = userEvent.setup();
    render(<Documents />);
    const dialog = await openPreview();
    await within(dialog).findByRole(
      "button",
      { name: "Extracted text (what your agents search)", expanded: true },
      WAIT,
    );
    const button = within(dialog).getByRole("button", { name: BUTTON });
    const title = "Report a problem · Billing notes";
    await user.click(button);
    await user.click(
      within(await screen.findByRole("dialog", { name: title }, WAIT)).getByRole("button", { name: "Cancel" }),
    );
    await waitFor(() => expect(screen.queryByRole("dialog", { name: title })).toBeNull());
    expect(button).toHaveFocus();
    expect(screen.getByRole("dialog", { name: "Billing notes" })).toBeVisible();

    await user.click(button);
    const report = await screen.findByRole("dialog", { name: title }, WAIT);
    await user.click(within(report).getByRole("radio", { name: "Out of date" }));
    await user.click(within(report).getByLabelText("What is wrong (required)"));
    await user.paste("Refunds moved to the finance team.");
    await user.click(within(report).getByRole("button", { name: "File report" }));
    expect(await within(report).findByText("Problem report filed", {}, WAIT)).toBeVisible();
    expect(submitReport).toHaveBeenCalledTimes(1);
    expect(submitReport).toHaveBeenCalledWith(
      PLACE,
      {
        target_kind: "document",
        target_key: BILLING.source_uri,
        target_doc_id: "doc-billing",
        target_version: 4,
        kind: "outdated",
        problem: "Refunds moved to the finance team.",
      },
      { idempotencyKey: expect.any(String) },
    );
    // The preview handed over the copy and the revision: the dialog read nothing.
    expect(dialogRead).not.toHaveBeenCalled();
  }, 20_000);

  // Fails when the control is hidden from a viewer, or a viewer's press opens the dialog.
  it("a viewer sees the button unavailable with the role it needs", async () => {
    signIn("viewer");
    render(<Documents />);
    const dialog = await openPreview();
    const button = within(dialog).getByRole("button", { name: BUTTON });
    expect(button).toHaveAttribute("aria-disabled", "true");
    expect(button).toHaveAccessibleDescription("Needs writer on team. An admin of it can grant that.");
    fireEvent.click(button);
    expect(screen.queryByRole("dialog", { name: /^Report a problem/ })).toBeNull();
    expect(submitReport).not.toHaveBeenCalled();
  });

  // Fails when the button waits for the read, so the row of actions shifts when it lands,
  // or when it names a copy the preview does not hold.
  it("names no copy while the document is still being read", async () => {
    api.getKnowledge.mockReturnValue(new Promise(() => {}));
    render(<Documents />);
    const dialog = await openPreview();
    expect(reportButton(dialog)).toBeVisible();
    expect(lastHanded()?.read).toEqual({ write: { kind: "document", docId: "", revision: 0 } });
  });

  // Fails when a report filed at a record time names today's revision, which the person
  // was not shown.
  it("at a record time the write names the revision on screen", async () => {
    api.getKnowledge.mockResolvedValue(AT_THEN);
    history.replaceState(null, "", `/library?known_as_of=${THEN}`);
    render(<Documents />);
    const dialog = await openPreview();
    await within(dialog).findByText("Billing, as it was.", {}, WAIT);
    expect(reportButton(dialog)).toBeVisible();
    expect(lastHanded()).toEqual({
      place: PLACE,
      target: TARGET,
      name: "Billing notes",
      read: { write: { kind: "document", docId: "doc-billing", revision: 2 } },
    });
  });

  // Fails when the button is offered with nothing of the time on screen: its dialog would
  // read and report today's revision.
  it("at a record time the preview offers no report until it holds the document of that time", async () => {
    let land: (doc: unknown) => void = () => {};
    api.getKnowledge.mockReturnValue(
      new Promise((resolve) => {
        land = resolve;
      }),
    );
    history.replaceState(null, "", `/library?known_as_of=${THEN}`);
    render(<Documents />);
    let dialog = await openPreview();
    // While the read is out.
    expect(reportButton(dialog)).toBeNull();
    // An answer that carries no coverage is today's document: nothing of the time is shown.
    land(TODAY);
    expect(await within(dialog).findByText("The document could not be read at the time set.", {}, WAIT)).toBeVisible();
    expect(reportButton(dialog)).toBeNull();
    expect(handed.props).toEqual([]);
    // An answer of that time: the button, with the revision of then.
    fireEvent.click(within(dialog).getByRole("button", { name: "Close" }));
    api.getKnowledge.mockResolvedValue(AT_THEN);
    dialog = await openPreview();
    await within(dialog).findByText("Billing, as it was.", {}, WAIT);
    expect(reportButton(dialog)).toBeVisible();
    expect(lastHanded()?.read).toEqual({ write: { kind: "document", docId: "doc-billing", revision: 2 } });
  });
});
