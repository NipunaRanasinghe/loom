/**
 * The Library's add dialog: a picked file is badged with the format this deployment
 * reads it as, uploaded as its bytes and ingested, and its job followed until it
 * publishes; a format no extractor reads is refused before anything is sent; a job
 * that fails says why; pasted text is a text write. The date field sends the start of the
 * day typed, and a day the server does not store is refused before sending. A replace
 * fills the source link and the date field from the document and sends an untouched date
 * back as read, and a link that is not https is refused before sending.
 * An add creates only and a replace writes over the revision opened; a conflict stores
 * nothing and says what is live instead.
 */
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api")>()),
  knowledgeFormats: vi.fn(),
  uploadKnowledgeFile: vi.fn(),
  ingestKnowledge: vi.fn(),
  knowledgeIngestStatus: vi.fn(),
  addKnowledge: vi.fn(),
  cancelIngestion: vi.fn(),
  listKnowledge: vi.fn(),
  liveRevision: vi.fn(),
  listCollections: vi.fn(),
}));
// The cases of a held document are read only when an administrator opens them.
vi.mock("../api/suiteResults", () => ({ readSuiteResults: vi.fn(), getSuiteAt: vi.fn() }));
vi.mock("../lib/errorWords", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../lib/errorWords")>()),
  toastCommitted: vi.fn(),
}));
vi.mock("../components/Toast", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../components/Toast")>()),
  toast: vi.fn(),
  toastError: vi.fn(),
}));
import { toast, toastError } from "../components/Toast";
import { toastCommitted } from "../lib/errorWords";
import {
  type CollectionEntry,
  type KnowledgeUpload,
  type LiveRevision,
  addKnowledge,
  cancelIngestion,
  ingestKnowledge,
  type KnowledgeIngestStatus,
  knowledgeFormats,
  knowledgeIngestStatus,
  listCollections,
  listKnowledge,
  liveRevision,
  uploadKnowledgeFile,
} from "../api";
import { readSuiteResults } from "../api/suiteResults";
import { dayAt, dayBound } from "../components/DateRange";
import { invalidateSharedCollections } from "../lib/collectionPlaces";
import { holdLink } from "../lib/legalHolds";
import { ingestClock } from "../lib/fileIngest";
import { ApiError } from "../lib/errors";
import { MAX_READ } from "../lib/folderUpload";
import { useStore } from "../lib/state";
import { axeViolations } from "../test/axe";
import { AddDocumentDialog } from "./AddDocumentDialog";

const realSleep = ingestClock.sleep;

const identity = { org: "o", namespace: "n" };
// When the text of the document a replace opens was written, as its list row says.
const LISTED_AT = "2026-12-12T10:04:00";
// The document a replace opens, as its list row shows it.
const LISTED: LiveRevision = { revision: 3, ingested_at: LISTED_AT, title: "Spec", tags: [] };

function status(state: string, more: Partial<KnowledgeIngestStatus> = {}): KnowledgeIngestStatus {
  return {
    found: true,
    ingestion_id: "job-1",
    source_uri: "spec.pdf",
    state,
    stage: "",
    error_code: "",
    error_message: "",
    format: "pdf",
    coverage: null,
    warnings: [],
    chunks: 4,
    revision: 1,
    ...more,
  };
}

function mount(
  onAdded = vi.fn(),
  onOpenChange = vi.fn(),
  replaceMode?: {
    sourceUri: string;
    live?: LiveRevision;
    title?: string;
    sourceLink?: string | null;
    sourceModifiedAt?: string | null;
    text?: string;
  },
  onReload = vi.fn(),
) {
  render(
    <AddDocumentDialog
      open
      onOpenChange={onOpenChange}
      identity={identity}
      onAdded={onAdded}
      replaceMode={replaceMode && { listedAt: LISTED_AT, title: LISTED.title, ...replaceMode }}
      onReload={onReload}
    />,
  );
  return { dialog: screen.getByRole("dialog"), onAdded, onOpenChange, onReload };
}

async function pick(name: string, type = "") {
  const user = userEvent.setup({ applyAccept: false });
  await user.upload(screen.getByLabelText("Choose a file to upload"), new File(["%PDF-1.7"], name, { type }));
  return user;
}

// What a text write that stored the document answers.
const STORED = { doc_id: "d", chunks_created: 1, embedding_model: "m", embedding_dim: 1 };

/** The Paste tab with a text and an address: what an Add of pasted text needs. */
async function paste(dialog: HTMLElement) {
  const user = userEvent.setup();
  await user.click(within(dialog).getByRole("tab", { name: "Paste text" }));
  await user.type(within(dialog).getByLabelText("Content"), "Step 1: page the owner.");
  await user.type(within(dialog).getByLabelText(/^Source URI/), "kb://runbook");
  return user;
}

describe("AddDocumentDialog", () => {
  beforeEach(() => {
    ingestClock.sleep = async () => {}; // follow a job without waiting out its polls
    vi.mocked(knowledgeFormats).mockResolvedValue({
      formats: [
        { format: "pdf", extensions: ["pdf"], media_types: ["application/pdf"], available: true },
        { format: "pptx", extensions: ["pptx"], media_types: [], available: false },
        { format: "text", extensions: ["txt"], media_types: ["text/plain"], available: true },
      ],
      max_upload_bytes: 1_000_000,
      refused_extensions: ["doc", "ppt", "xls"],
      default_format: "text",
    });
    vi.mocked(uploadKnowledgeFile).mockResolvedValue({
      upload_id: "up-1",
      sha256: "",
      size: 8,
      filename: "spec.pdf",
      format: "pdf",
      expires_at: "",
    });
    vi.mocked(ingestKnowledge).mockResolvedValue({ ingestion_id: "job-1", state: "pending", source_uri: "spec.pdf" });
    // The document a replace opens is at revision 3, as its list row shows; every other
    // address is free.
    vi.mocked(liveRevision).mockImplementation(async (_id, uri) => (uri === "kb://spec" ? LISTED : null));
  });
  afterEach(() => {
    cleanup();
    vi.resetAllMocks();
    ingestClock.sleep = realSleep;
    useStore.setState({ whoami: null, identity: null });
    // The next case reads the collections afresh.
    invalidateSharedCollections();
  });

  it("badges the file, uploads its bytes, ingests and follows the job until it publishes", async () => {
    vi.mocked(knowledgeIngestStatus)
      .mockResolvedValueOnce(status("processing", { stage: "parse" }))
      .mockResolvedValueOnce(status("ready"));
    const { dialog, onAdded } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf", "application/pdf");
    expect(await within(dialog).findByText("pdf")).toBeInTheDocument();
    // The browser reads nothing: no extracted text is offered for review.
    expect(within(dialog).queryByLabelText(/^Content/)).toBeNull();
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    await waitFor(() => expect(onAdded).toHaveBeenCalled());
    const [id, sent] = vi.mocked(uploadKnowledgeFile).mock.calls[0];
    expect([id, sent.name]).toEqual([identity, "spec.pdf"]);
    expect(vi.mocked(ingestKnowledge).mock.calls[0][1]).toMatchObject({
      upload_id: "up-1",
      source_uri: "spec.pdf",
      title: "spec",
      allow_partial: false,
      expected_revision: 0,
    });
    expect(addKnowledge).not.toHaveBeenCalled();
  });

  it("closes on pasted text that committed with only lists and search behind", async () => {
    vi.mocked(addKnowledge).mockRejectedValue(
      new ApiError({ status: 503, code: "PUBLICATION_PENDING", detail: { retryable: false } }),
    );
    const { onAdded, onOpenChange } = mount();
    const user = userEvent.setup();
    await user.click(screen.getByRole("tab", { name: "Paste text" }));
    await user.type(screen.getByLabelText("Content"), "Refunds go to the lead.");
    await user.type(screen.getByLabelText(/^Source URI/), "docs/refunds.md");
    await user.click(screen.getByRole("button", { name: "Add" }));
    await waitFor(() => expect(onOpenChange).toHaveBeenCalledWith(false));
    expect(onAdded).toHaveBeenCalledTimes(1);
    expect(addKnowledge).toHaveBeenCalledTimes(1);
    // One line, the committed write's, and no success toast beside it.
    expect(toastCommitted).toHaveBeenCalledTimes(1);
    expect(toast).not.toHaveBeenCalled();
  });

  it("words a write a legal hold refused, or whose holds could not be read, and keeps the form", async () => {
    vi.mocked(addKnowledge)
      .mockRejectedValueOnce(
        new ApiError({
          status: 423,
          code: "LEGAL_HOLD",
          message: "A namespace admin has preserved this document, so its source:* tags can't be changed now.",
          detail: { held: ["kb://runbook"], held_count: 1 },
        }),
      )
      .mockRejectedValueOnce(new ApiError({ status: 503, code: "HOLDS_UNREADABLE", message: "x" }));
    const { dialog } = mount();
    const user = await paste(dialog);
    await user.click(within(dialog).getByRole("button", { name: "Add" }));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      /^A namespace admin has preserved this document, so its source:\* tags can't be changed now\.$/,
    );
    await user.click(within(dialog).getByRole("button", { name: "Add" }));
    await waitFor(() =>
      expect(within(dialog).getByRole("alert")).toHaveTextContent(
        "Loom couldn't check legal holds, so nothing was saved. Try again in a minute.",
      ),
    );
    expect(within(dialog).getByLabelText("Content")).toHaveValue("Step 1: page the owner.");
  });

  it("a Replace a legal hold refused offers an admin the hold, and keeps the form until it is opened", async () => {
    const message = "'Spec' is on legal hold H-7 (Matter 2026-14), so its source tags can't be removed.";
    vi.mocked(ingestKnowledge).mockRejectedValueOnce(
      new ApiError({
        status: 423,
        code: "LEGAL_HOLD",
        message,
        detail: { hold_ids: ["H-7"], held: ["kb://spec"], held_count: 1, namespace: "n" },
      }),
    );
    const navigate = vi.spyOn(useStore.getState(), "navigate").mockImplementation(() => undefined);
    const { dialog, onOpenChange } = mount(vi.fn(), vi.fn(), { sourceUri: "kb://spec", title: "Spec" });
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec-v2.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Save changes" }));
    expect(await within(dialog).findByText(message)).toBeInTheDocument();
    expect(within(dialog).getByText("spec-v2.pdf")).toBeInTheDocument();
    expect(onOpenChange).not.toHaveBeenCalledWith(false);
    await user.click(within(dialog).getByRole("button", { name: "Open the hold" }));
    expect(onOpenChange).toHaveBeenCalledWith(false);
    expect(navigate).toHaveBeenCalledWith("admin:legal_holds", holdLink({ hold_id: "H-7", namespace: "n" }));
    navigate.mockRestore();
  });

  it("refuses a format no extractor reads before anything is sent", async () => {
    const { dialog } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    await pick("deck.pptx");
    expect(await within(dialog).findByRole("alert")).toHaveTextContent("This deployment cannot read pptx files");
    expect(within(dialog).getByText("pptx: not read here")).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Upload" })).toBeDisabled();
    expect(uploadKnowledgeFile).not.toHaveBeenCalled();
  });

  it("says why a job failed and keeps the dialog open", async () => {
    vi.mocked(knowledgeIngestStatus).mockResolvedValue(
      status("failed", { error_code: "format_mismatch", error_message: "the content is not a PDF" }),
    );
    const { dialog, onAdded } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "spec.pdf: Failed (format_mismatch): the content is not a PDF",
    );
    expect(within(dialog).queryByRole("status")).toBeNull(); // said once, in the alert
    expect(onAdded).not.toHaveBeenCalled();
  });

  it("a refused document keeps the form and shows the suite and the hash", async () => {
    const sha = "51".repeat(32);
    const message = `'docs/refunds.md' is held by required regression suite 'finance' (revision 3, failed).`;
    const held = {
      source_uri: "docs/refunds.md",
      suite: "finance",
      revision: 3,
      state: "failed",
      passed: 4,
      failed: 2,
      unavailable: 0,
      content_sha256: sha,
    };
    const refusal = new ApiError({
      status: 409,
      code: "CHECKS_REQUIRED",
      message,
      detail: { held: [held], held_total: 1 },
    });
    vi.mocked(addKnowledge).mockRejectedValueOnce(refusal);
    const { dialog, onAdded, onOpenChange } = mount();
    const user = userEvent.setup();
    await user.click(screen.getByRole("tab", { name: "Paste text" }));
    await user.type(screen.getByLabelText("Content"), "Refunds go to the lead.");
    await user.type(screen.getByLabelText(/^Source URI/), "docs/refunds.md");
    await user.type(screen.getByLabelText(/^Title/), "Refunds");
    await user.click(screen.getByRole("button", { name: "Add" }));
    const notice = await within(dialog).findByRole("alert");
    expect(notice).toHaveTextContent("Held by a required regression suite");
    expect(notice).toHaveTextContent("docs/refunds.md");
    expect(notice).toHaveTextContent("Suite finance, revision 3");
    expect(notice).toHaveTextContent("2 failed");
    expect(notice).toHaveTextContent(`Content hash${sha}`);
    expect(within(notice).getByRole("button", { name: "Copy hash" })).toBeInTheDocument();
    // A reader who does not administer the place reads who records results, and gets no link.
    expect(notice).toHaveTextContent(
      "An administrator of the namespace records passing results for this hash. Then add again.",
    );
    expect(within(notice).queryByRole("link")).toBeNull();
    // The notice is the only word on it: no toast, no error line, and the form as typed.
    expect(within(dialog).getAllByRole("alert")).toHaveLength(1);
    expect(toast).not.toHaveBeenCalled();
    expect(toastError).not.toHaveBeenCalled();
    expect(onOpenChange).not.toHaveBeenCalled();
    expect(onAdded).not.toHaveBeenCalled();
    expect(screen.getByLabelText("Content")).toHaveValue("Refunds go to the lead.");
    expect(screen.getByLabelText(/^Source URI/)).toHaveValue("docs/refunds.md");
    expect(screen.getByLabelText(/^Title/)).toHaveValue("Refunds");
    expect(await axeViolations(dialog)).toEqual([]);
    // Typing leaves the notice; an administrator of the place is offered the suite's page.
    await user.type(screen.getByLabelText(/^Title/), " policy");
    expect(within(dialog).getByRole("alert")).toHaveTextContent(sha);
    act(() => useStore.setState({ whoami: { authenticated: true, subject: "ann", org: "o", roles: ["admin"] } }));
    expect(within(dialog).getByRole("alert")).toHaveTextContent(
      "Record passing results for this hash from a runner, under the document's address, then add again.",
    );
    expect(within(dialog).getByRole("link", { name: "Open suite finance" })).toBeInTheDocument();
    // The administrator also opens the held text's cases; nothing is read before that, and
    // a namespace asks for no collection.
    expect(within(dialog).getByRole("button", { name: "Show the cases of finance" })).toHaveAttribute(
      "aria-expanded",
      "false",
    );
    expect(readSuiteResults).not.toHaveBeenCalled();
    expect(listCollections).not.toHaveBeenCalled();
    // A later Add that fails for another reason clears the notice and shows that error.
    vi.mocked(addKnowledge).mockRejectedValueOnce(
      new ApiError({ status: 422, code: "INVALID_REQUEST", message: "the title is too long" }),
    );
    await user.click(screen.getByRole("button", { name: "Add" }));
    await waitFor(() => expect(within(dialog).getByRole("alert")).toHaveTextContent("the title is too long"));
    expect(dialog).not.toHaveTextContent("Held by a required regression suite");
    expect(onOpenChange).not.toHaveBeenCalled();
    // Held again, then stored once results exist: the dialog closes as after any Add.
    vi.mocked(addKnowledge)
      .mockRejectedValueOnce(refusal)
      .mockResolvedValueOnce({} as never);
    await user.click(screen.getByRole("button", { name: "Add" }));
    await waitFor(() => expect(within(dialog).getByRole("alert")).toHaveTextContent(sha));
    await user.click(screen.getByRole("button", { name: "Add" }));
    await waitFor(() => expect(onOpenChange).toHaveBeenCalledWith(false));
    expect(onAdded).toHaveBeenCalledTimes(1);
    expect(vi.mocked(addKnowledge).mock.calls.at(-1)?.[1]).toMatchObject({
      source_uri: "docs/refunds.md",
      title: "Refunds policy",
      content: "Refunds go to the lead.",
    });
  });

  describe("a suite's hold on a document of a shared collection", () => {
    const sha = "51".repeat(32);
    const refusal = new ApiError({
      status: 409,
      code: "CHECKS_REQUIRED",
      message: "'docs/refunds.md' is held by required regression suite 'finance' (revision 3, failed).",
      detail: {
        held: [
          {
            source_uri: "docs/refunds.md",
            suite: "finance",
            revision: 3,
            state: "failed",
            passed: 4,
            failed: 2,
            unavailable: 0,
            content_sha256: sha,
          },
        ],
        held_total: 1,
      },
    });
    const handbook = (role: CollectionEntry["role"]): CollectionEntry => ({
      namespace: "col-handbook",
      parent: "",
      personal: false,
      role,
      title: "Handbook",
    });
    const OTHERS = "An administrator of the namespace records passing results for this hash. Then add again.";

    // A first page of `collection.list` that ends before the handbook: more pages follow.
    const FIRST_PAGE = {
      collections: [{ ...handbook("admin"), namespace: "col-archive", title: "Archive" }],
      next_cursor: "col-archive",
    };

    /** The dialog on the collection, on a page that shows the namespace `team`, after a
     *  suite refused its pasted text. `placeRole` is the row its opener holds, if any. */
    async function refusedInCollection(placeRole?: Pick<CollectionEntry, "namespace" | "role">) {
      vi.mocked(addKnowledge).mockRejectedValueOnce(refusal);
      useStore.setState({ identity: { org: "o", namespace: "team", agent: "loom-ui" } });
      render(
        <AddDocumentDialog
          open
          onOpenChange={vi.fn()}
          identity={{ org: "o", namespace: "col-handbook" }}
          placeRole={placeRole}
          onAdded={vi.fn()}
        />,
      );
      const dialog = screen.getByRole("dialog");
      const user = userEvent.setup();
      await user.click(screen.getByRole("tab", { name: "Paste text" }));
      await user.type(screen.getByLabelText("Content"), "Refunds go to the lead.");
      await user.type(screen.getByLabelText(/^Source URI/), "docs/refunds.md");
      await user.click(screen.getByRole("button", { name: "Add" }));
      const notice = await within(dialog).findByRole("alert");
      expect(notice).toHaveTextContent(`Content hash${sha}`);
      return { dialog, notice };
    }

    // Fails if a document held in a collection offers no way to its suite because the page
    // shows another place, or the link opens the picked namespace's suites.
    it("a document held in a collection the page does not show offers its suites", async () => {
      // No claim and no row of the role read: the collection's own row is what says admin.
      useStore.setState({ whoami: { authenticated: true, subject: "ann", org: "o", roles: ["USER"] } });
      vi.mocked(listCollections).mockResolvedValue({ collections: [handbook("admin")], next_cursor: null });
      const { dialog, notice } = await refusedInCollection();
      const link = await within(notice).findByRole("link", { name: "Open suite finance" });
      const href = new URL(link.getAttribute("href") ?? "", window.location.origin);
      expect(href.pathname).toBe("/admin/suites");
      expect(href.searchParams.get("suites_of")).toBe("col-handbook");
      expect(href.searchParams.get("suite")).toBe("finance");
      expect(notice).toHaveTextContent(
        "Record passing results for this hash from a runner, under the document's address, then add again.",
      );
      expect(within(dialog).getByRole("button", { name: "Show the cases of finance" })).toBeInTheDocument();
      expect(vi.mocked(listCollections).mock.calls.map(([org]) => org)).toEqual(["o"]);
      expect(await axeViolations(dialog)).toEqual([]);
    });

    // Fails if an admin claim, which administers no collection on the server, is told the
    // next act is theirs and offered cases the server refuses, or if a role that is not
    // read yet is taken for an administrator's.
    it("on a collection the collection's own role decides", async () => {
      useStore.setState({ whoami: { authenticated: true, subject: "ann", org: "o", roles: ["admin"] } });
      let listed: (page: { collections: CollectionEntry[]; next_cursor: null }) => void = () => {};
      vi.mocked(listCollections).mockReturnValue(new Promise((resolve) => (listed = resolve)));
      const { dialog, notice } = await refusedInCollection();
      const offered = () => [
        within(dialog).queryByRole("link", { name: "Open suite finance" }),
        within(dialog).queryByRole("button", { name: /^Show the cases/ }),
      ];
      // Before the list answers.
      expect(notice).toHaveTextContent(OTHERS);
      expect(offered()).toEqual([null, null]);
      // The list answers: the reader writes to the collection and does not administer it.
      await act(async () => listed({ collections: [handbook("writer")], next_cursor: null }));
      expect(within(dialog).getByRole("alert")).toHaveTextContent(OTHERS);
      expect(offered()).toEqual([null, null]);
      expect(readSuiteResults).not.toHaveBeenCalled();
    });

    // Fails if an administrator of a collection the first page of `collection.list` ends
    // before reads the sentence for other roles, though the opener holds the collection's row.
    it("a collection past the first page listed takes the role its opener hands", async () => {
      useStore.setState({ whoami: { authenticated: true, subject: "ann", org: "o", roles: ["USER"] } });
      vi.mocked(listCollections).mockResolvedValue(FIRST_PAGE);
      const { dialog, notice } = await refusedInCollection(handbook("admin"));
      const link = within(notice).getByRole("link", { name: "Open suite finance" });
      const href = new URL(link.getAttribute("href") ?? "", window.location.origin);
      expect(href.searchParams.get("suites_of")).toBe("col-handbook");
      expect(within(dialog).getByRole("button", { name: "Show the cases of finance" })).toHaveAttribute(
        "aria-expanded",
        "false",
      );
      // The handed row answers: the dialog asks for no list, and reads no case before a press.
      expect(listCollections).not.toHaveBeenCalled();
      expect(readSuiteResults).not.toHaveBeenCalled();
    });

    // Fails if a handed row is taken for an administrator's whatever role it names.
    it("a handed role below administrator is offered nothing", async () => {
      useStore.setState({ whoami: { authenticated: true, subject: "ann", org: "o", roles: ["admin"] } });
      vi.mocked(listCollections).mockResolvedValue(FIRST_PAGE);
      const { dialog, notice } = await refusedInCollection(handbook("writer"));
      expect(notice).toHaveTextContent(OTHERS);
      expect(within(dialog).queryByRole("link", { name: "Open suite finance" })).toBeNull();
      expect(within(dialog).queryByRole("button", { name: /^Show the cases/ })).toBeNull();
    });

    // Fails if the role of another collection than the one the document goes to is used
    // here, or if such a row keeps the shared list from being read.
    it("a role handed for another collection is not this one's", async () => {
      useStore.setState({ whoami: { authenticated: true, subject: "ann", org: "o", roles: ["USER"] } });
      let listed: (page: { collections: CollectionEntry[]; next_cursor: null }) => void = () => {};
      vi.mocked(listCollections).mockReturnValue(new Promise((resolve) => (listed = resolve)));
      const { dialog, notice } = await refusedInCollection({ namespace: "col-archive", role: "admin" });
      expect(notice).toHaveTextContent(OTHERS);
      expect(within(dialog).queryByRole("link", { name: "Open suite finance" })).toBeNull();
      expect(within(dialog).queryByRole("button", { name: /^Show the cases/ })).toBeNull();
      // The shared list's own row of the collection decides, as with no row handed.
      await act(async () => listed({ collections: [handbook("admin")], next_cursor: null }));
      expect(await within(dialog).findByRole("link", { name: "Open suite finance" })).toBeInTheDocument();
      expect(within(dialog).getByRole("button", { name: "Show the cases of finance" })).toBeInTheDocument();
    });
  });

  describe("a suite's hold and the error line", () => {
    const refusal = new ApiError({
      status: 409,
      code: "CHECKS_REQUIRED",
      message: "'a.md' is held by required regression suite 'finance' (revision 3, failed).",
      detail: {
        held: [{ source_uri: "a.md", suite: "finance", revision: 3, state: "failed", content_sha256: "51".repeat(32) }],
        held_total: 1,
      },
    });

    // The Paste tab after a suite refused its text: the notice is the one alert.
    async function refusedPaste() {
      vi.mocked(addKnowledge).mockRejectedValueOnce(refusal);
      const { dialog } = mount();
      const user = userEvent.setup();
      await user.click(screen.getByRole("tab", { name: "Paste text" }));
      await user.type(screen.getByLabelText("Content"), "Text");
      await user.type(screen.getByLabelText(/^Source URI/), "a.md");
      await user.click(screen.getByRole("button", { name: "Add" }));
      expect(await within(dialog).findByRole("alert")).toHaveTextContent(`Content hash${"51".repeat(32)}`);
      return { dialog, user };
    }

    it("a link refused before sending takes the hold's place, and the next Add starts with neither", async () => {
      const { dialog, user } = await refusedPaste();
      const link = within(dialog).getByLabelText(/^Source link/);
      await user.type(link, "http://a.io");
      await user.click(screen.getByRole("button", { name: "Add" }));
      expect(within(dialog).getByRole("alert")).toHaveTextContent(/^Source link: an https link/);
      expect(addKnowledge).toHaveBeenCalledTimes(1);
      // While the next Add is on its way neither is drawn, so a second refusal is a new alert.
      let answer: (e: unknown) => void = () => {};
      vi.mocked(addKnowledge).mockImplementationOnce(
        () =>
          new Promise((_, reject) => {
            answer = reject;
          }),
      );
      await user.clear(link);
      await user.click(screen.getByRole("button", { name: "Add" }));
      await waitFor(() => expect(addKnowledge).toHaveBeenCalledTimes(2));
      expect(within(dialog).queryByRole("alert")).toBeNull();
      await act(async () => answer(refusal));
      expect(await within(dialog).findByRole("alert")).toHaveTextContent(`Content hash${"51".repeat(32)}`);
    });

    it("an error the other tab left is drawn without the hold", async () => {
      const { dialog, user } = await refusedPaste();
      await user.click(screen.getByRole("tab", { name: "Upload a file" }));
      fireEvent.drop(within(dialog).getByTestId("add-doc-drop"), {
        dataTransfer: {
          types: ["Files"],
          items: [{ kind: "file", webkitGetAsEntry: () => ({ isDirectory: true }), getAsFile: () => null }],
          files: [],
        },
      });
      expect(await within(dialog).findByRole("alert")).toHaveTextContent("Folders are not taken here");
      await user.click(screen.getByRole("tab", { name: "Paste text" }));
      expect(within(dialog).getByRole("alert")).toHaveTextContent("Folders are not taken here");
    });
  });

  it("a held file's job says a suite holds it", async () => {
    const sentence =
      "'spec.pdf' is held by required regression suite 'finance' (revision 3): an administrator of the namespace " +
      `records passing results for content hash ${"51".repeat(32)} with knowledge.suites.submit_results ` +
      "(source_uri), then send the same write again.";
    vi.mocked(knowledgeIngestStatus).mockResolvedValue(
      status("failed", { error_code: "checks_required", error_message: sentence }),
    );
    const { dialog, onAdded, onOpenChange } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    const line = await within(dialog).findByRole("alert");
    expect(line).toHaveTextContent(`spec.pdf: Held by a required regression suite: ${sentence}`);
    expect(line).not.toHaveTextContent("Failed");
    // The file stays chosen and the dialog open, as after any job that did not publish.
    expect(within(dialog).getByRole("button", { name: "Choose another file" })).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Upload" })).toBeEnabled();
    expect(onAdded).not.toHaveBeenCalled();
    expect(onOpenChange).not.toHaveBeenCalled();
  });

  it("says a partial publish is partial", async () => {
    vi.mocked(knowledgeIngestStatus).mockResolvedValue(status("partial", { coverage: { lost: ["formula_values"] } }));
    const { dialog, onAdded } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    await waitFor(() => expect(onAdded).toHaveBeenCalled());
    expect(vi.mocked(toast).mock.calls.at(-1)).toEqual([
      "Added spec.pdf: revision 1, partial: part of the file could not be read (lost: formula_values)",
      "info",
    ]);
  });

  it("can close while following: the job goes on, and no poll follows it", async () => {
    // Each pause waits until the test releases it.
    let release = () => {};
    ingestClock.sleep = () => new Promise<void>((r) => (release = r));
    vi.mocked(knowledgeIngestStatus).mockResolvedValue(status("processing", { stage: "embed" }));
    const { dialog, onAdded, onOpenChange } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    expect(await within(dialog).findByRole("status")).toHaveTextContent("Embedding…");
    // The footer's Close and the modal's own close both close it the same way.
    await user.click(within(dialog).getAllByRole("button", { name: "Close" })[0]);
    expect(onOpenChange).toHaveBeenCalledWith(false);
    expect(vi.mocked(toast).mock.calls.at(-1)?.[0]).toMatch(/spec\.pdf goes on extracting/);
    const polls = vi.mocked(knowledgeIngestStatus).mock.calls.length;
    release(); // the pause ends after the close: the loop sees the abort and polls no more
    await new Promise((r) => setTimeout(r, 20));
    expect(vi.mocked(knowledgeIngestStatus).mock.calls.length).toBe(polls);
    expect(onAdded).not.toHaveBeenCalled();
  });

  it("stops the job it follows with knowledge.ingest_cancel", async () => {
    ingestClock.sleep = () => new Promise<void>(() => {});
    vi.mocked(knowledgeIngestStatus).mockResolvedValue(status("processing", { stage: "embed" }));
    vi.mocked(cancelIngestion).mockResolvedValue({ found: true, state: "cancelled", cancelled: true });
    const { dialog, onOpenChange } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    await user.click(await within(dialog).findByRole("button", { name: "Stop ingestion" }));
    await waitFor(() => expect(cancelIngestion).toHaveBeenCalledWith(identity, "job-1"));
    expect(onOpenChange).toHaveBeenCalledWith(false);
    expect(vi.mocked(toast).mock.calls.at(-1)?.[0]).toBe("Stopped spec.pdf");
  });

  it("a Stop that finds the job already published adds it like any other", async () => {
    ingestClock.sleep = () => new Promise<void>(() => {});
    vi.mocked(knowledgeIngestStatus).mockResolvedValue(status("processing", { stage: "embed" }));
    vi.mocked(cancelIngestion).mockResolvedValue({ found: true, state: "ready", cancelled: false });
    const { dialog, onAdded } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    await user.click(await within(dialog).findByRole("button", { name: "Stop ingestion" }));
    await waitFor(() => expect(onAdded).toHaveBeenCalled());
    expect(vi.mocked(toast).mock.calls.at(-1)?.[0]).toBe("spec.pdf was already added");
  });

  it("a Stop that finds a transcript published and writing its turns adds it", async () => {
    ingestClock.sleep = () => new Promise<void>(() => {});
    vi.mocked(knowledgeIngestStatus).mockResolvedValue(status("processing", { stage: "publish" }));
    // The server answers pending without a cancel only for a published job waiting to write its turns.
    vi.mocked(cancelIngestion).mockResolvedValue({ found: true, state: "pending", cancelled: false });
    const { dialog, onAdded } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    await user.click(await within(dialog).findByRole("button", { name: "Stop ingestion" }));
    await waitFor(() => expect(onAdded).toHaveBeenCalled());
    expect(vi.mocked(toast).mock.calls.at(-1)?.[0]).toBe("spec.pdf was already added");
  });

  it("holds the dialog while a Stop runs", async () => {
    ingestClock.sleep = () => new Promise<void>(() => {});
    vi.mocked(knowledgeIngestStatus).mockResolvedValue(status("processing", { stage: "embed" }));
    vi.mocked(cancelIngestion).mockImplementation(() => new Promise(() => {}));
    const { dialog, onOpenChange } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    await user.click(await within(dialog).findByRole("button", { name: "Stop ingestion" }));
    await waitFor(() => expect(cancelIngestion).toHaveBeenCalled());
    // The footer's Close is off and every other close goes through the one guard, held until the Stop answers.
    for (const close of within(dialog).getAllByRole("button", { name: "Close" })) await user.click(close);
    await user.keyboard("{Escape}");
    fireEvent.pointerDown(document.body);
    expect(onOpenChange).not.toHaveBeenCalledWith(false);
  });

  it("a job that publishes while its Stop runs is added once, by the Stop's answer", async () => {
    let poll = 0;
    let answer: (r: { found: boolean; state: string; cancelled: boolean }) => void = () => {};
    let tick: () => void = () => {};
    ingestClock.sleep = () => new Promise<void>((r) => (tick = r));
    vi.mocked(knowledgeIngestStatus).mockImplementation(async () =>
      ++poll === 1 ? status("processing", { stage: "embed" }) : status("ready", { revision: 2 }),
    );
    vi.mocked(cancelIngestion).mockImplementation(() => new Promise((r) => (answer = r)));
    const { dialog, onAdded, onOpenChange } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    await user.click(await within(dialog).findByRole("button", { name: "Stop ingestion" }));
    // The Stop stopped the follow: its pause ends and it polls no more.
    await act(async () => tick());
    expect(knowledgeIngestStatus).toHaveBeenCalledTimes(1);
    expect(onAdded).not.toHaveBeenCalled();
    await act(async () => answer({ found: true, state: "ready", cancelled: false }));
    expect(onAdded).toHaveBeenCalledTimes(1);
    expect(vi.mocked(toast).mock.calls.at(-1)?.[0]).toBe("spec.pdf was already added");
    expect(onOpenChange.mock.calls.filter(([v]) => v === false)).toHaveLength(1);
  });

  it("a Stop that fails says the job may still run, adds nothing and closes", async () => {
    ingestClock.sleep = () => new Promise<void>(() => {});
    vi.mocked(knowledgeIngestStatus).mockResolvedValue(status("processing", { stage: "embed" }));
    vi.mocked(cancelIngestion).mockRejectedValue(new Error("down"));
    const { dialog, onAdded, onOpenChange } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    await user.click(await within(dialog).findByRole("button", { name: "Stop ingestion" }));
    await waitFor(() => expect(onOpenChange).toHaveBeenCalledWith(false));
    expect(vi.mocked(toastError).mock.calls.at(-1)).toEqual([
      "Stop failed (spec.pdf may still be extracting)",
      expect.objectContaining({ message: "down" }),
    ]);
    expect(onAdded).not.toHaveBeenCalled();
  });

  it("a Stop of a running job says it stops before it publishes", async () => {
    ingestClock.sleep = () => new Promise<void>(() => {});
    vi.mocked(knowledgeIngestStatus).mockResolvedValue(status("processing", { stage: "embed" }));
    vi.mocked(cancelIngestion).mockResolvedValue({ found: true, state: "processing", cancelled: true });
    const { dialog, onAdded } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    await user.click(await within(dialog).findByRole("button", { name: "Stop ingestion" }));
    await waitFor(() => expect(vi.mocked(toast).mock.calls.at(-1)?.[0]).toBe("Stopping spec.pdf before it publishes"));
    expect(onAdded).not.toHaveBeenCalled();
  });

  it("can cancel a pending upload, which queues nothing, and holds through the ingest call", async () => {
    let landed: (u: KnowledgeUpload) => void = () => {};
    vi.mocked(uploadKnowledgeFile).mockImplementation(() => new Promise((r) => (landed = r)));
    const { dialog, onOpenChange } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    expect(await within(dialog).findByText("Uploading…")).toBeInTheDocument();
    // The address and options are frozen with the file on its way.
    expect(within(dialog).getByLabelText(/^Source URI/)).toBeDisabled();
    expect(within(dialog).getByLabelText(/^Title/)).toBeDisabled();
    expect(within(dialog).getByRole("checkbox")).toBeDisabled();
    await user.click(within(dialog).getByRole("button", { name: "Cancel" }));
    expect(onOpenChange).toHaveBeenCalledWith(false);
    landed({ upload_id: "up-1", sha256: "", size: 8, filename: "spec.pdf", format: "pdf", expires_at: "" });
    await new Promise((r) => setTimeout(r, 20));
    expect(ingestKnowledge).not.toHaveBeenCalled();
  });

  it("holds the dialog while the ingest call may queue the job", async () => {
    vi.mocked(ingestKnowledge).mockImplementation(() => new Promise(() => {}));
    const { dialog, onOpenChange } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    expect(await within(dialog).findByText("Queuing…")).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled();
    await user.keyboard("{Escape}");
    expect(onOpenChange).not.toHaveBeenCalledWith(false);
  });

  it("says a queued job goes on when its polls keep failing, and sends nothing again", async () => {
    vi.mocked(knowledgeIngestStatus).mockRejectedValue(new TypeError("Failed to fetch"));
    const { dialog, onAdded, onOpenChange } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Upload" }));
    await waitFor(() => expect(onOpenChange).toHaveBeenCalledWith(false));
    expect(vi.mocked(toast).mock.calls.at(-1)).toEqual([
      "spec.pdf goes on extracting; it is in the Library once it publishes and the list is reloaded",
      "info",
    ]);
    expect(onAdded).not.toHaveBeenCalled(); // nothing has published yet
    expect(ingestKnowledge).toHaveBeenCalledTimes(1);
  });

  it("in replace mode publishes the file as the document's next revision, under its locked address", async () => {
    vi.mocked(knowledgeIngestStatus).mockResolvedValueOnce(status("ready", { revision: 4 }));
    const { dialog, onAdded } = mount(vi.fn(), vi.fn(), { sourceUri: "kb://spec", title: "Spec" });
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec-v2.pdf");
    expect(within(dialog).queryByLabelText(/^Source URI/)).toBeNull(); // locked
    await user.click(within(dialog).getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(onAdded).toHaveBeenCalled());
    expect(vi.mocked(ingestKnowledge).mock.calls[0][1]).toMatchObject({
      source_uri: "kb://spec",
      title: "Spec",
      expected_revision: 3,
    });
    expect(vi.mocked(toast).mock.calls.at(-1)).toEqual(["Replaced kb://spec: revision 4", "ok"]);
  });

  it("in replace mode says which open drafts the new revision outdates, and opens one's review", async () => {
    const onReviewDraft = vi.fn();
    const draft = (id: string, author: string) => ({
      draft_id: id,
      author: `process:${author}`,
      author_kind: "agent" as const,
      age_s: 60,
      clears_marks: [],
    });
    render(
      <AddDocumentDialog
        open
        onOpenChange={vi.fn()}
        identity={identity}
        onAdded={vi.fn()}
        replaceMode={{ sourceUri: "kb://spec", listedAt: LISTED_AT, openDrafts: [draft("d-1", "ci-bot")] }}
        onReviewDraft={onReviewDraft}
      />,
    );
    const dialog = screen.getByRole("dialog");
    expect(dialog).toHaveTextContent("Replacing the content outdates the open draft by ci-bot (agent)");
    await userEvent.click(within(dialog).getByRole("button", { name: "Review the draft" }));
    expect(onReviewDraft).toHaveBeenCalledWith("d-1");
    cleanup();
    mount(vi.fn(), vi.fn(), { sourceUri: "kb://spec" });
    expect(screen.getByRole("dialog")).not.toHaveTextContent("outdates");
  });

  it("in replace mode says the new revision shows when it stops following", async () => {
    vi.mocked(knowledgeIngestStatus).mockRejectedValue(new TypeError("Failed to fetch"));
    const { dialog, onOpenChange } = mount(vi.fn(), vi.fn(), { sourceUri: "kb://spec", title: "Spec" });
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec-v2.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(onOpenChange).toHaveBeenCalledWith(false));
    expect(vi.mocked(toast).mock.calls.at(-1)).toEqual([
      "kb://spec goes on extracting; its new revision shows once it publishes and the list is reloaded",
      "info",
    ]);
  });

  it("replacing a document keeps its link and its date", async () => {
    vi.mocked(addKnowledge).mockResolvedValue({
      doc_id: "d",
      chunks_created: 1,
      embedding_model: "m",
      embedding_dim: 1,
    });
    const source = { sourceLink: "https://wiki.example.com/spec", sourceModifiedAt: "2024-05-01T10:00:00+00:00" };
    const { dialog, onAdded } = mount(vi.fn(), vi.fn(), { sourceUri: "kb://spec", title: "Spec", ...source });
    // The link the document had fills the input, and the day of its date the date field.
    expect(within(dialog).getByLabelText(/^Source link/)).toHaveValue("https://wiki.example.com/spec");
    expect(within(dialog).getByLabelText("Document date")).toHaveValue(dayAt("2024-05-01T10:00:00+00:00"));
    const user = userEvent.setup();
    await user.click(within(dialog).getByRole("tab", { name: "Paste text" }));
    await user.type(within(dialog).getByLabelText("Content"), "The spec, second draft.");
    await user.click(within(dialog).getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(onAdded).toHaveBeenCalled());
    // An upsert that left either out would store the document without it. The date goes
    // back as read, with its time of day: the field was not touched.
    expect(vi.mocked(addKnowledge).mock.calls[0][1]).toEqual({
      source_uri: "kb://spec",
      title: "Spec",
      description: "",
      content: "The spec, second draft.",
      tags: [],
      source_link: "https://wiki.example.com/spec",
      source_modified_at: "2024-05-01T10:00:00+00:00",
      expected_revision: 3,
    });
  });

  it("replacing a document from a file sends its link and its date with the ingest", async () => {
    vi.mocked(knowledgeIngestStatus).mockResolvedValueOnce(status("ready", { revision: 4 }));
    const source = { sourceLink: "https://wiki.example.com/spec", sourceModifiedAt: "2024-05-01T10:00:00+00:00" };
    const { dialog, onAdded } = mount(vi.fn(), vi.fn(), { sourceUri: "kb://spec", title: "Spec", ...source });
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = await pick("spec-v2.pdf");
    // A cleared input sends no link, which stores the document without one; the date stays.
    await user.clear(within(dialog).getByLabelText(/^Source link/));
    await user.type(within(dialog).getByLabelText(/^Source link/), " https://wiki.example.com/spec-v2 ");
    await user.click(within(dialog).getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(onAdded).toHaveBeenCalled());
    expect(vi.mocked(ingestKnowledge).mock.calls[0][1]).toMatchObject({
      source_uri: "kb://spec",
      source_link: "https://wiki.example.com/spec-v2",
      source_modified_at: "2024-05-01T10:00:00+00:00",
    });
  });

  it("keeps an edited source link and title when the page behind the dialog renders again", async () => {
    // The page builds the document's values into a new object on every render.
    const spec = () => ({
      sourceUri: "kb://spec",
      listedAt: LISTED_AT,
      title: "Spec",
      sourceLink: "https://wiki.example.com/spec",
      sourceModifiedAt: "2024-05-01T10:00:00+00:00",
    });
    const props = { open: true, onOpenChange: vi.fn(), identity, onAdded: vi.fn() };
    const { rerender } = render(<AddDocumentDialog {...props} replaceMode={spec()} />);
    const dialog = screen.getByRole("dialog");
    const user = userEvent.setup();
    await user.clear(within(dialog).getByLabelText(/^Source link/));
    await user.clear(within(dialog).getByLabelText(/^Title/));
    await user.type(within(dialog).getByLabelText(/^Title/), "Spec, second edition");
    fireEvent.change(within(dialog).getByLabelText("Document date"), { target: { value: "2026-03-01" } });
    rerender(<AddDocumentDialog {...props} replaceMode={spec()} />);
    expect(within(dialog).getByLabelText(/^Source link/)).toHaveValue("");
    expect(within(dialog).getByLabelText(/^Title/)).toHaveValue("Spec, second edition");
    expect(within(dialog).getByLabelText("Document date")).toHaveValue("2026-03-01");
  });

  // Fails when a replace sends the date it read under a day the person changed, or keeps
  // a date the person cleared.
  it("a replace sends the day typed, and no date when the field is cleared", async () => {
    const source = { sourceUri: "kb://spec", title: "Spec", sourceModifiedAt: "2024-05-01T10:00:00+00:00" };
    for (const day of ["2026-03-01", ""]) {
      vi.mocked(addKnowledge).mockResolvedValue(STORED);
      const { dialog, onAdded } = mount(vi.fn(), vi.fn(), source);
      const user = userEvent.setup();
      await user.click(within(dialog).getByRole("tab", { name: "Paste text" }));
      await user.type(within(dialog).getByLabelText("Content"), "The spec, second draft.");
      fireEvent.change(within(dialog).getByLabelText("Document date"), { target: { value: day } });
      await user.click(within(dialog).getByRole("button", { name: "Save changes" }));
      await waitFor(() => expect(onAdded).toHaveBeenCalled());
      const sent = vi.mocked(addKnowledge).mock.calls[0][1];
      if (day) expect(sent.source_modified_at).toBe(dayBound(day));
      else expect("source_modified_at" in sent).toBe(false);
      cleanup();
      vi.mocked(addKnowledge).mockReset();
    }
  });

  it("replacing a document read without a link or a date sends neither", async () => {
    vi.mocked(knowledgeIngestStatus).mockResolvedValueOnce(status("ready", { revision: 4 }));
    const { dialog, onAdded } = mount(vi.fn(), vi.fn(), { sourceUri: "kb://spec", sourceLink: null });
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    expect(within(dialog).getByLabelText(/^Source link/)).toHaveValue("");
    const user = await pick("spec-v2.pdf");
    await user.click(within(dialog).getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(onAdded).toHaveBeenCalled());
    const sent = vi.mocked(ingestKnowledge).mock.calls[0][1];
    expect("source_link" in sent || "source_modified_at" in sent).toBe(false);
  });

  // A callout's Replace… of Loom's own text: the form opens on the text as read and the
  // write is made only over the revision it was read at; one that lost the race says so.
  it("replaces Loom's text over the revision read, and says so when another write came first", async () => {
    vi.mocked(addKnowledge).mockResolvedValue({
      doc_id: "",
      chunks_created: 0,
      embedding_model: "",
      embedding_dim: 0,
      outcome: "conflict",
      current: { revision: 4, content_sha256: "c", actor: "human:dana", written_at: new Date().toISOString() },
    });
    const { dialog, onAdded } = mount(vi.fn(), vi.fn(), {
      sourceUri: "kb://setup",
      live: LISTED,
      title: "Spec",
      text: "Run the installer.",
    });
    const content = within(dialog).getByRole("textbox", { name: /^Content/ });
    expect(content).toHaveValue("Run the installer.");
    const user = userEvent.setup();
    await user.type(content, " Then edit config.yaml.");
    await user.click(within(dialog).getByRole("button", { name: "Save changes" }));
    expect(vi.mocked(addKnowledge).mock.calls[0][1]).toMatchObject({
      source_uri: "kb://setup",
      content: "Run the installer. Then edit config.yaml.",
      expected_revision: LISTED.revision,
    });
    expect(await within(dialog).findByRole("alert")).toHaveTextContent("kb://setup changed since you opened it.");
    expect(onAdded).not.toHaveBeenCalled();
  });

  it("a link that is not https is refused before sending", async () => {
    vi.mocked(addKnowledge).mockResolvedValue({
      doc_id: "d",
      chunks_created: 1,
      embedding_model: "m",
      embedding_dim: 1,
    });
    const { dialog, onAdded } = mount();
    const user = userEvent.setup();
    await user.click(within(dialog).getByRole("tab", { name: "Paste text" }));
    await user.type(within(dialog).getByLabelText("Content"), "Step 1: page the owner.");
    await user.type(within(dialog).getByLabelText(/^Source URI/), "kb://runbook");
    const link = within(dialog).getByLabelText(/^Source link/);
    for (const refused of ["http://wiki.example.com/runbook", "javascript:alert(1)", "https://me@wiki.example.com/x"]) {
      await user.clear(link);
      await user.type(link, refused);
      await user.click(within(dialog).getByRole("button", { name: "Add" }));
      expect(within(dialog).getByRole("alert")).toHaveTextContent(/^Source link: an https link/);
    }
    expect(addKnowledge).not.toHaveBeenCalled();
    expect(uploadKnowledgeFile).not.toHaveBeenCalled();
    // The same form with an https link is sent, and the refusal is gone.
    await user.clear(link);
    await user.type(link, "https://wiki.example.com/runbook");
    await user.click(within(dialog).getByRole("button", { name: "Add" }));
    await waitFor(() => expect(onAdded).toHaveBeenCalled());
    expect(vi.mocked(addKnowledge).mock.calls[0][1]).toMatchObject({ source_link: "https://wiki.example.com/runbook" });
  });

  it("writes pasted text as text", async () => {
    vi.mocked(addKnowledge).mockResolvedValue({
      doc_id: "d",
      chunks_created: 1,
      embedding_model: "m",
      embedding_dim: 1,
    });
    const { dialog, onAdded } = mount();
    const user = userEvent.setup();
    await user.click(within(dialog).getByRole("tab", { name: "Paste text" }));
    await user.type(within(dialog).getByLabelText("Content"), "Step 1: page the owner.");
    await user.type(within(dialog).getByLabelText(/^Source URI/), "kb://runbook");
    await user.click(within(dialog).getByRole("button", { name: "Add" }));
    await waitFor(() => expect(onAdded).toHaveBeenCalled());
    expect(vi.mocked(addKnowledge).mock.calls[0][1]).toEqual({
      source_uri: "kb://runbook",
      title: "",
      description: "",
      content: "Step 1: page the owner.",
      tags: [],
      expected_revision: 0,
    });
    expect(uploadKnowledgeFile).not.toHaveBeenCalled();
    expect(toast).not.toHaveBeenCalledWith(expect.stringContaining("anchor warnings"), "info", expect.anything());
  });

  it("opens on Paste text and says why where this deployment reads no document files", async () => {
    vi.mocked(knowledgeFormats).mockResolvedValue({
      formats: [
        { format: "pdf", extensions: ["pdf"], media_types: ["application/pdf"], available: false },
        { format: "text", extensions: ["txt"], media_types: ["text/plain"], available: false },
        { format: "transcript", extensions: ["vtt"], media_types: ["text/vtt"], available: true },
      ],
      max_upload_bytes: 1_000_000,
      refused_extensions: [],
      default_format: "text",
    });
    const { dialog } = mount();
    await waitFor(() =>
      expect(within(dialog).getByRole("tab", { name: "Paste text" })).toHaveAttribute("aria-selected", "true"),
    );
    expect(within(dialog).getByText(/This deployment reads no document files yet/)).toBeInTheDocument();
  });

  it("stays on Upload a file where this deployment reads files", async () => {
    const { dialog } = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    await act(async () => {});
    expect(within(dialog).getByRole("tab", { name: "Upload a file" })).toHaveAttribute("aria-selected", "true");
  });

  it("adds pasted text left without an address at one made from its title", async () => {
    vi.mocked(addKnowledge).mockResolvedValue(STORED);
    const { dialog, onAdded } = mount();
    const user = userEvent.setup();
    await user.click(within(dialog).getByRole("tab", { name: "Paste text" }));
    await user.type(within(dialog).getByLabelText("Content"), "Step 1: page the owner.");
    const uri = within(dialog).getByLabelText(/^Source URI/);
    expect(uri).toHaveAccessibleDescription("Left empty, it is made from the title: give it a title or an address.");
    expect(within(dialog).getByRole("button", { name: "Add" })).toBeDisabled();
    await user.type(within(dialog).getByLabelText(/^Title/), "Team Handbook");
    expect(uri).toHaveAccessibleDescription("Left empty, it is added at team-handbook, made from the title.");
    await user.click(within(dialog).getByRole("button", { name: "Add" }));
    await waitFor(() => expect(onAdded).toHaveBeenCalled());
    expect(vi.mocked(addKnowledge).mock.calls[0][1]).toMatchObject({
      source_uri: "team-handbook",
      title: "Team Handbook",
      content: "Step 1: page the owner.",
    });
  });

  it("takes the title and tags of pasted Markdown's frontmatter, until the fields are typed in", async () => {
    vi.mocked(addKnowledge).mockResolvedValue(STORED);
    const { dialog, onAdded } = mount();
    const user = userEvent.setup();
    await user.click(within(dialog).getByRole("tab", { name: "Paste text" }));
    await user.click(within(dialog).getByLabelText("Content"));
    await user.paste(["---", 'title: "Team Handbook"', "tags: [onboarding, people]", "---", "# Welcome"].join("\n"));
    expect(within(dialog).getByLabelText(/^Title/)).toHaveValue("Team Handbook");
    expect(within(dialog).getByLabelText(/^Tags/)).toHaveValue("onboarding, people");
    await user.click(within(dialog).getByRole("button", { name: "Add" }));
    await waitFor(() => expect(onAdded).toHaveBeenCalled());
    expect(vi.mocked(addKnowledge).mock.calls[0][1]).toMatchObject({
      source_uri: "team-handbook",
      title: "Team Handbook",
      tags: ["onboarding", "people"],
    });
    cleanup();
    // A title typed first is kept; tags written as a list are read too.
    const again = mount();
    await user.click(within(again.dialog).getByRole("tab", { name: "Paste text" }));
    await user.type(within(again.dialog).getByLabelText(/^Title/), "Mine");
    await user.click(within(again.dialog).getByLabelText("Content"));
    await user.paste(["---", "title: Theirs", "tags:", "  - a", "  - b", "---", "text"].join("\n"));
    expect(within(again.dialog).getByLabelText(/^Title/)).toHaveValue("Mine");
    expect(within(again.dialog).getByLabelText(/^Tags/)).toHaveValue("a, b");
  });

  // Fails when the date is left out of either write, or is sent as another instant than
  // the one the Library's date filter sends for that day.
  it("a document date is sent as the start of that day, with pasted text and with a file", async () => {
    vi.mocked(addKnowledge).mockResolvedValue(STORED);
    const text = mount();
    const user = await paste(text.dialog);
    fireEvent.change(within(text.dialog).getByLabelText("Document date"), { target: { value: "2026-03-01" } });
    await user.click(within(text.dialog).getByRole("button", { name: "Add" }));
    await waitFor(() => expect(text.onAdded).toHaveBeenCalled());
    expect(vi.mocked(addKnowledge).mock.calls[0][1]).toEqual({
      source_uri: "kb://runbook",
      title: "",
      description: "",
      content: "Step 1: page the owner.",
      tags: [],
      source_modified_at: dayBound("2026-03-01"),
      expected_revision: 0,
    });
    cleanup();

    vi.mocked(knowledgeIngestStatus).mockResolvedValueOnce(status("ready"));
    const file = mount();
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const picker = await pick("spec.pdf");
    fireEvent.change(within(file.dialog).getByLabelText("Document date"), { target: { value: "2026-03-01" } });
    await picker.click(within(file.dialog).getByRole("button", { name: "Upload" }));
    await waitFor(() => expect(file.onAdded).toHaveBeenCalled());
    expect(vi.mocked(ingestKnowledge).mock.calls[0][1]).toMatchObject({
      source_uri: "spec.pdf",
      source_modified_at: dayBound("2026-03-01"),
    });
  });

  // Fails when a day outside the stored range is sent, where the server refuses it; when a
  // day the field cannot turn into a time is sent as no date, or a year below 100 as a day
  // of the 1900s; when the error is not tied to the field; or when a corrected day stays
  // refused.
  it("a date outside what the server stores is a field error and nothing is sent", async () => {
    vi.mocked(addKnowledge).mockResolvedValue(STORED);
    const { dialog, onAdded } = mount();
    const user = await paste(dialog);
    const date = within(dialog).getByLabelText("Document date");
    expect(date).toHaveAccessibleDescription("When the source last changed. Search and lists order and filter by it.");
    for (const day of ["1950-06-01", "2150-06-01", "10000-01-01", "0085-06-01"]) {
      fireEvent.change(date, { target: { value: day } });
      expect(date).toHaveValue(day);
      // A change of the field takes the last press's error away.
      expect(date).not.toHaveAttribute("aria-invalid");
      await user.click(within(dialog).getByRole("button", { name: "Add" }));
      expect(date).toHaveAttribute("aria-invalid", "true");
      expect(date).toHaveAccessibleDescription(expect.stringMatching(/ Enter a date from 1970 to 2099\.$/));
      expect(within(dialog).getByRole("alert")).toHaveTextContent("Enter a date from 1970 to 2099.");
    }
    expect(await axeViolations(dialog)).toEqual([]);
    expect(addKnowledge).not.toHaveBeenCalled();
    expect(uploadKnowledgeFile).not.toHaveBeenCalled();
    fireEvent.change(date, { target: { value: "2026-03-01" } });
    expect(within(dialog).queryByRole("alert")).toBeNull();
    await user.click(within(dialog).getByRole("button", { name: "Add" }));
    await waitFor(() => expect(onAdded).toHaveBeenCalled());
    expect(vi.mocked(addKnowledge).mock.calls[0][1]).toMatchObject({ source_modified_at: dayBound("2026-03-01") });
  });

  // Fails when the first check that refuses hides the other, so a person corrects one
  // field and is refused again for the next.
  it("a wrong link and a wrong date are both said on one press", async () => {
    const { dialog } = mount();
    const user = await paste(dialog);
    const link = within(dialog).getByLabelText(/^Source link/);
    await user.type(link, "http://wiki.example.com/runbook");
    fireEvent.change(within(dialog).getByLabelText("Document date"), { target: { value: "1950-06-01" } });
    await user.click(within(dialog).getByRole("button", { name: "Add" }));
    const said = () =>
      within(dialog)
        .getAllByRole("alert")
        .map((alert) => alert.textContent);
    expect(said()).toEqual(["Enter a date from 1970 to 2099.", expect.stringMatching(/^Source link: an https link/)]);
    // The link corrected, the press says the date alone.
    await user.clear(link);
    await user.type(link, "https://wiki.example.com/runbook");
    await user.click(within(dialog).getByRole("button", { name: "Add" }));
    expect(said()).toEqual(["Enter a date from 1970 to 2099."]);
    expect(addKnowledge).not.toHaveBeenCalled();
    expect(uploadKnowledgeFile).not.toHaveBeenCalled();
  });

  // Fails when a write that stored no date is said as a plain success, or when an answer
  // that ignored nothing, or another field, is said to have lost the date.
  it("says when a server a release behind did not store the date", async () => {
    const behind =
      "This server is a release behind and did not store the document date. Set it again after the upgrade.";
    const lasting = { durationMs: expect.any(Number) };
    const sendText = async (answer: typeof STORED & { ignored_args?: string[] }) => {
      vi.mocked(addKnowledge).mockResolvedValue(answer);
      const { dialog, onAdded } = mount();
      const user = await paste(dialog);
      fireEvent.change(within(dialog).getByLabelText("Document date"), { target: { value: "2026-03-01" } });
      await user.click(within(dialog).getByRole("button", { name: "Add" }));
      await waitFor(() => expect(onAdded).toHaveBeenCalled());
      cleanup();
    };
    await sendText({ ...STORED, ignored_args: ["source_modified_at"] });
    expect(vi.mocked(toast).mock.calls.at(-1)).toEqual([`Added kb://runbook. ${behind}`, "info", lasting]);
    await sendText({ ...STORED, ignored_args: ["note"] });
    expect(vi.mocked(toast).mock.calls.at(-1)).toEqual(["Added kb://runbook", "ok"]);
    await sendText(STORED);
    expect(vi.mocked(toast).mock.calls.at(-1)).toEqual(["Added kb://runbook", "ok"]);

    // The ingest call's answer, for a file that publishes and for one the page loses track of.
    const sendFile = async (done: (m: ReturnType<typeof mount>) => void) => {
      const mounted = mount();
      await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
      const user = await pick("spec.pdf");
      fireEvent.change(within(mounted.dialog).getByLabelText("Document date"), { target: { value: "2026-03-01" } });
      await user.click(within(mounted.dialog).getByRole("button", { name: "Upload" }));
      await waitFor(() => done(mounted));
      cleanup();
    };
    const job = { ingestion_id: "job-1", state: "pending", source_uri: "spec.pdf" };
    vi.mocked(ingestKnowledge).mockResolvedValue({ ...job, ignored_args: ["source_modified_at"] });
    vi.mocked(knowledgeIngestStatus).mockResolvedValueOnce(status("ready"));
    await sendFile((m) => expect(m.onAdded).toHaveBeenCalled());
    expect(vi.mocked(toast).mock.calls.at(-1)).toEqual([`Added spec.pdf: revision 1. ${behind}`, "info", lasting]);
    vi.mocked(knowledgeIngestStatus).mockReset().mockRejectedValue(new TypeError("Failed to fetch"));
    await sendFile((m) => expect(m.onOpenChange).toHaveBeenCalledWith(false));
    expect(vi.mocked(toast).mock.calls.at(-1)).toEqual([
      `spec.pdf goes on extracting; it is in the Library once it publishes and the list is reloaded. ${behind}`,
      "info",
      lasting,
    ]);
    // A job whose answer names nothing is said as before.
    vi.mocked(ingestKnowledge).mockResolvedValue(job);
    vi.mocked(knowledgeIngestStatus).mockReset().mockResolvedValueOnce(status("ready"));
    await sendFile((m) => expect(m.onAdded).toHaveBeenCalled());
    expect(vi.mocked(toast).mock.calls.at(-1)).toEqual(["Added spec.pdf: revision 1", "ok"]);
  });

  it("says the anchor and link warnings and the skipped properties a text write answered, as served", async () => {
    vi.mocked(addKnowledge).mockResolvedValue({
      doc_id: "d",
      chunks_created: 1,
      embedding_model: "m",
      embedding_dim: 1,
      anchor_warnings: [
        {
          code: "symbol_not_found",
          declared: "parse_config",
          text: "`parse_config` names no definition at 0123456789ab",
        },
        { code: "bad_syntax", declared: "src/**[" },
      ],
      link_warnings: [
        {
          code: "replaces_unknown",
          key: "replaces",
          declared: "adr/9.md",
          message: "Stored; replaces: adr/9.md is not linked: it names no document you can write.",
        },
        {
          code: "bad_syntax",
          key: "supersedes",
          declared: "a b",
          detail: "a space",
          message: "Stored; supersedes: a b is not a document address (a space).",
        },
      ],
      properties_skipped: ["reviewers: not a single value", "notes: value over 1024 characters"],
    });
    const { dialog, onAdded } = mount();
    const user = userEvent.setup();
    await user.click(within(dialog).getByRole("tab", { name: "Paste text" }));
    await user.type(within(dialog).getByLabelText("Content"), "See `parse_config`.");
    await user.type(within(dialog).getByLabelText(/^Source URI/), "kb://setup");
    await user.click(within(dialog).getByRole("button", { name: "Add" }));
    await waitFor(() => expect(onAdded).toHaveBeenCalled());
    expect(toast).toHaveBeenCalledWith("Added kb://setup", "ok");
    expect(toast).toHaveBeenCalledWith(
      "Stored with anchor warnings: `parse_config` names no definition at 0123456789ab; bad_syntax: src/**[.",
      "info",
      expect.objectContaining({ durationMs: expect.any(Number) }),
    );
    expect(toast).toHaveBeenCalledWith(
      "Stored; replaces: adr/9.md is not linked: it names no document you can write. Stored; supersedes: a b is not a document address (a space).",
      "info",
      expect.objectContaining({ durationMs: expect.any(Number) }),
    );
    expect(toast).toHaveBeenCalledWith(
      "Stored; not served as properties: reviewers: not a single value; notes: value over 1024 characters.",
      "info",
      expect.objectContaining({ durationMs: expect.any(Number) }),
    );
  });

  it("add and replace toast the decision warnings", async () => {
    const unknown =
      "Stored; decisions: decision:3f9a0c2e7b1d4a55 is not linked: not found in n, or not readable. Write code-shop/decision:3f9a0c2e7b1d4a55.";
    vi.mocked(addKnowledge).mockResolvedValue({
      ...STORED,
      decision_warnings: [{ key: "decision:3f9a0c2e7b1d4a55", code: "unknown", message: unknown }],
    });
    const added = mount();
    const user = await paste(added.dialog);
    await user.click(within(added.dialog).getByRole("button", { name: "Add" }));
    await waitFor(() => expect(added.onAdded).toHaveBeenCalled());
    expect(toast).toHaveBeenCalledWith(unknown, "info", expect.objectContaining({ durationMs: expect.any(Number) }));
    cleanup();
    const stays =
      "Stored; decisions: code-shop/decision:3f9a0c2e7b1d4a55 stays linked: the decisions: list in this document's frontmatter text still names it, and it was superseded on 2026-12-14 by code-shop/decision:77c2d1e09a4b6f18.";
    vi.mocked(addKnowledge).mockResolvedValue({
      ...STORED,
      decision_warnings: [{ key: "code-shop/decision:3f9a0c2e7b1d4a55", code: "still_names_changed", message: stays }],
    });
    const replaced = mount(vi.fn(), vi.fn(), { sourceUri: "kb://spec", live: LISTED, text: "Spec text." });
    await userEvent.click(within(replaced.dialog).getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(replaced.onAdded).toHaveBeenCalled());
    expect(vi.mocked(addKnowledge).mock.calls.at(-1)?.[1]).toMatchObject({ expected_revision: LISTED.revision });
    expect(toast).toHaveBeenCalledWith(stays, "info", expect.objectContaining({ durationMs: expect.any(Number) }));
  });

  describe("Upload a file with a Markdown file naming decisions", () => {
    const SPEC_TEXT = [
      "---",
      "decisions:",
      "  - decision:3f9a0c2e7b1d4a55",
      "  - code-shop/decision:77c2d1e09a4b6f18",
      "---",
      "# Upload spec",
      "Parts retry with backoff.",
    ].join("\n");
    const LINE =
      "This file's frontmatter names decisions. An upload stores frontmatter as text and links no decision; paste the file's text to link them.";
    const upload = async (...files: File[]) => {
      const user = userEvent.setup({ applyAccept: false });
      await user.upload(screen.getByLabelText("Choose a file to upload"), files);
      return user;
    };

    it("an uploaded Markdown spec naming decisions says an upload links none", async () => {
      vi.mocked(addKnowledge).mockResolvedValue(STORED);
      const { dialog, onAdded } = mount();
      const user = await upload(new File([SPEC_TEXT], "spec.md", { type: "text/markdown" }));
      expect(await within(dialog).findByText(LINE)).toBeInTheDocument();
      await user.click(within(dialog).getByRole("button", { name: "Paste its text instead" }));
      expect(within(dialog).getByRole("tab", { name: "Paste text" })).toHaveAttribute("aria-selected", "true");
      const content = within(dialog).getByRole("textbox", { name: /^Content/ });
      expect(content).toHaveValue(SPEC_TEXT);
      expect(content).toHaveFocus();
      expect(within(dialog).getByLabelText(/^Source URI/)).toHaveValue("spec.md");
      await user.click(within(dialog).getByRole("button", { name: "Add" }));
      await waitFor(() => expect(onAdded).toHaveBeenCalled());
      expect(vi.mocked(addKnowledge).mock.calls[0][1]).toMatchObject({ source_uri: "spec.md", content: SPEC_TEXT });
      expect(ingestKnowledge).not.toHaveBeenCalled();
      expect(uploadKnowledgeFile).not.toHaveBeenCalled();
    });

    it("Paste its text instead is off while the upload runs", async () => {
      vi.mocked(uploadKnowledgeFile).mockImplementation(() => new Promise(() => {}));
      const { dialog } = mount();
      await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
      const user = await upload(new File([SPEC_TEXT], "spec.md", { type: "text/markdown" }));
      expect(await within(dialog).findByText(LINE)).toBeInTheDocument();
      await user.click(within(dialog).getByRole("button", { name: "Upload" }));
      expect(await within(dialog).findByText("Uploading…")).toBeInTheDocument();
      expect(within(dialog).getByRole("button", { name: "Paste its text instead" })).toBeDisabled();
      expect(within(dialog).getByRole("tab", { name: "Upload a file" })).toHaveAttribute("aria-selected", "true");
    });

    it("a file picked while Paste its text instead reads stays picked", async () => {
      const { dialog } = mount();
      const spec = new File([SPEC_TEXT], "spec.md", { type: "text/markdown" });
      let release = () => {};
      spec.text = () => new Promise((resolve) => (release = () => resolve(SPEC_TEXT)));
      const user = await upload(spec);
      await user.click(await within(dialog).findByRole("button", { name: "Paste its text instead" }));
      await upload(new File(["%PDF-1.7"], "report.pdf", { type: "application/pdf" }));
      await act(async () => release());
      expect(within(dialog).getByRole("tab", { name: "Upload a file" })).toHaveAttribute("aria-selected", "true");
      expect(within(dialog).getByText("report.pdf")).toBeInTheDocument();
    });

    it("no line for a file that names no decision, a PDF or a batch", async () => {
      const slice = vi.spyOn(Blob.prototype, "slice");
      const { dialog } = mount();
      await upload(new File(["---\ntitle: Notes\n---\n# Notes"], "notes.md"));
      await waitFor(() => expect(slice).toHaveBeenCalledTimes(1));
      expect(within(dialog).queryByText(LINE)).toBeNull();
      cleanup();
      slice.mockClear();
      mount();
      await upload(new File(["%PDF-1.7"], "spec.pdf", { type: "application/pdf" }));
      expect(slice).not.toHaveBeenCalled();
      cleanup();
      mount();
      await upload(new File([SPEC_TEXT], "a.md"), new File([SPEC_TEXT], "b.md"));
      expect(slice).not.toHaveBeenCalled();
      expect(screen.queryByText(LINE)).toBeNull();
      slice.mockRestore();
    });
  });

  describe("guarded by the revision opened", () => {
    const written = { doc_id: "d", chunks_created: 1, embedding_model: "m", embedding_dim: 1 };
    const fiveMinutesAgo = () => new Date(Date.now() - 5 * 60_000).toISOString();
    const conflict = (revision: number, note = "") => ({
      ...written,
      outcome: "conflict" as const,
      revision,
      current: { revision, content_sha256: "c", actor: "human:dana", written_at: fiveMinutesAgo() },
      note,
    });

    async function paste(dialog: HTMLElement, text: string, uri?: string) {
      const user = userEvent.setup();
      await user.click(within(dialog).getByRole("tab", { name: "Paste text" }));
      await user.type(within(dialog).getByLabelText("Content"), text);
      if (uri) await user.type(within(dialog).getByLabelText(/^Source URI/), uri);
      return user;
    }

    it("an add at a taken address stores nothing, names the live document and adds at a free address", async () => {
      const note = "Not written: a document already exists at notes/runbook.md (revision 4).";
      vi.mocked(addKnowledge)
        .mockResolvedValueOnce(conflict(4, note))
        .mockResolvedValueOnce(conflict(2))
        .mockResolvedValue(written);
      const { dialog, onAdded } = mount();
      const user = await paste(dialog, "Step 1: page the owner.", "notes/runbook.md");
      await user.click(within(dialog).getByRole("button", { name: "Add" }));
      const alert = await within(dialog).findByRole("alert");
      expect(alert).toHaveTextContent("A document already exists at notes/runbook.md. Nothing was added.");
      expect(alert).toHaveTextContent("Live now: revision 4 by dana (person), 5m ago.");
      expect(alert).toHaveTextContent(note);
      expect(onAdded).not.toHaveBeenCalled();
      expect(await axeViolations(document.body)).toEqual([]);
      // Taken after it was offered: the next one is offered.
      await user.click(within(alert).getByRole("button", { name: "Add as notes/runbook-2.md" }));
      await user.click(await within(dialog).findByRole("button", { name: "Add as notes/runbook-3.md" }));
      await waitFor(() => expect(onAdded).toHaveBeenCalledTimes(1));
      const sent = vi.mocked(addKnowledge).mock.calls.map(([, body]) => [body.source_uri, body.expected_revision]);
      expect(sent).toEqual([
        ["notes/runbook.md", 0],
        ["notes/runbook-2.md", 0],
        ["notes/runbook-3.md", 0],
      ]);
      expect(vi.mocked(toast).mock.calls.at(-1)).toEqual(["Added notes/runbook-3.md", "ok"]);
    });

    it("an add offers the next address at which no document is live", async () => {
      vi.mocked(liveRevision).mockImplementation(async (_id, uri) => (uri === "notes/runbook-2.md" ? LISTED : null));
      vi.mocked(addKnowledge).mockResolvedValueOnce(conflict(4)).mockResolvedValue(written);
      const { dialog, onAdded } = mount();
      const user = await paste(dialog, "Step 1: page the owner.", "notes/runbook.md");
      await user.click(within(dialog).getByRole("button", { name: "Add" }));
      await user.click(await within(dialog).findByRole("button", { name: "Add as notes/runbook-3.md" }));
      await waitFor(() => expect(onAdded).toHaveBeenCalled());
      expect(vi.mocked(addKnowledge).mock.calls.map(([, body]) => body.source_uri)).toEqual([
        "notes/runbook.md",
        "notes/runbook-3.md",
      ]);
    });

    // Fails when a way past a taken address skips the date check the Add button runs: a day
    // the field cannot turn into a time is then stored as no date, and one outside the
    // stored range is sent for the server to refuse.
    it("a date made wrong after a conflict is a field error, and neither way past it sends", async () => {
      vi.mocked(addKnowledge).mockResolvedValueOnce(conflict(4)).mockResolvedValue(written);
      const { dialog, onAdded } = mount();
      const user = await paste(dialog, "Step 1: page the owner.", "notes/runbook.md");
      await user.click(within(dialog).getByRole("button", { name: "Add" }));
      const addAs = await within(dialog).findByRole("button", { name: "Add as notes/runbook-2.md" });
      const date = within(dialog).getByLabelText("Document date");
      const ways: [string, HTMLElement][] = [
        ["10000-01-01", addAs],
        ["1950-06-01", within(dialog).getByRole("button", { name: "Replace it" })],
      ];
      for (const [day, way] of ways) {
        fireEvent.change(date, { target: { value: day } });
        expect(date).not.toHaveAttribute("aria-invalid");
        await user.click(way);
        expect(date).toHaveAttribute("aria-invalid", "true");
        expect(date).toHaveAccessibleDescription(expect.stringMatching(/ Enter a date from 1970 to 2099\.$/));
      }
      expect(addKnowledge).toHaveBeenCalledTimes(1);
      expect(onAdded).not.toHaveBeenCalled();
      // A refused press sent nothing to the free address, so the field does not name it.
      expect(within(dialog).getByLabelText(/^Source URI/)).toHaveValue("notes/runbook.md");
      // The conflict is still said, and its way out sends the corrected day.
      fireEvent.change(date, { target: { value: "2026-03-01" } });
      await user.click(within(dialog).getByRole("button", { name: "Add as notes/runbook-2.md" }));
      await waitFor(() => expect(onAdded).toHaveBeenCalled());
      expect(vi.mocked(addKnowledge).mock.calls[1][1]).toMatchObject({
        source_uri: "notes/runbook-2.md",
        source_modified_at: dayBound("2026-03-01"),
        expected_revision: 0,
      });
    });

    it("an add whose read of a free address fails offers no address, and still says the conflict", async () => {
      vi.mocked(liveRevision).mockRejectedValue(new ApiError({ status: 500, message: "boom" }));
      vi.mocked(addKnowledge).mockResolvedValue(conflict(4));
      const { dialog } = mount();
      const user = await paste(dialog, "Step 1: page the owner.", "notes/runbook.md");
      await user.click(within(dialog).getByRole("button", { name: "Add" }));
      const alert = await within(dialog).findByRole("alert");
      expect(alert).toHaveTextContent("A document already exists at notes/runbook.md. Nothing was added.");
      expect(within(alert).getByRole("button", { name: "Replace it" })).toBeInTheDocument();
      expect(within(alert).queryByRole("button", { name: /^Add as / })).toBeNull();
    });

    it("an add's Replace it writes over the revision the conflict named", async () => {
      vi.mocked(addKnowledge).mockResolvedValueOnce(conflict(4)).mockResolvedValue(written);
      const { dialog, onAdded } = mount();
      const user = await paste(dialog, "Step 1: page the owner.", "kb://runbook");
      await user.click(within(dialog).getByRole("button", { name: "Add" }));
      await user.click(await within(dialog).findByRole("button", { name: "Replace it" }));
      await waitFor(() => expect(onAdded).toHaveBeenCalled());
      expect(vi.mocked(addKnowledge).mock.calls[1][1]).toMatchObject({
        source_uri: "kb://runbook",
        expected_revision: 4,
      });
      expect(vi.mocked(toast).mock.calls.at(-1)).toEqual(["Replaced kb://runbook", "ok"]);
    });

    it("a file for a taken address is not sent: the conflict is said first", async () => {
      const taken = { ...LISTED, revision: 5, ingested_at: fiveMinutesAgo() };
      vi.mocked(liveRevision).mockImplementation(async (_id, uri) => (uri === "spec.pdf" ? taken : null));
      vi.mocked(knowledgeIngestStatus).mockResolvedValue(status("ready", { revision: 6 }));
      const { dialog, onAdded } = mount();
      await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
      const user = await pick("spec.pdf");
      await user.click(within(dialog).getByRole("button", { name: "Upload" }));
      const alert = await within(dialog).findByRole("alert");
      expect(alert).toHaveTextContent("A document already exists at spec.pdf. Nothing was added.");
      expect(alert).toHaveTextContent("Live now: revision 5, 5m ago.");
      expect(within(alert).getByRole("button", { name: "Add as spec-2.pdf" })).toBeInTheDocument();
      expect(uploadKnowledgeFile).not.toHaveBeenCalled();
      await user.click(within(alert).getByRole("button", { name: "Replace it" }));
      await waitFor(() => expect(onAdded).toHaveBeenCalled());
      expect(vi.mocked(ingestKnowledge).mock.calls[0][1]).toMatchObject({
        source_uri: "spec.pdf",
        expected_revision: 5,
      });
    });

    it("a file's job that another write beat says what is live once it fails", async () => {
      const won = { ...LISTED, revision: 1, ingested_at: fiveMinutesAgo() };
      vi.mocked(liveRevision)
        .mockResolvedValueOnce(null)
        .mockImplementation(async (_id, uri) => (uri === "spec.pdf" ? won : null));
      vi.mocked(knowledgeIngestStatus).mockResolvedValue(
        status("failed", { error_code: "revision_conflict", error_message: "the source has revision 1, not 0" }),
      );
      const { dialog, onAdded } = mount();
      await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
      const user = await pick("spec.pdf");
      await user.click(within(dialog).getByRole("button", { name: "Upload" }));
      const alert = await within(dialog).findByRole("alert");
      expect(alert).toHaveTextContent("A document already exists at spec.pdf. Nothing was added.");
      expect(alert).toHaveTextContent("Live now: revision 1, 5m ago.");
      expect(alert).toHaveTextContent("the source has revision 1, not 0");
      expect(within(dialog).queryByRole("status")).toBeNull();
      expect(onAdded).not.toHaveBeenCalled();
    });

    it("a replace the document moved past stores nothing, keeps the text to copy and offers Reload", async () => {
      const note =
        "Not written: kb://spec is at revision 4 (by dana (person), 2026-12-12 10:04 UTC); you read 3. Read it again (knowledge.get) and redo your edit on it.";
      vi.mocked(addKnowledge).mockResolvedValue(conflict(4, note));
      const { dialog, onAdded, onReload } = mount(vi.fn(), vi.fn(), {
        sourceUri: "kb://spec",
        live: LISTED,
        title: "Spec",
      });
      const user = await paste(dialog, "The spec, third draft.");
      await user.click(within(dialog).getByRole("button", { name: "Save changes" }));
      const alert = await within(dialog).findByRole("alert");
      expect(alert).toHaveTextContent("kb://spec changed since you opened it. Nothing was replaced.");
      expect(alert).toHaveTextContent("Live now: revision 4 by dana (person), 5m ago.");
      expect(alert).toHaveTextContent(note);
      expect(within(alert).getByRole("button", { name: "Copy your text" })).toBeInTheDocument();
      expect(within(dialog).getByLabelText("Content")).toHaveValue("The spec, third draft.");
      // The revision the opener loaded, sent without a read of its own.
      expect(vi.mocked(addKnowledge).mock.calls[0][1]).toMatchObject({ expected_revision: 3 });
      expect(liveRevision).not.toHaveBeenCalled();
      expect(onAdded).not.toHaveBeenCalled();
      expect(await axeViolations(document.body)).toEqual([]);
      await user.click(within(alert).getByRole("button", { name: "Reload" }));
      expect(onReload).toHaveBeenCalledWith(true);
    });

    it("a replace whose revision read fails says why and sends nothing", async () => {
      vi.mocked(liveRevision).mockRejectedValue(new ApiError({ status: 500, message: "boom" }));
      const { dialog } = mount(vi.fn(), vi.fn(), { sourceUri: "kb://spec", title: "Spec" });
      expect(await within(dialog).findByRole("alert")).toHaveTextContent("boom");
      await paste(dialog, "The spec, third draft.");
      expect(within(dialog).getByRole("button", { name: "Save changes" })).toBeDisabled();
      expect(addKnowledge).not.toHaveBeenCalled();
    });

    it("a replace of a document no longer live says so and sends nothing", async () => {
      vi.mocked(liveRevision).mockResolvedValue(null);
      const { dialog, onReload } = mount(vi.fn(), vi.fn(), { sourceUri: "kb://spec", title: "Spec" });
      const alert = await within(dialog).findByRole("alert");
      expect(alert).toHaveTextContent("kb://spec is no longer in the Library.");
      // Found as the dialog opened: nothing was sent, so the notice does not say nothing was.
      expect(alert).not.toHaveTextContent("Nothing was replaced.");
      await paste(dialog, "The spec, third draft.");
      expect(within(dialog).getByRole("button", { name: "Save changes" })).toBeDisabled();
      await userEvent.click(within(alert).getByRole("button", { name: "Reload" }));
      expect(onReload).toHaveBeenCalledWith(false);
      expect(addKnowledge).not.toHaveBeenCalled();
    });

    it("a replace from a list row whose document's text was written since sends nothing", async () => {
      // Revision 4's text, newer than the row's title, tags and link the form holds.
      vi.mocked(liveRevision).mockResolvedValue({ ...LISTED, revision: 4, ingested_at: fiveMinutesAgo() });
      const { dialog, onReload } = mount(vi.fn(), vi.fn(), { sourceUri: "kb://spec", title: "Spec" });
      const alert = await within(dialog).findByRole("alert");
      expect(alert).toHaveTextContent("kb://spec changed since the list was read.");
      expect(alert).toHaveTextContent("Live now: revision 4, 5m ago.");
      expect(alert).not.toHaveTextContent("Nothing was replaced.");
      await paste(dialog, "The spec, third draft.");
      expect(within(dialog).getByRole("button", { name: "Save changes" })).toBeDisabled();
      expect(await axeViolations(document.body)).toEqual([]);
      await userEvent.click(within(alert).getByRole("button", { name: "Reload" }));
      expect(onReload).toHaveBeenCalledWith(true);
      expect(addKnowledge).not.toHaveBeenCalled();
    });

    it("a replace from a list row whose document's tags were edited since sends nothing", async () => {
      // An edit of details keeps the revision and the text's write time.
      vi.mocked(liveRevision).mockResolvedValue({ ...LISTED, tags: ["billing"] });
      const { dialog } = mount(vi.fn(), vi.fn(), { sourceUri: "kb://spec" });
      expect(await within(dialog).findByRole("alert")).toHaveTextContent("kb://spec changed since the list was read.");
      expect(within(dialog).getByRole("button", { name: "Save changes" })).toBeDisabled();
      expect(addKnowledge).not.toHaveBeenCalled();
    });

    it("a replace from a preview that loaded a revision newer than the list row sends nothing", async () => {
      const { dialog } = mount(vi.fn(), vi.fn(), {
        sourceUri: "kb://spec",
        live: { ...LISTED, revision: 4, ingested_at: fiveMinutesAgo() },
        title: "Spec",
      });
      expect(within(dialog).getByRole("alert")).toHaveTextContent("kb://spec changed since the list was read.");
      expect(within(dialog).getByRole("button", { name: "Save changes" })).toBeDisabled();
      expect(liveRevision).not.toHaveBeenCalled();
    });
  });

  describe("many files", () => {
    async function pickMany(names: string[]) {
      const user = userEvent.setup({ applyAccept: false });
      await user.upload(
        screen.getByLabelText("Choose a file to upload"),
        names.map((n) => new File(["%PDF-1.7"], n)),
      );
      return user;
    }

    it("sends each file as its own document, saying where each is, and skips what is already there", async () => {
      vi.mocked(listKnowledge).mockResolvedValue({ rows: [{ source_uri: "b.pdf" }], next_cursor: null } as never);
      vi.mocked(ingestKnowledge).mockImplementation(async (_id, o) => ({
        ingestion_id: o.source_uri,
        state: "pending",
        source_uri: o.source_uri,
      }));
      vi.mocked(knowledgeIngestStatus).mockResolvedValue(status("ready"));
      const { dialog, onAdded } = mount();
      await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
      const user = await pickMany(["a.pdf", "b.pdf", "photo.png"]);
      expect(within(dialog).getByRole("heading", { name: "Add documents to n" })).toBeInTheDocument();
      const files = within(dialog).getByRole("list", { name: "Files" });
      expect(within(files).getByText("Not a format this deployment reads")).toBeInTheDocument();
      expect(await within(files).findByText("Already in n: replaced")).toBeInTheDocument();
      await user.click(within(dialog).getByRole("radio", { name: "Skip them" }));
      await user.click(within(dialog).getByRole("button", { name: "Upload 1 file to n" }));
      await waitFor(() => expect(onAdded).toHaveBeenCalled());
      expect(within(files).getByText("Revision 1")).toBeInTheDocument();
      expect(within(files).getByText("Already here")).toBeInTheDocument();
      expect(vi.mocked(ingestKnowledge).mock.calls.map(([, o]) => [o.source_uri, o.expected_revision])).toEqual([
        ["a.pdf", 0],
      ]);
      expect(toast).toHaveBeenCalledWith("1 added, 2 skipped", "ok");
    });

    it("sends again only the files that failed", async () => {
      vi.mocked(listKnowledge).mockResolvedValue({ rows: [], next_cursor: null } as never);
      vi.mocked(ingestKnowledge).mockImplementation(async (_id, o) => ({
        ingestion_id: o.source_uri,
        state: "pending",
        source_uri: o.source_uri,
      }));
      vi.mocked(knowledgeIngestStatus)
        .mockImplementationOnce(async () => status("failed", { error_code: "no_text", error_message: "no text" }))
        .mockResolvedValue(status("ready"));
      const { dialog } = mount();
      await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
      const user = await pickMany(["a.pdf", "b.pdf"]);
      await user.click(await within(dialog).findByRole("button", { name: "Upload 2 files to n" }));
      const retry = await within(dialog).findByRole("button", { name: "Retry 1 failed" });
      await waitFor(() => expect(retry).toHaveFocus());
      // The modal's own close asks first while a file failed (a test has no confirm
      // viewport, so the browser's confirm is asked).
      const asked = vi.spyOn(window, "confirm").mockReturnValue(false);
      await user.keyboard("{Escape}");
      await waitFor(() =>
        expect(asked).toHaveBeenCalledWith(
          expect.stringMatching(/^Close with files not added\?\n\n1 file failed\. Close anyway\?/),
        ),
      );
      asked.mockRestore();
      await user.click(retry);
      await waitFor(() => expect(within(dialog).getAllByText("Revision 1")).toHaveLength(2));
      expect(ingestKnowledge).toHaveBeenCalledTimes(3);
    });

    it("takes dropped files, reading them while the drop lasts, and says a folder is not taken", async () => {
      const { dialog } = mount();
      await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
      vi.mocked(listKnowledge).mockResolvedValue({ rows: [], next_cursor: null } as never);
      let dropping = true;
      const item = (f: File | null) => ({
        kind: "file",
        webkitGetAsEntry: () => {
          if (!dropping) throw new Error("read after the drop");
          return { isDirectory: f === null };
        },
        getAsFile: () => {
          if (!dropping) throw new Error("read after the drop");
          return f;
        },
      });
      const zone = within(dialog).getByTestId("add-doc-drop");
      fireEvent.drop(zone, { dataTransfer: { types: ["Files"], items: [item(null)], files: [] } });
      dropping = false;
      // A dialog given no collection list (the header's New): folders are not taken here.
      expect(await within(dialog).findByRole("alert")).toHaveTextContent("Folders are not taken here");
      dropping = true;
      fireEvent.drop(zone, {
        dataTransfer: {
          types: ["Files"],
          items: [item(new File(["x"], "a.pdf")), item(new File(["y"], "b.pdf"))],
          files: [],
        },
      });
      dropping = false;
      // Once the check of what is already there answers, Upload is offered.
      await waitFor(
        () => expect(screen.getByRole("button", { name: "Upload 2 files to n" })).not.toHaveAttribute("aria-disabled"),
        { timeout: 5000 },
      );
    });
  });

  it("hands the focus to Upload when the list replaces the form", async () => {
    vi.mocked(listKnowledge).mockResolvedValue({ rows: [], next_cursor: null } as never);
    render(<AddDocumentDialog open onOpenChange={() => {}} onAdded={() => {}} identity={identity} place="Team" />);
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = userEvent.setup({ applyAccept: false });
    await user.upload(screen.getByLabelText("Choose a file to upload"), [
      new File(["a"], "a.pdf"),
      new File(["b"], "b.pdf"),
    ]);
    await waitFor(() => expect(document.activeElement).toBe(screen.getByRole("button", { name: /^Upload 2 files/ })));
  });

  it("keeps naming where a batch's files go when the page shows another place", async () => {
    vi.mocked(listKnowledge).mockResolvedValue({ rows: [], next_cursor: null } as never);
    const props = { open: true, onOpenChange: () => {}, onAdded: () => {} };
    const { rerender } = render(<AddDocumentDialog {...props} identity={identity} place="Team" />);
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = userEvent.setup({ applyAccept: false });
    await user.upload(screen.getByLabelText("Choose a file to upload"), [
      new File(["a"], "a.pdf"),
      new File(["b"], "b.pdf"),
    ]);
    expect(await screen.findByRole("heading", { name: "Add documents to Team" })).toBeInTheDocument();
    rerender(<AddDocumentDialog {...props} identity={{ org: "o", namespace: "other" }} place="Other" />);
    expect(screen.getByRole("heading", { name: "Add documents to Team" })).toBeInTheDocument();
  });

  it("keeps a file dropped beside the drop zone from opening in the tab, and leaves text drops alone", () => {
    // jsdom has no DataTransfer: the drag's types are all the guard reads.
    const drag = (types: string[], type = "drop") => {
      const e = new Event(type, { cancelable: true, bubbles: true });
      Object.defineProperty(e, "dataTransfer", { value: { types } });
      document.body.dispatchEvent(e);
      return e.defaultPrevented;
    };
    const { unmount } = render(
      <AddDocumentDialog open onOpenChange={() => {}} onAdded={() => {}} identity={identity} />,
    );
    // The dragover cancel is what stops the browser handling the drop itself.
    for (const type of ["dragover", "drop"]) {
      expect(drag(["Files"], type)).toBe(true);
      expect(drag(["text/plain"], type)).toBe(false);
    }
    unmount();
    expect(drag(["Files"], "dragover")).toBe(false);
    expect(drag(["Files"])).toBe(false);
  });

  it("says no drop beside the zone, and leaves a drag the zone took as it set it", () => {
    render(<AddDocumentDialog open onOpenChange={() => {}} onAdded={() => {}} identity={identity} />);
    const over = (taken: boolean) => {
      const e = new Event("dragover", { cancelable: true, bubbles: true });
      const dataTransfer = { types: ["Files"], dropEffect: "copy" };
      Object.defineProperty(e, "dataTransfer", { value: dataTransfer });
      // A zone cancels the drag over it before it bubbles to the window.
      const zone = document.createElement("div");
      if (taken) zone.addEventListener("dragover", (ev) => ev.preventDefault());
      document.body.append(zone);
      zone.dispatchEvent(e);
      zone.remove();
      return dataTransfer.dropEffect;
    };
    expect(over(false)).toBe("none");
    expect(over(true)).toBe("copy");
  });

  it("starts a batch with the tags and the partial choice the one-file form held", async () => {
    vi.mocked(listKnowledge).mockResolvedValue({ rows: [], next_cursor: null } as never);
    render(<AddDocumentDialog open onOpenChange={() => {}} onAdded={() => {}} identity={identity} />);
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const user = userEvent.setup({ applyAccept: false });
    await user.upload(screen.getByLabelText("Choose a file to upload"), new File(["a"], "a.pdf"));
    await user.type(screen.getByLabelText("Tags (comma-separated, optional)"), "q3, plans");
    await user.click(screen.getByLabelText(/Publish what could be read/));
    await user.upload(screen.getByLabelText("Choose a file to upload"), [
      new File(["a"], "a.pdf"),
      new File(["b"], "b.pdf"),
    ]);
    expect(await screen.findByLabelText("Tags for every file (comma-separated, optional)")).toHaveValue("q3, plans");
    expect(screen.getByLabelText(/Publish what could be read/)).toBeChecked();
  });

  it("takes a dropped folder into the collection shown, showing what it makes first", async () => {
    vi.mocked(listKnowledge).mockResolvedValue({ rows: [], next_cursor: null } as never);
    const team = { namespace: "col-team", parent: "", personal: false, role: "writer" as const, title: "Team" };
    render(
      <AddDocumentDialog
        open
        onOpenChange={() => {}}
        identity={{ org: "o", namespace: "col-team" }}
        place="Team"
        tree={{ rows: [team], shown: team }}
        onAdded={() => {}}
      />,
    );
    await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    const file = (name: string) => ({
      isFile: true,
      isDirectory: false,
      name,
      file: (ok: (f: File) => void) => ok(new File(["x"], name)),
    });
    const folder = {
      isFile: false,
      isDirectory: true,
      name: "Q3",
      createReader: () => {
        const left = [[file("a.pdf")], []];
        return { readEntries: (ok: (es: unknown[]) => void) => ok(left.shift() ?? []) };
      },
    };
    fireEvent.drop(screen.getByTestId("add-doc-drop"), {
      dataTransfer: { items: [{ kind: "file", webkitGetAsEntry: () => folder, getAsFile: () => null }], files: [] },
    });
    expect(await screen.findByText("Creates 1 collection in Team:")).toBeInTheDocument();
    expect(screen.getByText("Q3 · 1 file")).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Add documents to Team" })).toBeInTheDocument();
  });

  describe("a folder that cannot be taken", () => {
    const team = { namespace: "col-team", parent: "", personal: false, role: "writer" as const, title: "Team" };
    const file = (name: string) => ({
      isFile: true,
      isDirectory: false,
      name,
      file: (ok: (f: File) => void) => ok(new File(["x"], name)),
    });
    const dir = (name: string, children: unknown[]) => ({
      isFile: false,
      isDirectory: true,
      name,
      createReader: () => {
        const left = [children, []];
        return { readEntries: (ok: (es: unknown[]) => void) => ok(left.shift() ?? []) };
      },
    });
    const dropFolder = (folder: unknown) =>
      fireEvent.drop(screen.getByTestId("add-doc-drop"), {
        dataTransfer: { items: [{ kind: "file", webkitGetAsEntry: () => folder, getAsFile: () => null }], files: [] },
      });
    const mountTree = async () => {
      vi.mocked(listKnowledge).mockResolvedValue({ rows: [], next_cursor: null } as never);
      render(
        <AddDocumentDialog
          open
          onOpenChange={() => {}}
          identity={{ org: "o", namespace: "col-team" }}
          place="Team"
          tree={{ rows: [team], shown: team }}
          onAdded={() => {}}
        />,
      );
      await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
    };

    it("keeps the collections it was dropped with when the Library reloads its list during the read", async () => {
      vi.mocked(listKnowledge).mockResolvedValue({ rows: [], next_cursor: null } as never);
      const props = {
        open: true,
        onOpenChange: () => {},
        identity: { org: "o", namespace: "col-team" },
        place: "Team",
        onAdded: () => {},
      };
      const { rerender } = render(<AddDocumentDialog {...props} tree={{ rows: [team], shown: team }} />);
      await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
      let release: () => void = () => {};
      const later = new Promise<void>((r) => {
        release = r;
      });
      const slow = {
        isFile: false,
        isDirectory: true,
        name: "Q3",
        createReader: () => {
          const left = [[file("a.pdf")], []];
          return {
            readEntries: (ok: (es: unknown[]) => void) => void later.then(() => ok(left.shift() ?? [])),
          };
        },
      };
      dropFolder(slow);
      rerender(<AddDocumentDialog {...props} />); // the list reloads: no collections for now
      release();
      expect(await screen.findByText("Creates 1 collection in Team:")).toBeInTheDocument();
    });

    it("takes no add from the form while a dropped folder is read", async () => {
      vi.mocked(listKnowledge).mockResolvedValue({ rows: [], next_cursor: null } as never);
      render(
        <AddDocumentDialog
          open
          onOpenChange={() => {}}
          identity={{ org: "o", namespace: "col-team" }}
          place="Team"
          tree={{ rows: [team], shown: team }}
          onAdded={() => {}}
        />,
      );
      await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
      const user = userEvent.setup({ applyAccept: false });
      await user.upload(screen.getByLabelText("Choose a file to upload"), new File(["%PDF-1.7"], "one.pdf"));
      const add = await screen.findByRole("button", { name: "Upload" });
      await waitFor(() => expect(add).toBeEnabled());
      let release: () => void = () => {};
      const later = new Promise<void>((r) => {
        release = r;
      });
      dropFolder({
        isFile: false,
        isDirectory: true,
        name: "Q3",
        createReader: () => {
          const left = [[file("a.pdf")], []];
          return { readEntries: (ok: (es: unknown[]) => void) => void later.then(() => ok(left.shift() ?? [])) };
        },
      });
      expect(add).toBeDisabled();
      await user.click(screen.getByRole("tab", { name: "Paste text" }));
      expect(screen.getByRole("tab", { name: "Upload a file" })).toHaveAttribute("aria-selected", "true");
      release();
      expect(await screen.findByText("Creates 1 collection in Team:")).toBeInTheDocument();
    });

    it("stops reading a dropped folder when the dialog goes away", async () => {
      vi.mocked(listKnowledge).mockResolvedValue({ rows: [], next_cursor: null } as never);
      const { unmount } = render(
        <AddDocumentDialog
          open
          onOpenChange={() => {}}
          identity={{ org: "o", namespace: "col-team" }}
          place="Team"
          tree={{ rows: [team], shown: team }}
          onAdded={() => {}}
        />,
      );
      await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
      let release: () => void = () => {};
      const later = new Promise<void>((r) => {
        release = r;
      });
      const opened = vi.fn((ok: (f: File) => void) => ok(new File(["x"], "a.pdf")));
      dropFolder({
        isFile: false,
        isDirectory: true,
        name: "Q3",
        createReader: () => {
          const left = [[{ isFile: true, isDirectory: false, name: "a.pdf", file: opened }], []];
          return { readEntries: (ok: (es: unknown[]) => void) => void later.then(() => ok(left.shift() ?? [])) };
        },
      });
      unmount(); // the Library moved on while the folder was read
      release();
      await act(async () => {
        await later;
      });
      expect(opened).not.toHaveBeenCalled();
    });

    it("says why folders dropped beside files are not read while the Library still lists its collections", async () => {
      render(
        <AddDocumentDialog
          open
          onOpenChange={() => {}}
          identity={{ org: "o", namespace: "col-team" }}
          place="Team"
          foldersLater
          onAdded={() => {}}
        />,
      );
      await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
      const folder = { isFile: false, isDirectory: true, name: "Q3", createReader: () => ({ readEntries: () => {} }) };
      const loose = new File(["%PDF-1.7"], "one.pdf");
      fireEvent.drop(screen.getByTestId("add-doc-drop"), {
        dataTransfer: {
          items: [
            { kind: "file", webkitGetAsEntry: () => folder, getAsFile: () => null },
            {
              kind: "file",
              webkitGetAsEntry: () => ({ isFile: true, isDirectory: false, name: "one.pdf" }),
              getAsFile: () => loose,
            },
          ],
          files: [loose],
        },
      });
      expect(
        await screen.findByText(
          "1 folder was not read (folders are taken once the Library has listed its collections, and not when it holds too many to list): drop or pick the files inside it.",
        ),
      ).toBeInTheDocument();
    });

    it("drops the note of an earlier pick when a later folder gives no files", async () => {
      vi.mocked(listKnowledge).mockResolvedValue({ rows: [], next_cursor: null } as never);
      const props = {
        open: true,
        onOpenChange: () => {},
        identity: { org: "o", namespace: "col-team" },
        place: "Team",
        onAdded: () => {},
      };
      const { rerender } = render(<AddDocumentDialog {...props} foldersLater />);
      await waitFor(() => expect(knowledgeFormats).toHaveBeenCalled());
      const loose = new File(["%PDF-1.7"], "one.pdf");
      fireEvent.drop(screen.getByTestId("add-doc-drop"), {
        dataTransfer: {
          items: [
            { kind: "file", webkitGetAsEntry: () => dir("Q3", []), getAsFile: () => null },
            {
              kind: "file",
              webkitGetAsEntry: () => ({ isFile: true, isDirectory: false, name: "one.pdf" }),
              getAsFile: () => loose,
            },
          ],
          files: [loose],
        },
      });
      expect(await screen.findByText(/^1 folder was not read/)).toBeInTheDocument();
      rerender(<AddDocumentDialog {...props} tree={{ rows: [team], shown: team }} />);
      dropFolder(dir(".notes", [file("a.md")]));
      expect(await screen.findByText(/^The folder holds no files the Library could take/)).toBeInTheDocument();
      expect(screen.queryByText(/^1 folder was not read/)).not.toBeInTheDocument();
    });

    it("says a folder is too large to read here", async () => {
      await mountTree();
      dropFolder(
        dir(
          "Big",
          Array.from({ length: MAX_READ + 1 }, (_, i) => file(`f${i}.pdf`)),
        ),
      );
      expect(
        await screen.findByText(
          `The folder holds more than ${MAX_READ} files; pick a folder further down.`,
          {},
          { timeout: 20_000 },
        ),
      ).toBeInTheDocument();
    }, 30_000);

    it("says why a folder that is itself hidden gives no files", async () => {
      await mountTree();
      dropFolder(dir(".notes", [file("a.md")]));
      expect(
        await screen.findByText("The folder holds no files the Library could take. Hidden folders not read: .notes."),
      ).toBeInTheDocument();
    });

    it("drops what reading a folder left out once plain files are picked", async () => {
      await mountTree();
      dropFolder(dir("x", [dir(".git", [file("HEAD")])]));
      expect(
        await screen.findByText("The folder holds no files the Library could take. Hidden folders not read: x/.git."),
      ).toBeInTheDocument();
      const user = userEvent.setup({ applyAccept: false });
      await user.upload(screen.getByLabelText("Choose a file to upload"), [
        new File(["%PDF-1.7"], "a.pdf"),
        new File(["%PDF-1.7"], "b.pdf"),
      ]);
      expect(await screen.findByRole("list", { name: "Files" })).toBeInTheDocument();
      expect(screen.queryByText(/Hidden folders not read/)).toBeNull();
    });
  });
});
