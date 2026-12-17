/**
 * A file into the knowledge plane from the dashboard: what the deployment reads it as
 * (by extension, then media type, then the default), the line a person sees for each
 * step of its job, and the upload → ingest → poll sequence.
 */
import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api")>()),
  uploadKnowledgeFile: vi.fn(),
  ingestKnowledge: vi.fn(),
  knowledgeIngestStatus: vi.fn(),
}));
import { ingestKnowledge, type KnowledgeFormats, knowledgeIngestStatus, uploadKnowledgeFile } from "../api";
import { readableFormats } from "../flows/FileIngest";
import {
  FollowLost,
  fileKinds,
  fileVerdict,
  heldBySuite,
  ingestClock,
  ingestFile,
  ingestStep,
  titleFromName,
} from "./fileIngest";

const realSleep = ingestClock.sleep;

const FORMATS: KnowledgeFormats = {
  formats: [
    { format: "markdown", extensions: ["markdown", "md"], media_types: ["text/markdown"], available: true },
    { format: "pdf", extensions: ["pdf"], media_types: ["application/pdf"], available: true },
    { format: "pptx", extensions: ["pptx"], media_types: [], available: false },
    { format: "xlsx", extensions: ["xlsx"], media_types: [], available: null },
    { format: "text", extensions: ["text", "txt"], media_types: ["text/plain"], available: true },
    { format: "json", extensions: ["json"], media_types: ["application/json"], available: true },
    { format: "transcript", extensions: ["transcript.json", "vtt"], media_types: ["text/vtt"], available: true },
  ],
  max_upload_bytes: 1000,
  refused_extensions: ["doc", "ppt", "xls"],
  default_format: "text",
};

const file = (name: string, type = "", size = 10) => ({ name, type, size });

describe("fileKinds", () => {
  const all = (available: boolean | null, transcript = true): KnowledgeFormats => ({
    ...FORMATS,
    formats: FORMATS.formats.map((f) => ({ ...f, available: f.format === "transcript" ? transcript : available })),
  });

  it("names the kinds read, none when only paste works, and nothing known when it could not be asked", () => {
    expect(fileKinds(FORMATS)).toBe("PDF, Markdown or text");
    expect(fileKinds(all(false))).toBe("");
    // The extractor could not be asked: the files may read, so nothing is said of them.
    expect(fileKinds(all(null))).toBeNull();
    expect(fileKinds(null)).toBeNull();
  });

  it("names at most six", () => {
    const every = ["pdf", "docx", "pptx", "xlsx", "markdown", "text", "html", "csv"].map((format) => ({
      format,
      extensions: [format],
      media_types: [],
      available: true,
    }));
    expect(fileKinds({ ...FORMATS, formats: every })).toBe("PDF, Word, slide deck, spreadsheet, Markdown or text");
  });
});

describe("fileVerdict", () => {
  it("names the format by extension, then media type, then the default", () => {
    expect(fileVerdict(file("Spec.PDF"), FORMATS)).toEqual({
      format: "pdf",
      available: true,
      refusal: "",
      listed: true,
    });
    expect(fileVerdict(file("notes", "text/markdown; charset=utf-8"), FORMATS)).toMatchObject({
      format: "markdown",
      listed: true,
    });
    // Neither its name nor its type names a format: the default, not a listed one.
    expect(fileVerdict(file("README", ""), FORMATS)).toMatchObject({ format: "text", listed: false });
  });

  it("refuses a legacy Office name, a file over the limit and a format no extractor reads", () => {
    expect(fileVerdict(file("old.doc"), FORMATS).refusal).toMatch(/save it as \.docx/);
    expect(fileVerdict(file("big.pdf", "", 5000), FORMATS).refusal).toMatch(/takes files up to/);
    expect(fileVerdict(file("blank.md", "", 0), FORMATS).refusal).toBe("blank.md is empty.");
    const deck = fileVerdict(file("deck.pptx"), FORMATS);
    expect([deck.format, deck.available]).toEqual(["pptx", false]);
    expect(deck.refusal).toMatch(/This deployment cannot read pptx files/);
  });

  it("refuses nothing whose extractor the server could not ask just now", () => {
    expect(fileVerdict(file("orders.xlsx"), FORMATS)).toEqual({
      format: "xlsx",
      available: null,
      refusal: "",
      listed: true,
    });
  });

  it("reads a transcript's two-part extension before its last part", () => {
    expect(fileVerdict(file("Standup.Transcript.JSON", "application/json"), FORMATS)).toEqual({
      format: "transcript",
      available: true,
      refusal: "",
      listed: true,
    });
    expect(fileVerdict(file("standup.vtt"), FORMATS)).toMatchObject({ format: "transcript", listed: true });
    expect(fileVerdict(file("notes", "text/vtt"), FORMATS)).toMatchObject({ format: "transcript", listed: true });
    expect(fileVerdict(file("data.json"), FORMATS)).toMatchObject({ format: "json", listed: true });
    // The server titles a JSON transcript by the file's own title.
    expect(titleFromName("standup.transcript.json")).toBe("");
    expect(titleFromName("standup.vtt")).toBe("standup");
    expect(titleFromName("Q3 plan.pdf")).toBe("Q3 plan");
  });

  it("lists the readable formats, a transcript's with its extensions", () => {
    expect(readableFormats(FORMATS)).toBe("markdown, pdf, text, json, transcript (.transcript.json, .vtt)");
  });

  it("says nothing it does not know when the server did not list its formats", () => {
    expect(fileVerdict(file("deck.pptx"), null)).toEqual({ format: "", available: null, refusal: "", listed: false });
  });
});

describe("ingestStep", () => {
  const s = (state: string, more: Record<string, unknown> = {}) => ({
    state,
    stage: "",
    revision: 2,
    chunks: 7,
    error_code: "",
    error_message: "",
    ...more,
  });
  it("words each state and stage", () => {
    expect(ingestStep(s("pending"))).toBe("Queued…");
    expect(ingestStep(s("pending", { error_code: "retrying" }))).toBe("Waiting to try again…");
    expect(ingestStep(s("pending", { error_code: "turn_map_retrying" }))).toBe(
      "Published; writing its turns again soon…",
    );
    expect(ingestStep(s("processing", { stage: "parse" }))).toBe("Extracting…");
    expect(ingestStep(s("processing", { stage: "embed" }))).toBe("Embedding…");
    expect(ingestStep(s("ready"))).toBe("Ready: revision 2, 7 chunks");
    expect(ingestStep(s("partial"))).toMatch(/^Published part of it/);
    expect(ingestStep(s("failed", { error_code: "format_mismatch", error_message: "not a PDF" }))).toBe(
      "Failed (format_mismatch): not a PDF",
    );
  });

  it("a job a suite holds is not worded as a failure", () => {
    const sentence =
      "'docs/refunds.md' is held by required regression suite 'finance' (revision 3): an administrator of the " +
      `namespace records passing results for content hash ${"51".repeat(32)} with ` +
      "knowledge.suites.submit_results (source_uri), then send the same write again.";
    const held = s("failed", { error_code: "checks_required", error_message: sentence });
    expect(ingestStep(held)).toBe(`Held by a required regression suite: ${sentence}`);
    expect(heldBySuite(held)).toBe(true);
    // Any other failed job, and a job that has not ended, is not a hold.
    expect(heldBySuite(s("failed", { error_code: "format_mismatch" }))).toBe(false);
    expect(heldBySuite(s("pending", { error_code: "checks_required" }))).toBe(false);
  });
});

describe("ingestFile", () => {
  afterEach(() => {
    vi.resetAllMocks();
    ingestClock.sleep = realSleep;
  });

  it("uploads the file, ingests it and polls until the job ends, saying each step", async () => {
    vi.mocked(uploadKnowledgeFile).mockResolvedValue({
      upload_id: "up-1",
      sha256: "",
      size: 3,
      filename: "a.md",
      format: "markdown",
      expires_at: "",
    });
    vi.mocked(ingestKnowledge).mockResolvedValue({ ingestion_id: "job-1", state: "pending", source_uri: "a" });
    const base = { found: true, ingestion_id: "job-1", source_uri: "a", error_code: "", error_message: "" };
    const rest = { format: "markdown", coverage: null, warnings: [], chunks: 1, revision: 1 };
    vi.mocked(knowledgeIngestStatus)
      .mockResolvedValueOnce({ ...base, ...rest, state: "processing", stage: "parse" })
      .mockResolvedValueOnce({ ...base, ...rest, state: "ready", stage: "" });
    const steps: string[] = [];
    const f = new File(["# a"], "a.md", { type: "text/markdown" });
    const id = { org: "o", namespace: "n" };
    ingestClock.sleep = async () => {};
    const out = await ingestFile(id, f, { source_uri: "a", tags: ["x"] }, (line) => steps.push(line));
    expect(out.state).toBe("ready");
    expect(steps).toEqual(["Uploading…", "Queuing…", "Extracting…", "Ready: revision 1, 1 chunk"]);
    expect(vi.mocked(uploadKnowledgeFile).mock.calls[0].slice(0, 2)).toEqual([id, f]);
    expect(vi.mocked(ingestKnowledge).mock.calls[0]).toEqual([id, { source_uri: "a", tags: ["x"], upload_id: "up-1" }]);
  });

  it("stops following at an abort, the job left to the server", async () => {
    vi.mocked(uploadKnowledgeFile).mockResolvedValue({
      upload_id: "up-1",
      sha256: "",
      size: 1,
      filename: "a.md",
      format: "markdown",
      expires_at: "",
    });
    vi.mocked(ingestKnowledge).mockResolvedValue({ ingestion_id: "job-1", state: "pending", source_uri: "a" });
    vi.mocked(knowledgeIngestStatus).mockResolvedValue({
      found: true,
      ingestion_id: "job-1",
      source_uri: "a",
      state: "processing",
      stage: "parse",
      error_code: "",
      error_message: "",
      format: "markdown",
      coverage: null,
      warnings: [],
      chunks: 0,
      revision: 0,
    });
    const ctrl = new AbortController();
    ingestClock.sleep = async () => ctrl.abort();
    const run = ingestFile({ org: "o", namespace: "n" }, new File(["a"], "a.md"), { source_uri: "a" }, () => {}, {
      signal: ctrl.signal,
    });
    await expect(run).rejects.toThrow();
    expect(knowledgeIngestStatus).toHaveBeenCalledTimes(1);
    // Each poll keeps the default request bound: no signal of its own.
    expect(vi.mocked(knowledgeIngestStatus).mock.calls[0]).toEqual([{ org: "o", namespace: "n" }, "job-1"]);
  });

  it("tries a failed poll again, and after three in a row says it lost the queued job", async () => {
    vi.mocked(uploadKnowledgeFile).mockResolvedValue({
      upload_id: "up-1",
      sha256: "",
      size: 1,
      filename: "a.md",
      format: "markdown",
      expires_at: "",
    });
    vi.mocked(ingestKnowledge).mockResolvedValue({ ingestion_id: "job-1", state: "pending", source_uri: "a" });
    const ready = {
      found: true,
      ingestion_id: "job-1",
      source_uri: "a",
      state: "ready",
      stage: "",
      error_code: "",
      error_message: "",
      format: "markdown",
      coverage: null,
      warnings: [],
      chunks: 1,
      revision: 1,
    };
    ingestClock.sleep = async () => {};
    const f = new File(["a"], "a.md");
    vi.mocked(knowledgeIngestStatus)
      .mockRejectedValueOnce(new TypeError("Failed to fetch"))
      .mockResolvedValueOnce(ready);
    await expect(ingestFile({ org: "o", namespace: "n" }, f, { source_uri: "a" }, () => {})).resolves.toMatchObject({
      state: "ready",
    });
    // Three in a row: misses a success came between do not add up.
    const down = new TypeError("Failed to fetch");
    const processing = { ...ready, state: "processing", stage: "parse" };
    vi.mocked(knowledgeIngestStatus)
      .mockReset()
      .mockRejectedValueOnce(down)
      .mockRejectedValueOnce(down)
      .mockResolvedValueOnce(processing)
      .mockRejectedValueOnce(down)
      .mockRejectedValueOnce(down)
      .mockResolvedValueOnce(ready);
    await expect(ingestFile({ org: "o", namespace: "n" }, f, { source_uri: "a" }, () => {})).resolves.toMatchObject({
      state: "ready",
    });
    vi.mocked(knowledgeIngestStatus).mockReset().mockRejectedValue(new TypeError("Failed to fetch"));
    const lost = ingestFile({ org: "o", namespace: "n" }, f, { source_uri: "a" }, () => {});
    await expect(lost).rejects.toBeInstanceOf(FollowLost);
    await expect(lost).rejects.toMatchObject({ ingestionId: "job-1" });
    expect(knowledgeIngestStatus).toHaveBeenCalledTimes(3); // since the reset before this run
  });

  // Fails when a dialog cannot tell that a server a release behind left a field unread, or
  // is handed no list where the answer names none.
  it("hands the fields the ingest call ignored to onQueued", async () => {
    vi.mocked(uploadKnowledgeFile).mockResolvedValue({
      upload_id: "up-1",
      sha256: "",
      size: 1,
      filename: "a.md",
      format: "markdown",
      expires_at: "",
    });
    vi.mocked(knowledgeIngestStatus).mockResolvedValue({
      found: true,
      ingestion_id: "job-1",
      source_uri: "a",
      state: "ready",
      stage: "",
      error_code: "",
      error_message: "",
      format: "markdown",
      coverage: null,
      warnings: [],
      chunks: 1,
      revision: 1,
    });
    ingestClock.sleep = async () => {};
    const job = { ingestion_id: "job-1", state: "pending", source_uri: "a" };
    const queued: [string, string[]][] = [];
    const send = () =>
      ingestFile({ org: "o", namespace: "n" }, new File(["a"], "a.md"), { source_uri: "a" }, () => {}, {
        onQueued: (id, ignored) => queued.push([id, ignored]),
      });
    vi.mocked(ingestKnowledge).mockResolvedValue({ ...job, ignored_args: ["source_modified_at"] });
    await send();
    vi.mocked(ingestKnowledge).mockResolvedValue(job);
    await send();
    expect(queued).toEqual([
      ["job-1", ["source_modified_at"]],
      ["job-1", []],
    ]);
  });
});
