/**
 * A file into the knowledge plane from the dashboard: its bytes are uploaded as they are
 * and `knowledge.ingest` has the server's extractor parse them (the server converts a
 * transcript itself); the browser reads nothing of the file. Shared by the Library's add
 * dialog and a repository's.
 */

import {
  type IngestCancelResult,
  ingestKnowledge,
  type Identity,
  type KnowledgeFormat,
  type KnowledgeFormats,
  type KnowledgeIngestFields,
  type KnowledgeIngestStatus,
  knowledgeIngestStatus,
  uploadKnowledgeFile,
} from "../api";
import { wait } from "./wait";

/** The states an ingest job ends in. */
const INGEST_DONE = new Set(["ready", "partial", "failed", "cancelled"]);

/** What the deployment will do with a picked file, before it is sent. */
export interface FileVerdict {
  /** The format it is read as; "" when it is refused or the server did not list its formats. */
  format: string;
  /** False when no configured extractor reads that format; null when the server did not say. */
  available: boolean | null;
  /** Why it will not be sent, in words a person can act on; "" when it can be. */
  refusal: string;
  /** Whether its name or media type names a listed format (false when the formats are not
   *  known, or a refusal came before the formats were looked at). */
  listed: boolean;
}

// The one extension of two parts, as the server reads it: a transcript's JSON.
const TRANSCRIPT_JSON = "transcript.json";

/** A file name's extension as the server reads it, lower case: `transcript.json` for a
 *  `.transcript.json` name, else its last part; "" for none. */
function extensionOf(name: string): string {
  if (name.toLowerCase().endsWith(`.${TRANSCRIPT_JSON}`)) return TRANSCRIPT_JSON;
  return name.includes(".") ? (name.split(".").pop() ?? "").toLowerCase() : "";
}

/** A document's title from its file's name: the name without its extension; "" for a
 *  `.transcript.json` file, which the server titles by the file's own `title`, else by its
 *  name. */
export function titleFromName(name: string): string {
  return extensionOf(name) === TRANSCRIPT_JSON ? "" : name.replace(/\.[^.]+$/, "");
}

// The formats a person's documents come in, as the Library names them, in the order it
// names them. A transcript is a recording's text, which the server reads itself.
const FILE_WORDS: ReadonlyArray<readonly [string, string]> = [
  ["pdf", "PDF"],
  ["docx", "Word"],
  ["pptx", "slide deck"],
  ["xlsx", "spreadsheet"],
  ["markdown", "Markdown"],
  ["text", "text"],
  ["html", "HTML"],
  ["csv", "CSV"],
  ["parquet", "Parquet"],
  ["sql", "SQL"],
  ["toml", "TOML"],
];
// The most formats a sentence names.
const FILE_WORDS_SAID = 6;

/** The kinds of document file this deployment reads, as a sentence names them ("PDF, Word,
 *  slide deck, spreadsheet, Markdown or text"), at most six; "" when it reads none of them,
 *  so only pasted text is added; null while that is not known (unread, a server that
 *  predates `knowledge.formats`, or a service that could not be asked and none that reads). */
export function fileKinds(formats: KnowledgeFormats | null): string | null {
  if (!formats) return null;
  const listed = FILE_WORDS.flatMap(([format, word]) => {
    const f = formats.formats.find((x) => x.format === format);
    return f ? [{ word, available: f.available }] : [];
  });
  const words = listed.filter((f) => f.available).map((f) => f.word);
  if (words.length === 0) return listed.some((f) => f.available === null) ? null : "";
  const said = words.slice(0, FILE_WORDS_SAID);
  return said.length > 1 ? `${said.slice(0, -1).join(", ")} or ${said.at(-1)}` : said[0];
}

/** The tags typed in a document form's tags field: comma-separated, blanks dropped. */
export function tagsFrom(text: string): string[] {
  return text
    .split(",")
    .map((t) => t.trim())
    .filter(Boolean);
}

/** The format the server reads `file` as (its extension, else its media type, else the
 *  default), as `knowledge.upload` names it, and whether it can be sent at all. */
export function fileVerdict(
  file: { name: string; type: string; size: number },
  formats: KnowledgeFormats | null,
): FileVerdict {
  const ext = extensionOf(file.name);
  if (!formats) return { format: "", available: null, refusal: "", listed: false };
  if (formats.refused_extensions.includes(ext))
    return {
      format: "",
      available: false,
      refusal: `.${ext} files are not read; save it as .${ext}x and pick that.`,
      listed: false,
    };
  // The upload refuses an empty body too.
  if (file.size === 0) return { format: "", available: false, refusal: `${file.name} is empty.`, listed: false };
  if (file.size > formats.max_upload_bytes)
    return {
      format: "",
      available: false,
      refusal: `${file.name} is ${mb(file.size)}; this deployment takes files up to ${mb(formats.max_upload_bytes)}.`,
      listed: false,
    };
  const media = file.type.split(";")[0].trim().toLowerCase();
  const named =
    formats.formats.find((f) => ext !== "" && f.extensions.includes(ext)) ??
    formats.formats.find((f) => media !== "" && f.media_types.includes(media));
  const entry: KnowledgeFormat | undefined = named ?? formats.formats.find((f) => f.format === formats.default_format);
  if (!entry) return { format: "", available: null, refusal: "", listed: false }; // a listing without its default format
  // Unknown (null) is no refusal: the extractor could not be asked just now, and an
  // ingest sent waits for it.
  return {
    format: entry.format,
    available: entry.available,
    refusal: entry.available === false ? `This deployment cannot read ${entry.format} files.` : "",
    listed: !!named,
  };
}

function mb(bytes: number): string {
  return `${(bytes / 1024 / 1024).toFixed(1)} MB`;
}

/** Whether a job ended because a required regression suite holds its text. Nothing is
 *  wrong with the file: once results are recorded for the hash, the same file is stored. */
export function heldBySuite(status: Pick<KnowledgeIngestStatus, "state" | "error_code">): boolean {
  return status.state === "failed" && status.error_code === "checks_required";
}

/** Whether a Stop (`knowledge.ingest_cancel`) found the job published: ended ready or
 *  partial, or pending and not cancelled, which the server answers only for a published
 *  transcript whose job waits to write its turns. */
export function stopFoundPublished(r: IngestCancelResult): boolean {
  return r.found && !r.cancelled && (r.state === "ready" || r.state === "partial" || r.state === "pending");
}

/** One line on where a job is, for a person watching it. */
export function ingestStep(
  status: Pick<KnowledgeIngestStatus, "state" | "stage" | "revision" | "chunks" | "error_code" | "error_message">,
): string {
  // The server's sentence names the address, the suite and the hash to record results for.
  if (heldBySuite(status)) return `Held by a required regression suite: ${status.error_message}`;
  switch (status.state) {
    case "pending":
      if (status.error_code === "turn_map_retrying") return "Published; writing its turns again soon…";
      return status.error_code === "retrying" ? "Waiting to try again…" : "Queued…";
    case "processing":
      return status.stage === "embed" ? "Embedding…" : status.stage === "publish" ? "Publishing…" : "Extracting…";
    case "ready":
      return `Ready: revision ${status.revision}, ${chunks(status.chunks)}`;
    case "partial":
      return `Published part of it: revision ${status.revision}, ${chunks(status.chunks)}`;
    case "cancelled":
      return "Cancelled";
    case "failed":
      return `Failed${status.error_code ? ` (${status.error_code})` : ""}: ${status.error_message || "the extraction did not publish"}`;
    default:
      return "No such job";
  }
}

function chunks(n: number): string {
  return `${n} chunk${n === 1 ? "" : "s"}`;
}

// Between two polls of a job.
const POLL_MS = 1000;
// Polls in a row that may fail before the page stops following a queued job.
const POLL_MISSES = 3;

/** A queued job the page could no longer follow: it goes on on the server, so a dialog
 *  says so rather than offering to send the file again. */
export class FollowLost extends Error {
  constructor(
    readonly ingestionId: string,
    cause: unknown,
  ) {
    super(`lost track of ingestion ${ingestionId}`, { cause });
    this.name = "FollowLost";
  }
}

/** The pause between polls; tests replace it to follow a job without waiting. */
export const ingestClock = {
  sleep: wait,
};

/** Where a file is: its bytes on their way (cancellable: nothing is queued yet), the
 *  ingest call (held: it may queue the job), or its job being followed. */
export type IngestPhase = "upload" | "queue" | "follow";

/**
 * Upload `file`, ingest it and follow the job until it ends, calling `onStep` with each
 * line to show and the phase it is in, and `onQueued` with the job's id and the fields
 * the server ignored once it is queued. Answers the job's last status. `signal` stops the upload (which it alone
 * bounds, so a large file is not cut off) and the following; each poll keeps the default
 * request bound. The job itself goes on on the server.
 */
export async function ingestFile(
  id: Pick<Identity, "org" | "namespace">,
  file: File,
  fields: KnowledgeIngestFields,
  onStep: (line: string, phase: IngestPhase) => void,
  opts: {
    signal?: AbortSignal;
    /** `ignored` names the fields the ingest call's answer says the server did not read. */
    onQueued?: (ingestionId: string, ignored: string[]) => void;
    /** Wraps the upload and the ingest call, to send each again when the server allows. */
    retry?: <T>(step: () => Promise<T>) => Promise<T>;
    /** Wraps each poll of the job, to wait out a refusal the server lets pass soon. */
    poll?: <T>(step: () => Promise<T>) => Promise<T>;
  } = {},
): Promise<KnowledgeIngestStatus> {
  const { signal } = opts;
  const retry = opts.retry ?? ((step) => step());
  const poll = opts.poll ?? ((step) => step());
  onStep("Uploading…", "upload");
  const up = await retry(() => uploadKnowledgeFile(id, file, signal));
  signal?.throwIfAborted(); // cancelled while the bytes went: nothing is queued
  onStep("Queuing…", "queue");
  const job = await retry(() => ingestKnowledge(id, { ...fields, upload_id: up.upload_id }));
  opts.onQueued?.(job.ingestion_id, job.ignored_args ?? []);
  let missed = 0;
  for (;;) {
    signal?.throwIfAborted();
    let status: KnowledgeIngestStatus;
    try {
      status = await poll(() => knowledgeIngestStatus(id, job.ingestion_id));
      missed = 0;
    } catch (e) {
      // A poll that fails (a replica restarting, a rate limit, a dropped connection) is
      // tried again; the job is queued and goes on whatever the page hears of it.
      if (++missed >= POLL_MISSES) throw new FollowLost(job.ingestion_id, e);
      await ingestClock.sleep(POLL_MS, signal);
      continue;
    }
    signal?.throwIfAborted();
    onStep(ingestStep(status), "follow");
    if (!status.found || INGEST_DONE.has(status.state)) return status;
    await ingestClock.sleep(POLL_MS, signal);
  }
}
