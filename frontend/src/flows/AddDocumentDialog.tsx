import { useEffect, useRef, useState } from "react";
import { flushSync } from "react-dom";
import { Alert } from "../components/ui/Alert";
import { Button } from "@clickhouse/click-ui/Button";
import { Label } from "@clickhouse/click-ui/Label";
import { Link } from "@clickhouse/click-ui/Link";
import { Tabs } from "@clickhouse/click-ui/Tabs";
import { TextAreaField } from "@clickhouse/click-ui/TextAreaField";
import { TextField } from "@clickhouse/click-ui/TextField";
import {
  addKnowledge,
  cancelIngestion,
  type CollectionEntry,
  type Identity,
  type IngestCancelResult,
  type LiveRevision,
  type RevisionGuard,
  type Scope,
} from "../api";
import { authorLabel, type OpenDraft } from "../api/documentDrafts";
import { dayAt, dayBound } from "../components/DateRange";
import { type SuiteHold, SuiteHoldNotice, suiteHold } from "../components/SuiteHoldNotice";
import { errorToastMs, type ToastAction, toast, toastError } from "../components/Toast";
import { WriteConflictNotice } from "../components/WriteConflictNotice";
import { displayLink } from "../lib/displayLink";
import { docsText } from "../lib/docsText";
import { fmtInt } from "../lib/format";
import { slugify } from "../lib/docFiles";
import {
  FRONTMATTER_HEAD_BYTES,
  frontmatterFields,
  frontmatterNamesDecisions,
  isMarkdownFile,
} from "../lib/frontmatterDecisions";
import { DATE_NOT_STORED, DOCUMENT_DATE, DOCUMENT_DATE_HINT, DOCUMENT_DATE_RANGE } from "../lib/documentWords";
import { humanizeError, toastCommitted } from "../lib/errorWords";
import { isPublicationPending } from "../lib/errors";
import { holdErrorCopy, openHoldAction } from "../lib/legalHolds";
import {
  CREATE_ONLY,
  type WriteConflict,
  conflictOf,
  liveConflict,
  liveFreeAddress,
  overRevision,
  useOpenedRevision,
} from "../lib/guardedWrite";
import { useSharedCollections } from "../lib/collectionPlaces";
import { suitesCollection } from "../lib/suitesPlace";
import { useOpReason } from "../lib/useOpReason";
import { DropZone } from "../components/ui/DropZone";
import { Modal, ModalFooter } from "../components/ui/Modal";
import { TabTrigger } from "../components/ui/TabTrigger";
import { foldersNotRead, type PickedEntry } from "../lib/batchIngest";
import { storedWarnings } from "../lib/storedWarnings";
import {
  FollowLost,
  fileKinds,
  fileVerdict,
  type IngestPhase,
  ingestFile,
  ingestStep,
  stopFoundPublished,
  tagsFrom,
  titleFromName,
} from "../lib/fileIngest";
import {
  FolderTooLarge,
  pickedFolder,
  type ReadSkips,
  readFolders,
  skipsLine,
  captureFileDrop,
} from "../lib/folderUpload";
import { BatchUpload } from "./BatchUpload";
import { AllowPartial, IngestProgress, PickedFile, readableFormats, useKnowledgeFormatsRead } from "./FileIngest";

interface Props {
  open: boolean;
  onOpenChange: (v: boolean) => void;
  identity: Pick<Identity, "org" | "namespace">;
  /** Whether a batch has started, for the page to keep the dialog open until Done. */
  onBatchStarted?: (started: boolean) => void;
  /** What the place the files go to is called on screen; its namespace when unset. */
  place?: string;
  /** The opener's own row of the collection the document goes to, when it holds one: the
   *  caller's role there, which decides what a suite's hold offers (`PastedTextHold`). */
  placeRole?: Pick<CollectionEntry, "namespace" | "role">;
  /** The Library's collections and the one shown, so a folder becomes collections. */
  tree?: { rows: CollectionEntry[]; shown: CollectionEntry | null };
  /** The Library has not listed all its collections yet (or holds too many to list): a
   *  folder is taken once it has. Without it and without `tree`, folders are not taken here. */
  foldersLater?: boolean;
  /** Files captured by the Library drop that opened this dialog. */
  initialDrop?: ReturnType<typeof captureFileDrop>;
  onAdded: () => void;
  /** When set, the dialog opens in Replace mode: the source_uri is
   *  locked to this value (the new file or text is the document's next
   *  revision) and the title/tags are pre-filled from the prior
   *  document so the user can adjust without retyping everything.
   *  Omit for the standard add-new flow. */
  replaceMode?: {
    sourceUri: string;
    /** When the text of the list row the fields below come from was written (its
     *  `ingested_at`): a document whose text was written since, or whose title or tags are
     *  not the row's, is not replaced. */
    listedAt: string;
    /** The revision the opener loaded, which the write is guarded by; unset, the dialog
     *  reads it as it opens. */
    live?: LiveRevision;
    title?: string;
    description?: string;
    tags?: string[];
    /** The document's source link, which fills the input, and its source date, whose
     *  local day fills the date field: a write that leaves either out stores the document
     *  without it. */
    sourceLink?: string | null;
    sourceModifiedAt?: string | null;
    /** A Replace of text Loom owns: the form opens on this text, as `live` was read. */
    text?: string;
    /** The document's open drafts (a writer's `open_drafts`): the new revision outdates
     *  them, which the form says above its fields. */
    openDrafts?: readonly OpenDraft[];
  };
  /** Review the draft: opens the review of an open draft the Replace outdates. */
  onReviewDraft?: (draftId: string) => void;
  /** A Replace's conflict Reload: the page shows the document as it is now (`live` false:
   *  none is live). */
  onReload?: (live: boolean) => void;
}

/** What a Replace does to the document's open drafts: the new revision outdates each. */
function outdatesLine(drafts: readonly OpenDraft[]): string {
  const authors = drafts.map((d) => authorLabel(d.author, d.author_kind)).join(", ");
  return drafts.length === 1
    ? docsText("ui.review.replace_outdates_one", { authors })
    : docsText("ui.review.replace_outdates", { n: fmtInt(drafts.length), authors });
}

/** Whether this browser offers a folder to the file input. */
const canPickFolder = "webkitdirectory" in document.createElement("input");

// The times a write stores as a document's date: from the first, and before the end.
export const SOURCE_DATE_FIRST = "1970-01-01T00:00:00.000Z";
export const SOURCE_DATE_END = "2100-01-01T00:00:00.000Z";
/** The request field that carries the date, as a write's answer names it when ignored. */
const DATE_FIELD = "source_modified_at";

/** What a job the dialog stops following does: it goes on, and a reload shows it (a
 *  replaced document shows its new revision). */
function goesOn(sourceUri: string, replacing: boolean): string {
  const shows = replacing ? "its new revision shows" : "it is in the Library";
  return `${sourceUri} goes on extracting; ${shows} once it publishes and the list is reloaded`;
}

/** The alert's line, and the way to the legal hold that refused the write (admins only). */
interface Failure {
  text: string;
  openHold?: ToastAction;
}

/** A failed write in `namespace`: a Replace that drops a held document's source tag, or met
 *  holds that could not be read, in the hold copy; anything else in the error's words. */
function failureOf(e: unknown, namespace: string): Failure {
  const held = holdErrorCopy(e, "edit");
  return held ? { text: held.text, openHold: openHoldAction(held, namespace) } : { text: humanizeError(e) };
}

/**
 * Adding a document from the dashboard, two ways:
 *   - A file: its bytes go to `knowledge.upload` as they are, and `knowledge.ingest`
 *     has the server's extractor parse them into the document's next revision. The
 *     browser reads none of it; the badge says beforehand whether this deployment
 *     reads the file's format (`knowledge.formats`), and the job is followed to its end.
 *   - Pasted text: `knowledge.upsert`, which replaces the source's chunks.
 *
 * Open in `replaceMode` to lock the source_uri and pre-fill title +
 * tags from an existing document — used by the Library row's
 * Replace button to publish a new revision.
 */
export function AddDocumentDialog({
  open,
  onOpenChange,
  onBatchStarted,
  identity,
  place,
  placeRole,
  tree,
  foldersLater = false,
  initialDrop,
  onAdded,
  replaceMode,
  onReviewDraft,
  onReload,
}: Props) {
  const placeName = place || identity.namespace;
  const outdated = replaceMode?.openDrafts ?? [];
  const [mode, setMode] = useState<"file" | "paste">("file");
  const [file, setFile] = useState<File | null>(null);
  // More than one file picked or dropped: each goes as its own document (BatchUpload).
  const [batch, setBatch] = useState<PickedEntry[] | null>(null);
  // The Library's collections as they were at the pick: a folder read that takes a while
  // keeps them, though the Library may reload its list meanwhile.
  const [batchTree, setBatchTree] = useState<Props["tree"]>(undefined);
  // Folders dropped beside the files, which are not read.
  const [droppedFolders, setDroppedFolders] = useState(0);
  // A batch sending: the dialog closes only through its own Close, which asks first.
  const [batchRunning, setBatchRunning] = useState(false);
  // Where the batch's files go, as the batch says: not the place the page shows now.
  const [batchHeading, setBatchHeading] = useState("");
  // The batch's own close, which asks first when files failed.
  const batchClose = useRef<(() => void) | null>(null);
  // What a drop left unused, said beside the form.
  const [note, setNote] = useState("");
  // Files read so far from a dropped folder, while it is read; null otherwise.
  const [reading, setReading] = useState<number | null>(null);
  // Counts closes, folder reads and one-file picks: a read one of them overtook (a folder's,
  // or a picked file's start or its text for Paste its text instead) is dropped.
  const readSeq = useRef(0);
  // The picked Markdown file whose frontmatter names decisions, which an upload never links.
  const [decisionsIn, setDecisionsIn] = useState<File | null>(null);
  const readStop = useRef<AbortController | null>(null);
  // What reading a folder left out, said beside the batch.
  const [readNote, setReadNote] = useState("");
  const [sourceUri, setSourceUri] = useState("");
  const [title, setTitle] = useState("");
  // The title and tags the pasted text's frontmatter last filled in: a field that still holds
  // them follows the text, and one typed in keeps what was typed.
  const fromFrontmatter = useRef({ title: "", tags: "" });
  const [description, setDescription] = useState("");
  const [content, setContent] = useState("");
  const [tagsInput, setTagsInput] = useState("");
  const [sourceLink, setSourceLink] = useState("");
  // The document's date as the field holds it, a local day or "", and why a press refused it.
  const [sourceDay, setSourceDay] = useState("");
  const [dateError, setDateError] = useState<string | null>(null);
  // Whether the answer of the write being sent named the date among the fields the server
  // did not read: a server a release behind stores the document without it.
  const dateIgnored = useRef(false);
  const [allowPartial, setAllowPartial] = useState(false);
  // "upload" can be cancelled (nothing is queued yet); "queue" and "save" hold the dialog
  // open (the call may have taken effect); "follow" closes, the job going on on the server.
  const [busy, setBusy] = useState<IngestPhase | "save" | null>(null);
  const [step, setStep] = useState("");
  const [failure, setFailure] = useState<Failure | null>(null);
  const error = failure?.text ?? null;
  const setError = (text: string | null) => setFailure(text === null ? null : { text });
  // The pasted text a required regression suite refused. Typing leaves its notice; each
  // Add starts without it, and it is drawn on the Paste tab when no error line is.
  const [hold, setHold] = useState<SuiteHold | null>(null);
  // The write its revision guard refused: nothing was stored, and the form keeps what was typed.
  const [conflict, setConflict] = useState<WriteConflict | null>(null);
  // The address the person last sent, every address an Add found taken, and the first one
  // after them at which no document is live, which "Add as" offers.
  const typedUri = useRef("");
  const takenUris = useRef(new Set<string>());
  const [nextFree, setNextFree] = useState("");
  const opened = useOpenedRevision(
    identity,
    replaceMode
      ? {
          source_uri: replaceMode.sourceUri,
          ingested_at: replaceMode.listedAt,
          title: replaceMode.title ?? "",
          tags: replaceMode.tags ?? [],
        }
      : null,
    replaceMode?.live,
  );
  const shownConflict = conflict ?? opened.conflict;
  const fileRef = useRef<HTMLInputElement | null>(null);
  const folderRef = useRef<HTMLInputElement | null>(null);
  const following = useRef<AbortController | null>(null);
  // The job being followed, for Stop.
  const [jobId, setJobId] = useState<string | null>(null);
  const [stopping, setStopping] = useState(false);
  const { formats, settled: formatsRead } = useKnowledgeFormatsRead(identity, open);
  const verdict = file ? fileVerdict(file, formats) : null;
  // A deployment that reads no document file takes pasted text: an Add opens on Paste text,
  // once per opening, unless it came with a file or replaces a document.
  const readsNoFiles = fileKinds(formats) === "";
  const tabPicked = useRef(false);
  useEffect(() => {
    if (!open) {
      tabPicked.current = false;
      return;
    }
    if (tabPicked.current || !formatsRead) return;
    tabPicked.current = true;
    if (readsNoFiles && !replaceMode && !initialDrop) setMode((m) => (m === "file" && !file ? "paste" : m));
  }, [open, formatsRead, readsNoFiles, replaceMode, initialDrop, file]);
  // Leaving the page stops the following and a folder read, as closing does; the job goes on
  // on the server.
  useEffect(
    () => () => {
      following.current?.abort();
      readStop.current?.abort();
    },
    [],
  );
  // A file dropped beside the drop zone would open in the tab, leaving the dialog and its
  // batch: while the dialog is up, only the zone takes a file. Text dropped into a field is
  // the browser's, as everywhere.
  useEffect(() => {
    if (!open) return;
    const ignore = (e: DragEvent) => {
      // The zone has already taken a drag over it; elsewhere the cursor says no drop.
      if (e.defaultPrevented || !e.dataTransfer?.types?.includes("Files")) return;
      e.preventDefault();
      e.dataTransfer.dropEffect = "none";
    };
    window.addEventListener("dragover", ignore);
    window.addEventListener("drop", ignore);
    return () => {
      window.removeEventListener("dragover", ignore);
      window.removeEventListener("drop", ignore);
    };
  }, [open]);

  // Replace mode fills the form from the document, once per opening and document: the
  // parent passes a new `replaceMode` object on each render, and a second fill would undo edits.
  const hydrated = useRef<string | null>(null);
  useEffect(() => {
    if (!open) {
      hydrated.current = null;
      return;
    }
    if (replaceMode && hydrated.current !== replaceMode.sourceUri) {
      hydrated.current = replaceMode.sourceUri;
      setSourceUri(replaceMode.sourceUri);
      setTitle(replaceMode.title || "");
      setDescription(replaceMode.description || "");
      setTagsInput((replaceMode.tags || []).join(", "));
      setSourceLink(replaceMode.sourceLink || "");
      setSourceDay(replaceMode.sourceModifiedAt ? dayAt(replaceMode.sourceModifiedAt) : "");
      if (replaceMode.text !== undefined) {
        setMode("paste");
        setContent(replaceMode.text);
      }
    }
  }, [open, replaceMode]);

  const reset = () => {
    readSeq.current++;
    readStop.current?.abort();
    setReading(null);
    following.current?.abort();
    following.current = null;
    setMode("file");
    setFile(null);
    setBatch(null);
    setBatchTree(undefined);
    setBatchRunning(false);
    setBatchHeading("");
    batchClose.current = null;
    setNote("");
    setSourceUri("");
    setTitle("");
    fromFrontmatter.current = { title: "", tags: "" };
    setDescription("");
    setContent("");
    setTagsInput("");
    setSourceLink("");
    setSourceDay("");
    setDateError(null);
    dateIgnored.current = false;
    setAllowPartial(false);
    setError(null);
    setHold(null);
    setConflict(null);
    takenUris.current.clear();
    setNextFree("");
    setBusy(null);
    setStep("");
    setJobId(null);
  };

  // A picked or dropped folder: its files, with their paths, go as a batch.
  const onPickEntries = (entries: PickedEntry[], skips: ReadSkips | undefined, at: Props["tree"]) => {
    setDroppedFolders(0);
    setReading(null);
    setNote("");
    setReadNote(skips ? skipsLine(skips) : "");
    if (entries.length === 0) {
      // What reading left out may be why: a folder that is itself hidden, say.
      const left = skips ? skipsLine(skips) : "";
      setError(`The folder holds no files the Library could take.${left ? ` ${left}` : ""}`);
      return;
    }
    setError(null);
    setBatchTree(at);
    setBatch(entries);
  };

  // One file fills the form below; several go as a batch. Replace takes one.
  const onPickFiles = (files: File[], folders = 0) => {
    setDroppedFolders(folders);
    setReadNote("");
    const unread = foldersNotRead(folders, foldersLater && !replaceMode);
    const unused = replaceMode && files.length > 1 ? "Replace takes one file; the others were not used." : "";
    setNote([unused, unread].filter(Boolean).join(" "));
    if (files.length > 1 && !replaceMode) {
      setError(null);
      setBatchTree(tree);
      setBatch(files.map((f) => ({ file: f, path: "" })));
      return;
    }
    onPickFile(files[0] ?? null);
  };

  const onDropped = ({ entries, files }: ReturnType<typeof captureFileDrop>) => {
    if (entries.length === 0 || replaceMode || !tree) {
      if (entries.length && !files.length) {
        setError(
          foldersLater && !replaceMode
            ? foldersNotRead(entries.length, true)
            : "Folders are not taken here: drop or pick the files inside them.",
        );
        return;
      }
      onPickFiles(files, entries.length);
      return;
    }
    const seq = ++readSeq.current;
    const current = () => seq === readSeq.current;
    readStop.current?.abort();
    const stop = new AbortController();
    readStop.current = stop;
    const atDrop = tree;
    setReading(0);
    // Every 50 files: the count is a status line a screen reader speaks on each change.
    void readFolders(entries, (n) => current() && (n === 1 || n % 50 === 0) && setReading(n), stop.signal)
      .then(({ picked, skips }) => {
        if (current()) onPickEntries([...files.map((f) => ({ file: f, path: "" })), ...picked], skips, atDrop);
      })
      .catch((err) => {
        if (!current()) return;
        setReading(null);
        setError(err instanceof FolderTooLarge ? err.message : humanizeError(err));
      });
  };

  const onPickFile = (f: File | null) => {
    if (!f) return;
    const seq = ++readSeq.current;
    setError(null);
    setStep("");
    setFile(f);
    if (!sourceUri) setSourceUri(f.name);
    if (!title) setTitle(titleFromName(f.name));
    if (!isMarkdownFile(f)) return;
    f.slice(0, FRONTMATTER_HEAD_BYTES)
      .text()
      .then(
        (head) => seq === readSeq.current && frontmatterNamesDecisions(head) && setDecisionsIn(f),
        // An unread start shows no line: the upload goes as it would.
        () => {},
      );
  };
  const namesDecisions = !!file && file === decisionsIn && !batch;
  // Paste its text instead: the file's text goes to Paste text, which links its decisions,
  // keeping what the form holds but the file.
  const pasteInstead = async (f: File) => {
    const seq = readSeq.current;
    try {
      const text = await f.text();
      if (seq !== readSeq.current) return;
      flushSync(() => {
        setContent(text);
        setMode("paste");
        setFile(null);
      });
      document.getElementById("add-doc-content")?.focus();
    } catch (err) {
      if (seq === readSeq.current) setError(humanizeError(err));
    }
  };

  // A drop outside the dialog keeps the collections it opened with, as a drop inside does.
  useEffect(() => {
    if (initialDrop) onDropped(initialDrop);
  }, [initialDrop]);

  // Pasted Markdown's frontmatter fills the title and the tags, as a picked file's name fills
  // the title. A replace keeps the document's own.
  const onContent = (text: string) => {
    setContent(text);
    if (replaceMode) return;
    const read = frontmatterFields(text.slice(0, FRONTMATTER_HEAD_BYTES));
    const filled = { title: read.title, tags: read.tags.join(", ") };
    if (title === fromFrontmatter.current.title) setTitle(filled.title);
    if (tagsInput === fromFrontmatter.current.tags) setTagsInput(filled.tags);
    fromFrontmatter.current = filled;
  };
  const tags = () => tagsFrom(tagsInput);
  // The date a replace read, while the field still shows its day: it goes back exactly as
  // read, so a replace that leaves the field alone keeps the time of day.
  const dateAsRead = () => {
    const read = replaceMode?.sourceModifiedAt;
    return read && dayAt(read) === sourceDay ? read : "";
  };
  // What both writes send of the document's source: the link in the input and the date in
  // the field, as read or as the instant that local day starts. Neither key for an empty
  // field: the document is stored without it.
  const sourceFields = () => {
    const date = sourceDay && (dateAsRead() || dayBound(sourceDay));
    return {
      ...(sourceLink.trim() ? { source_link: sourceLink.trim() } : {}),
      ...(date ? { source_modified_at: date } : {}),
    };
  };
  // Whether the field holds a day outside the times a write stores. The three texts are
  // `toISOString()` forms of a four-digit year, so their text order is their time order. A
  // day `dayBound` cannot read, or reads as another day (a year below 100), is refused too:
  // sent, it would store the document undated or under a day the field does not show.
  const dateRefused = () => {
    if (!sourceDay || dateAsRead()) return false;
    const at = dayBound(sourceDay);
    return !at || dayAt(at) !== sourceDay || at < SOURCE_DATE_FIRST || at >= SOURCE_DATE_END;
  };
  // Pasted text left without an address is added at one made from its title.
  const madeUri = mode === "paste" && !replaceMode && !sourceUri.trim() && title.trim() ? slugify(title) : "";
  const uri = sourceUri.trim() || madeUri;
  const canSubmit =
    uri !== "" &&
    busy === null &&
    reading === null &&
    (!replaceMode || opened.revision !== null) &&
    (mode === "file" ? !!file && !verdict?.refusal : content.trim() !== "");

  // Added: the list reads again and the dialog closes, whichever line said so.
  const closeAdded = () => {
    onAdded();
    reset();
    onOpenChange(false);
  };
  // A line about the write that was sent. One whose answer named the date as ignored ends
  // by saying the date was not stored, and stays as long as a failure's line of its length.
  const say = (line: string, level: "ok" | "info") => {
    if (!dateIgnored.current) return toast(line, level);
    const whole = `${line}. ${DATE_NOT_STORED}`;
    toast(whole, "info", { durationMs: errorToastMs(whole) });
  };
  const finish = (msg: string, level: "ok" | "info" = "ok") => {
    say(msg, level);
    closeAdded();
  };
  // A write its revision guard refused: the notice says what is live. An Add's address counts
  // as taken, and "Add as" offers the next one at which no document is live.
  const showConflict = async (c: WriteConflict, signal?: AbortSignal) => {
    takenUris.current.add(c.sourceUri);
    // A failed read offers no address; the conflict is still said.
    const free = replaceMode
      ? ""
      : await liveFreeAddress(identity, typedUri.current, takenUris.current, signal).catch(() => "");
    if (signal?.aborted) return; // closed meanwhile: the dialog was reset
    setNextFree(free);
    setStep("");
    setConflict(c);
    setBusy(null);
  };

  const submitFile = async (uri: string, guard: RevisionGuard) => {
    if (!file) return;
    const adds = guard.expected_revision === 0;
    const ctrl = new AbortController();
    following.current = ctrl;
    setBusy("upload");
    try {
      // The job meets its guard only once it publishes, after the extraction: a taken address
      // or a revision written since is said before the file is sent.
      const before = await liveConflict(identity, uri, guard, ctrl.signal);
      if (before) return showConflict(before, ctrl.signal);
      const status = await ingestFile(
        identity,
        file,
        {
          source_uri: uri,
          title: title.trim(),
          description: description.trim(),
          tags: tags(),
          allow_partial: allowPartial,
          ...sourceFields(),
          ...guard,
        },
        (line, phase) => {
          setStep(line);
          setBusy(phase);
        },
        {
          signal: ctrl.signal,
          onQueued: (id, ignored) => {
            setJobId(id);
            dateIgnored.current = ignored.includes(DATE_FIELD);
          },
        },
      );
      if (status.state === "ready" || status.state === "partial") {
        const what = `${adds ? "Added" : "Replaced"} ${uri}: revision ${status.revision}`;
        if (status.state === "ready") finish(what);
        else {
          const lost = status.coverage?.lost?.length ? ` (lost: ${status.coverage.lost.join(", ")})` : "";
          finish(`${what}, partial: part of the file could not be read${lost}`, "info");
        }
        return;
      }
      if (status.error_code === "revision_conflict") {
        const late = await liveConflict(identity, uri, guard, ctrl.signal, status.error_message);
        if (late) return showConflict(late, ctrl.signal);
      }
      // The reason once, in the alert: the status line would repeat it.
      setStep("");
      setError(status.found ? `${file.name}: ${ingestStep(status)}` : "The ingest job was not found.");
    } catch (e) {
      if (ctrl.signal.aborted) return; // closed while following: the job goes on
      if (e instanceof FollowLost) {
        // Queued, but no longer heard of: say it goes on rather than offer to send it again.
        say(goesOn(uri, !adds), "info");
        reset();
        onOpenChange(false);
        return;
      }
      setFailure(failureOf(e, identity.namespace));
    }
    setBusy(null);
  };

  const submitText = async (uri: string, guard: RevisionGuard) => {
    setBusy("save");
    try {
      const r = await addKnowledge(identity, {
        source_uri: uri,
        title: title.trim(),
        description: description.trim(),
        content,
        tags: tags(),
        ...sourceFields(),
        ...guard,
      });
      const conflicted = conflictOf(uri, r);
      if (conflicted) return showConflict(conflicted);
      dateIgnored.current = (r.ignored_args ?? []).includes(DATE_FIELD);
      // Heads-up when this text duplicates an existing doc under a different source_uri.
      if (r.duplicate_of_uri && r.duplicate_of_uri !== uri) {
        toast(`Same content already in your library as "${r.duplicate_of_uri}" — keeping both`, "info");
      }
      finish(guard.expected_revision === 0 ? `Added ${uri}` : `Replaced ${uri}`);
      // The text is stored either way; what it could not track, link or serve is said as served.
      for (const line of storedWarnings(r)) toast(line, "info", { durationMs: errorToastMs(line) });
    } catch (e) {
      // Saved, with only lists and search behind: closed as after a success, not sent again.
      if (isPublicationPending(e)) {
        toastCommitted(e);
        closeAdded();
        return;
      }
      // A suite's hold is drawn above the buttons in place of the error line, and the form
      // keeps what was typed: the same text is added once results exist for its hash.
      const refused = suiteHold(e);
      setHold(refused);
      if (!refused) setFailure(failureOf(e, identity.namespace));
      setBusy(null);
    }
  };

  // Every write passes the date check here: the ways past a conflict send without `onSubmit`,
  // and the field is open again by then. Each write starts without the last one's hold and
  // conflict, so a second refusal is a new alert.
  const send = (uri: string, guard: RevisionGuard) => {
    if (dateRefused()) return setDateError(DOCUMENT_DATE_RANGE);
    setHold(null);
    setConflict(null);
    setError(null);
    dateIgnored.current = false;
    return mode === "file" ? submitFile(uri, guard) : submitText(uri, guard);
  };
  const onSubmit = async () => {
    if (!canSubmit) return;
    // The server's rules for a link and a date it stores, both checked before anything is
    // sent: one press says each that is wrong.
    const linkRefused = !!sourceLink.trim() && !displayLink(sourceLink.trim());
    const dayRefused = dateRefused();
    setDateError(dayRefused ? DOCUMENT_DATE_RANGE : null);
    if (linkRefused) {
      setHold(null);
      setError("Source link: an https link with a host and no user name, such as https://wiki.example.com/page.");
    } else if (dayRefused) {
      // The line an earlier press left is not this one's: a link it refused passes now.
      setError(null);
    }
    if (linkRefused || dayRefused) return;
    typedUri.current = uri;
    // A Replace writes over the revision opened; an Add only where no document is live.
    await send(typedUri.current, replaceMode ? overRevision(opened.revision ?? 0) : CREATE_ONLY);
  };
  // An Add's ways past a taken address: over the document live there, at the revision the
  // conflict named, or at the next free address.
  const replaceLive = ({ sourceUri: uri, current }: WriteConflict) =>
    current ? () => void send(uri, overRevision(current.revision)) : undefined;
  const addAs = (uri: string) => {
    // The field names the free address only when the write goes to it: a job is said by the field.
    if (!dateRefused()) setSourceUri(uri);
    void send(uri, CREATE_ONLY);
  };
  // The read of the revision a Replace is guarded by failed: nothing can be sent.
  const errorLine = error ?? (opened.error ? humanizeError(opened.error, { read: true }) : null);
  const openHold = failure?.openHold;

  // Closing during the upload cancels it (nothing is queued yet); the ingest call, a text
  // save and a Stop hold the dialog; once the job is followed it goes on without the dialog.
  const held = busy === "queue" || busy === "save" || stopping || batchRunning;
  const close = (v: boolean) => {
    if (held && !v) return;
    if (!v && batch && batchClose.current) {
      batchClose.current();
      return;
    }
    if (!v && busy === "follow") say(goesOn(sourceUri.trim(), !!replaceMode), "info");
    if (!v) reset();
    onOpenChange(v);
  };
  // Stop the job being followed: knowledge.ingest_cancel. One that ended meanwhile says how,
  // and one that published is added like any other.
  const stop = async () => {
    if (!jobId) return;
    // The Stop's answer decides: the follow no longer finishes the dialog on its own.
    following.current?.abort();
    setStopping(true);
    try {
      const r = await cancelIngestion(identity, jobId);
      if (stopFoundPublished(r)) onAdded();
      toast(stopped(sourceUri.trim(), r), "info");
    } catch (e) {
      // The follow is stopped and the cancel may or may not have landed.
      toastError(`Stop failed (${sourceUri.trim()} may still be extracting)`, e);
    } finally {
      setStopping(false);
      reset();
      onOpenChange(false);
    }
  };
  const readable = readableFormats(formats);
  // Pasted text needs no address of its own: the hint says the one it gets, or what makes one.
  const uriHint =
    mode !== "paste" || sourceUri.trim()
      ? ""
      : madeUri
        ? `Left empty, it is added at ${madeUri}, made from the title.`
        : "Left empty, it is made from the title: give it a title or an address.";

  return (
    <Modal
      open={open}
      onOpenChange={close}
      title={
        replaceMode ? "Replace content" : batch ? `Add documents ${batchHeading || `to ${placeName}`}` : "Add document"
      }
      description={replaceMode?.sourceUri}
      className="w-full max-w-[640px]"
    >
      {batch ? (
        <BatchUpload
          identity={identity}
          place={placeName}
          entries={batch}
          folders={droppedFolders}
          foldersLater={foldersLater && !replaceMode}
          readNote={readNote}
          tree={batchTree}
          formats={formats}
          formatsRead={formatsRead}
          tags={tagsInput}
          partial={allowPartial}
          onAdded={onAdded}
          onRunning={setBatchRunning}
          onStarted={onBatchStarted}
          onDestination={setBatchHeading}
          closeWith={(c) => {
            batchClose.current = c;
          }}
          onClose={() => {
            reset();
            onOpenChange(false);
          }}
        />
      ) : (
        <form
          onSubmit={(e) => {
            e.preventDefault();
            void onSubmit();
          }}
        >
          <div className="space-y-4">
            {outdated.length > 0 && (
              <Alert
                state="warning"
                text={
                  <span className="flex flex-wrap items-center gap-2">
                    <span>{outdatesLine(outdated)}</span>
                    {onReviewDraft && (
                      <Link
                        component="button"
                        type="button"
                        size="sm"
                        onClick={() => onReviewDraft(outdated[0].draft_id)}
                      >
                        {docsText("ui.callout.review_draft")}
                      </Link>
                    )}
                  </span>
                }
              />
            )}
            <Tabs
              value={mode}
              onValueChange={(v) => busy === null && reading === null && setMode(v === "paste" ? "paste" : "file")}
            >
              <Tabs.TriggersList aria-label="How to add it">
                <TabTrigger value="file">Upload a file</TabTrigger>
                <TabTrigger value="paste">Paste text</TabTrigger>
              </Tabs.TriggersList>
              <Tabs.Content value="file" className="space-y-2 pt-4">
                <input
                  aria-label="Choose a file to upload"
                  ref={fileRef}
                  type="file"
                  multiple={!replaceMode}
                  className="hidden"
                  onChange={(e) => {
                    onPickFiles(Array.from(e.target.files ?? []));
                    e.target.value = ""; // the same files picked again still fire
                  }}
                />
                {canPickFolder && !replaceMode && tree && (
                  <input
                    aria-label="Choose a folder to upload"
                    ref={(el) => {
                      folderRef.current = el;
                      // React passes no `webkitdirectory`: set it on the element.
                      el?.setAttribute("webkitdirectory", "");
                    }}
                    type="file"
                    className="hidden"
                    onChange={(e) => {
                      try {
                        const { picked, skips } = pickedFolder(Array.from(e.target.files ?? []));
                        onPickEntries(picked, skips, tree);
                      } catch (err) {
                        setError(err instanceof FolderTooLarge ? err.message : humanizeError(err));
                      }
                      e.target.value = "";
                    }}
                  />
                )}
                <DropZone
                  data-testid="add-doc-drop"
                  busy={busy !== null || reading !== null}
                  onDrop={(e) => onDropped(captureFileDrop(e.dataTransfer))}
                >
                  {file && verdict && <PickedFile file={file} verdict={verdict} />}
                  <div className="flex flex-wrap items-center justify-center gap-2">
                    {!replaceMode && (
                      <span className="drop-hint text-sm text-text-muted">
                        {tree ? "Drop files or folders here, or" : "Drop files here, or"}
                      </span>
                    )}
                    <Button
                      type="secondary"
                      htmlType="button"
                      iconLeft="upload"
                      disabled={busy !== null || reading !== null}
                      onClick={() => fileRef.current?.click()}
                    >
                      {file ? "Choose another file" : replaceMode ? "Choose the new file" : "Choose files"}
                    </Button>
                    {canPickFolder && !replaceMode && tree && (
                      <Button
                        type="secondary"
                        htmlType="button"
                        iconLeft="folder-closed"
                        disabled={busy !== null || reading !== null}
                        onClick={() => folderRef.current?.click()}
                      >
                        Choose a folder
                      </Button>
                    )}
                  </div>
                </DropZone>
                {/* Always on the page, so a screen reader hears the line when it comes. */}
                <p aria-live="polite" className="text-sm empty:mb-0">
                  {namesDecisions ? docsText("ui.write.upload_decisions") : ""}
                </p>
                {namesDecisions && file && (
                  <Button
                    type="secondary"
                    htmlType="button"
                    disabled={busy !== null || reading !== null}
                    onClick={() => void pasteInstead(file)}
                  >
                    {docsText("ui.write.paste_instead")}
                  </Button>
                )}
                <p className="text-xs text-text-muted">
                  The server reads the file{readable ? ` (${readable})` : ""}; its text shows in the Library once the
                  ingest publishes.
                </p>
                {verdict?.refusal && <Alert role="alert" state="danger" text={verdict.refusal} />}
                {note && <Alert state="info" text={note} />}
                {/* Always on the page, so a screen reader hears its first line. */}
                <p aria-live="polite" className="text-sm text-text-muted empty:mb-0">
                  {reading === null ? "" : `Reading the folder… ${reading} file${reading === 1 ? "" : "s"}`}
                </p>
                <AllowPartial checked={allowPartial} onChange={setAllowPartial} disabled={busy !== null} />
              </Tabs.Content>
              <Tabs.Content value="paste" className="pt-4">
                {readsNoFiles && (
                  <p className="mb-2 text-sm text-text-muted">
                    This deployment reads no document files yet: paste the document's text.
                  </p>
                )}
                <TextAreaField
                  id="add-doc-content"
                  disabled={busy !== null}
                  label="Content"
                  value={content}
                  onChange={onContent}
                  placeholder="Paste the document text here. Loom chunks + embeds on upload."
                  rows={10}
                />
                <div className="mt-1 text-xs text-text-muted tabular">{content.length.toLocaleString()} chars</div>
              </Tabs.Content>
            </Tabs>
            {/* Locked in Replace mode, so the new content is the document's next revision
              rather than a second document under another URI. */}
            {!replaceMode && (
              <div>
                <TextField
                  id="add-doc-source-uri"
                  disabled={busy !== null}
                  label="Source URI (stable identifier the agent cites — a path, URL, or slug)"
                  value={sourceUri}
                  onChange={setSourceUri}
                  placeholder="docs/getting-started/quickstart.md"
                  aria-describedby={uriHint ? "add-doc-source-uri-hint" : undefined}
                />
                {uriHint && (
                  <p id="add-doc-source-uri-hint" className="mt-1 text-xs text-text-muted">
                    {uriHint}
                  </p>
                )}
              </div>
            )}
            <TextField
              id="add-doc-title"
              disabled={busy !== null}
              label={
                mode === "paste"
                  ? "Title (shown in the Library list)"
                  : "Title (optional — overrides filename in the Library list)"
              }
              value={title}
              onChange={setTitle}
              placeholder="Onboarding guide"
            />
            <TextAreaField
              id="add-doc-description"
              disabled={busy !== null}
              label="Description (optional — one-line summary; improves retrieval and shows in the Library list)"
              value={description}
              onChange={setDescription}
              placeholder="What's in this document, in one or two sentences."
              rows={2}
            />
            <TextField
              id="add-doc-tags"
              disabled={busy !== null}
              label="Tags (comma-separated, optional)"
              value={tagsInput}
              onChange={setTagsInput}
              placeholder="reference, work"
            />
            <TextField
              id="add-doc-source-link"
              disabled={busy !== null}
              label="Source link (optional — the https address the document came from)"
              value={sourceLink}
              onChange={setSourceLink}
              placeholder="https://wiki.example.com/page"
            />
            <div>
              <Label htmlFor="add-doc-source-date" className="mb-1 block">
                {DOCUMENT_DATE}
              </Label>
              <input
                id="add-doc-source-date"
                type="date"
                value={sourceDay}
                disabled={busy !== null}
                aria-invalid={dateError ? true : undefined}
                aria-describedby={
                  dateError ? "add-doc-source-date-hint add-doc-source-date-error" : "add-doc-source-date-hint"
                }
                onChange={(e) => {
                  setSourceDay(e.target.value);
                  setDateError(null);
                }}
              />
              <p id="add-doc-source-date-hint" className="mt-1 text-xs text-text-muted">
                {DOCUMENT_DATE_HINT}
              </p>
              {dateError && (
                <p id="add-doc-source-date-error" role="alert" className="mt-1 text-xs text-danger">
                  {dateError}
                </p>
              )}
            </div>
            <IngestProgress step={step} />
            {errorLine && (
              <Alert
                role="alert"
                state="danger"
                text={
                  openHold ? (
                    <div className="flex flex-col items-start gap-1.5">
                      <p className="m-0">{errorLine}</p>
                      <Button
                        type="secondary"
                        htmlType="button"
                        onClick={() => {
                          // The header's dialog outlives the page it opened over.
                          close(false);
                          openHold.run();
                        }}
                      >
                        {openHold.label}
                      </Button>
                    </div>
                  ) : (
                    errorLine
                  )
                }
              />
            )}
            {shownConflict && (
              <WriteConflictNotice
                act={replaceMode ? "replace" : "add"}
                conflict={shownConflict}
                atOpen={!conflict}
                unsaved={mode === "paste" ? content : undefined}
                onReload={replaceMode && onReload ? () => onReload(!!shownConflict.current) : undefined}
                onReplace={replaceMode ? undefined : replaceLive(shownConflict)}
                addAs={nextFree ? { uri: nextFree, add: () => addAs(nextFree) } : undefined}
              />
            )}
            {/* The hold is the pasted text's: a file's job words its own in the line above, and
                an error line is drawn alone. */}
            {hold && !error && mode === "paste" && (
              <PastedTextHold hold={hold} scope={identity} placeRole={placeRole} retry={replaceMode ? "save" : "add"} />
            )}
          </div>
          <ModalFooter>
            <Button type="secondary" htmlType="button" disabled={held} onClick={() => close(false)}>
              {busy === "follow" ? "Close" : "Cancel"}
            </Button>
            {busy === "follow" && jobId && (
              <Button
                type="danger"
                htmlType="button"
                loading={stopping}
                disabled={stopping}
                onClick={() => void stop()}
              >
                Stop ingestion
              </Button>
            )}
            <Button type="primary" htmlType="submit" disabled={!canSubmit} loading={busy !== null}>
              {replaceMode ? "Save changes" : mode === "file" ? "Upload" : "Add"}
            </Button>
          </ModalFooter>
        </form>
      )}
    </Modal>
  );
}

/** A suite's hold on the pasted text. Who is told to record results and offered the suite's
 *  page and the text's cases: an administrator of the place the document goes to. On a
 *  namespace that is the dashboard's role read. On a shared collection it is the
 *  collection's own role: the server reaches a collection through its grants alone, so an
 *  admin claim administers none, and a role held through a parent or a group is in no
 *  other read. The role is `placeRole`'s when that is this collection's row: the Library
 *  hands the row it lists for the place, and it lists past the first page of
 *  `collection.list`. Otherwise it is the row of the shared first page of
 *  `collection.list`, which is read only then. A row neither handed nor listed, or not
 *  read yet, is not an administrator's. Mounted with the hold, so a dialog that meets none
 *  reads no role. */
function PastedTextHold({
  hold,
  scope,
  placeRole,
  retry,
}: {
  hold: SuiteHold;
  scope: Scope;
  placeRole?: Pick<CollectionEntry, "namespace" | "role">;
  retry: "save" | "add";
}) {
  const collection = suitesCollection(scope.namespace);
  const reason = useOpReason("knowledge.suites.get", scope.namespace);
  const handed = collection && placeRole?.namespace === collection ? placeRole : null;
  const rows = useSharedCollections(collection && !handed ? scope.org : null);
  const row = handed ?? rows?.find((c) => c.namespace === collection);
  const admin = collection ? row?.role === "admin" : reason === null;
  return <SuiteHoldNotice hold={hold} scope={scope} admin={admin} retry={retry} />;
}

/** What a Stop came to: a running job only stops before it publishes, and one that ended
 *  or published meanwhile stays as it is. */
function stopped(uri: string, r: IngestCancelResult): string {
  if (!r.found) return `${uri} has no ingestion to stop`;
  if (r.cancelled) return r.state === "processing" ? `Stopping ${uri} before it publishes` : `Stopped ${uri}`;
  if (stopFoundPublished(r)) return `${uri} was already added`;
  if (r.state === "failed") return `${uri} had already failed`;
  return `${uri} was already stopped`;
}
