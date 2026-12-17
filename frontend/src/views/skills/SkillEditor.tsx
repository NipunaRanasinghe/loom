// The editor of a skill's SKILL.md. It works like an agent's save: it names the revision it
// opened, and when someone saved in between, their text is shown beside the person's to
// merge before saving again on top of it. A save stores a draft that waits for review:
// nothing is published. A revision that names what it was built from shows those entries:
// a save keeps the ones left checked, and the dialog says which ones it cannot carry. A run
// or a memory of the skill's namespace is cited by its id, and a save names it after the
// entries kept. A save carries the note typed under them. A new skill started from memories
// opens on the text built from them, with them as its evidence.
import { useEffect, useRef, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { TextAreaField } from "@clickhouse/click-ui/TextAreaField";
import {
  checkSkill,
  evidencePosition,
  getLatestSkill,
  getSkill,
  revisionText,
  saveSkill,
  savedAt,
  SKILL_EVIDENCE_MAX,
  type SkillCheckResponse,
  type SkillDetail,
  type SkillEvidence,
  type SkillEvidenceEntry,
  type SkillFile,
  type SkillNote,
} from "../../api";
import { confirmAction } from "../../components/ConfirmDialog";
import { errorToastMs, toast } from "../../components/Toast";
import { Alert, Loading, Unavailable } from "../../components/ui";
import { BusyButton } from "../../components/ui/BusyButton";
import { Modal, ModalFooter } from "../../components/ui/Modal";
import { humanizeError } from "../../lib/errorWords";
import { useAbortableEffect, useMounted } from "../../lib/hooks";
import { CITE_FULL, CITE_REMOVE, CITE_UNADDED, citeRefused, citeRemoveLabel, NOTE_ON_SAVE } from "../../lib/skillWords";
import { useIdentity, useStore } from "../../lib/state";
import { accepts, CheckLists, MAX_FILE_CHARS } from "./CheckFolder";
import { CiteEvidence } from "./CiteEvidence";
import { entriesCount, isAvailable, kindLabel, withheldCount } from "./EvidencePanel";
import type { SkillSeed } from "./fromMemories";
import { checkNote, NoteField } from "./NoteField";
import { lowerFirst, reviewLine, revisionLine, savedToast } from "./revision";
import { CheckedListing } from "./SessionListing";

/** How long after the last keystroke the text is checked. */
const CHECK_DEBOUNCE_MS = 400;
/** The package's main file, which the editor edits. */
const SKILL_FILE = "SKILL.md";

/** A new skill starts from the two frontmatter fields every skill needs. */
const STARTER = `---
name:
description:
---

`;

/** What a revision names as what it was built from, as its read answered it: the
 *  revision, the entries in namespaces the reader may read, how many entries the revision
 *  names in all, and whether an entry was left out of the answer. An entry of a new skill
 *  started from memories carries its memory's key. */
interface Cited {
  revision: number;
  entries: (SkillEvidenceEntry & { memoryKey?: string })[];
  count: number;
  withheld: boolean;
}

/** The revision the text is saved on top of: the skill it was read from (null for a new
 *  one, which no read answered), its number (0 for a skill the namespace does not hold),
 *  who saved it and when, its SKILL.md, its other files, which a save carries as they
 *  are, and the evidence it names. */
interface Base {
  name: string | null;
  revision: number;
  author: string;
  savedAt: string | null;
  content: string;
  files: SkillFile[];
  cited: Cited;
}

const NEW: Base = {
  name: null,
  revision: 0,
  author: "",
  savedAt: null,
  content: STARTER,
  files: [],
  cited: { revision: 0, entries: [], count: 0, withheld: false },
};

/** A new skill started from memories: the text built from them, and each as an entry the
 *  save names. The server read every one of them to build the text, so each exists. */
function seeded(seed: SkillSeed): Base {
  const entries = seed.entries.map((e, i) => ({ ...e, position: i + 1, available: true }));
  return { ...NEW, content: seed.text, cited: { revision: 0, entries, count: entries.length, withheld: false } };
}

/** What a seeded editor says under its first line: how many memories the text was built
 *  from, the ones left out, and whose copy the text is. */
function SeedNote({ seed, namespace }: { seed: SkillSeed; namespace: string }) {
  const one = seed.entries.length === 1;
  return (
    <div className="space-y-1 text-xs text-text-muted wrap-anywhere">
      <p className="m-0">
        {one
          ? `Started from 1 memory of ${namespace}. It is named as the draft's evidence.`
          : `Started from ${seed.entries.length} memories of ${namespace}. They are named as the draft's evidence.`}
      </p>
      {seed.leftOut && <p className="m-0">{seed.leftOut}</p>}
      <p className="m-0">
        The draft's text is a copy that {namespace} owns. Erasing a memory it was built from blocks the draft until it
        is saved again, and does not change the text.
      </p>
    </div>
  );
}

function baseOf(detail: SkillDetail): Base {
  const { content, files } = revisionText(detail);
  const revision = detail.revision ?? 0;
  return {
    name: detail.name,
    revision,
    author: detail.author ?? "",
    savedAt: savedAt(detail, revision),
    content,
    files: files.map((f) => ({ path: f.path, text: f.text })),
    cited: {
      revision,
      entries: detail.evidence ?? [],
      count: detail.evidence_count ?? 0,
      withheld: detail.evidence_withheld ?? false,
    },
  };
}

/** An entry the person cited by its id in this dialog. `refused` marks one the answer of
 *  the last save refused. */
type Added = SkillEvidence & { refused?: boolean };

/** Whether two entries name one row. */
const sameRow = (a: SkillEvidence, b: SkillEvidence) =>
  a.kind === b.kind && a.namespace === b.namespace && a.id === b.id;

/** The cited entries a save names: the ones the revision cites that exist and were left
 *  checked. Null for a revision that names none: its save sends no evidence unless the
 *  person added an entry. `dropped` holds the positions the person unchecked. */
function keptEvidence(cited: Cited, dropped: ReadonlySet<number>): SkillEvidence[] | null {
  if (cited.count <= 0) return null;
  return cited.entries
    .filter((e) => isAvailable(e) && !dropped.has(e.position))
    .map((e) => ({ kind: e.kind, namespace: e.namespace, id: e.id }));
}

/** The server's check of the text now in the editor with the files of `base`, or why
 *  there is none. */
type Checked = { text: string; base: Base } & ({ report: SkillCheckResponse } | { error: unknown });

/**
 * The editor dialog. With a `name` it opens the latest revision of that skill; with none
 * it starts a new one, from the starter text or, with a `seed`, from the text built from
 * memories, which the save names as the draft's evidence. `onClose` gets whether the page
 * is to read again: a draft was saved, a conflict named a revision the page has not read,
 * or the save answered a revision the editor did not open.
 */
export function SkillEditor({
  namespace,
  name,
  seed,
  onClose,
}: {
  namespace: string;
  name: string | null;
  seed?: SkillSeed;
  onClose: (saved: boolean) => void;
}) {
  const { org } = useIdentity();
  const whoami = useStore((s) => s.whoami);
  const navigate = useStore((s) => s.navigate);
  // A seed starts a new skill only: an existing one opens on its latest revision.
  const from = name === null ? seed : undefined;
  const [start] = useState<Base | null>(() => (name !== null ? null : from ? seeded(from) : NEW));
  const [base, setBase] = useState<Base | null>(start);
  const [text, setText] = useState(start?.content ?? "");
  // The text the editor opened with: anything else is unsent work.
  const [opened, setOpened] = useState(start?.content ?? "");
  // The positions of the cited entries the person unchecked: the next save leaves them out.
  const [dropped, setDropped] = useState<ReadonlySet<number>>(new Set());
  // The entries the person cited by id, in the order added: the next save names them after
  // the ones kept.
  const [added, setAdded] = useState<Added[]>([]);
  // The id field's text: an id typed and not added is unsent work the save would leave out.
  const [citeId, setCiteId] = useState("");
  const citeButton = useRef<HTMLButtonElement>(null);
  const [note, setNote] = useState("");
  const [loadError, setLoadError] = useState<unknown>(null);
  const [missing, setMissing] = useState(false);
  const [checked, setChecked] = useState<Checked | null>(null);
  // After a conflict: the skill the save named. `base` is then its latest revision, shown
  // beside the text, or revision 0 when the namespace holds no such skill.
  const [conflict, setConflict] = useState<string | null>(null);
  // After a seeded draft's conflict: how many entries the revision that holds the name
  // cites. The next save names the seed's memories and none of them.
  const [heldCites, setHeldCites] = useState(0);
  // A conflict named a revision the page has not read, whether or not it was read here.
  const stale = useRef(false);
  const [busy, setBusy] = useState(false);
  const [refusals, setRefusals] = useState<SkillNote[]>([]);
  const [saveError, setSaveError] = useState<string | null>(null);
  const mounted = useMounted();

  useAbortableEffect(
    async (signal, live) => {
      if (name === null) return;
      try {
        const latest = await getLatestSkill({ org, namespace }, name, {
          includeFiles: true,
          includeEvidence: true,
          signal,
        });
        if (!live()) return;
        if (!latest.found || !latest.revision) return setMissing(true);
        const read = baseOf(latest);
        setBase(read);
        setText(read.content);
        setOpened(read.content);
      } catch (e) {
        if (live()) setLoadError(e);
      }
    },
    [org, namespace, name],
  );

  // The check runs when the editor opens, and again a moment after the last keystroke. Its
  // answer is kept with the text and the revision it was asked for: a save reads it only
  // while both are still the editor's.
  const typed = useRef(false);
  useEffect(() => {
    if (base === null) return;
    const run = new AbortController();
    const files = filesOf(base, text);
    const timer = window.setTimeout(
      () => {
        checkSkill({ org, namespace }, files, { signal: run.signal })
          .then((report) => !run.signal.aborted && setChecked({ text, base, report }))
          .catch((error) => !run.signal.aborted && setChecked({ text, base, error }));
      },
      typed.current ? CHECK_DEBOUNCE_MS : 0,
    );
    typed.current = false;
    return () => {
      window.clearTimeout(timer);
      run.abort();
    };
  }, [org, namespace, base, text]);

  const noted = checkNote(note);
  // An entry taken out, an entry added and a note are unsent work, as typed text is.
  const dirty = base !== null && (text !== opened || dropped.size > 0 || added.length > 0 || noted.note !== "");
  // Leaving the page with unsent work drops it: the browser asks first.
  useEffect(() => {
    if (!dirty) return;
    const warn = (e: BeforeUnloadEvent) => e.preventDefault();
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, [dirty]);

  const close = async () => {
    if (busy) return;
    if (dirty) {
      const discard = await confirmAction({
        title: "Discard changes?",
        message: "Your changes are not saved.",
        confirmLabel: "Discard",
        cancelLabel: "Keep editing",
        danger: true,
      });
      if (!discard) return;
    }
    onClose(stale.current);
  };

  // The answer for the text and the revision in the editor now; an older one says nothing.
  const current = checked !== null && checked.text === text && checked.base === base ? checked : null;
  const report = current && "report" in current ? current.report : null;
  const checkError = current && "error" in current ? current.error : null;
  const kept = base === null ? null : keptEvidence(base.cited, dropped);
  // How many entries the next save names: the server takes no more than its bound.
  const cites = (kept?.length ?? 0) + added.length;
  const saveReason =
    whyNot(report, checkError, base?.name ?? null) ??
    noted.reason ??
    (citeId.trim() ? CITE_UNADDED : null) ??
    (cites > SKILL_EVIDENCE_MAX ? CITE_FULL : null);

  const save = async () => {
    if (base === null || saveReason || busy) return;
    setBusy(true);
    setRefusals([]);
    setSaveError(null);
    // The marks of the save before are of a list this save no longer sends.
    const sent: SkillEvidence[] = added.map(({ kind, namespace, id }) => ({ kind, namespace, id }));
    setAdded(sent);
    try {
      // A revision that named evidence is saved with the entries kept, an empty list when
      // none is; one that named none is saved without the field. The entries added follow
      // the ones kept.
      const evidence = sent.length > 0 ? [...(kept ?? []), ...sent] : kept;
      const opts = { ...(evidence ? { evidence } : {}), ...(noted.note ? { note: noted.note } : {}) };
      const answer =
        evidence || noted.note
          ? await saveSkill({ org, namespace }, filesOf(base, text), base.revision, opts)
          : await saveSkill({ org, namespace }, filesOf(base, text), base.revision);
      if (!mounted.current) return;
      if (answer.conflict) {
        stale.current = true;
        // The skill's latest revision is not the one this text was written on: a save or
        // a delete since it was read, or a new skill under a name the namespace holds.
        // The text stays, and the next save is on top of what the answer names.
        const latest = answer.current?.revision ?? 0;
        if (latest === 0) {
          // No revision is left: the next save starts the skill, with the files carried.
          setBase({ ...base, revision: 0, author: "", savedAt: null });
          setConflict(answer.name);
          return;
        }
        const newer = await getSkill(
          { org, namespace },
          { name: answer.name, kind: "team" },
          { revision: latest, history: true, includeFiles: true, includeEvidence: true },
        );
        if (!mounted.current) return;
        if (newer.found && from) {
          // The text is still the one built from the memories: the next save names them,
          // and the dialog says how many entries of the held revision it leaves out.
          const held = baseOf(newer);
          setBase({ ...held, cited: base.cited });
          setHeldCites(held.cited.count);
          setConflict(answer.name);
        } else if (newer.found) {
          // The entries shown are the newer revision's: the selection starts again from them,
          // and an entry the person added that it already cites is listed once, as its own.
          const theirs = baseOf(newer);
          setBase(theirs);
          setDropped(new Set());
          setAdded(sent.filter((entry) => !theirs.cited.entries.some((cited) => sameRow(cited, entry))));
          setConflict(answer.name);
        } else {
          // What an earlier conflict showed is no longer the latest revision.
          setConflict(null);
          setSaveError(`The latest revision of ${answer.name} is revision ${latest}, and it could not be read.`);
        }
        return;
      }
      if ((answer.refusals ?? []).length > 0) {
        // A refusal that names the place of an added entry in the list sent is drawn under
        // that entry. Any other keeps the server's words: a kept entry may be in a namespace
        // where this dialog's sentence would be false.
        const first = (kept?.length ?? 0) + 1;
        const placed = (r: SkillNote) => {
          const at = evidencePosition(r);
          return at >= first && at < first + sent.length ? at - first : -1;
        };
        const marked = new Set(answer.refusals.map(placed).filter((i) => i >= 0));
        setAdded(sent.map((entry, i) => (marked.has(i) ? { ...entry, refused: true } : entry)));
        return setRefusals(answer.refusals.filter((r) => placed(r) < 0));
      }
      // A server one release behind stores the revision and none of its evidence.
      const unrecorded = answer.written && evidence !== null && (answer.ignored_args ?? []).includes("evidence");
      if (unrecorded) {
        // Two sentences to read: the toast stays as long as a failure's line of that length.
        const line = `Saved revision ${answer.revision} of ${answer.name} as a draft. This server did not record its evidence: it is one release behind.`;
        toast(line, "info", { durationMs: errorToastMs(line) });
      } else if (answer.written) savedToast(answer, namespace, navigate);
      else toast("No change to save", "ok");
      // A conflict, or an answer at a revision the editor did not open, is a skill the page
      // has not read.
      onClose(answer.written || stale.current || answer.revision !== base.revision);
    } catch (e) {
      if (mounted.current) setSaveError(humanizeError(e));
    } finally {
      if (mounted.current) setBusy(false);
    }
  };

  return (
    <Modal
      open
      onOpenChange={(o) => {
        if (!o) void close();
      }}
      title={name === null ? "New skill" : `Edit ${name}`}
      className="w-full max-w-[860px]"
    >
      {loadError !== null && <Alert role="alert" state="danger" text={humanizeError(loadError, { read: true })} />}
      {missing && <Alert role="status" state="info" text="No skill with this name on this server." />}
      {base === null && loadError === null && !missing && <Loading label="Loading the skill" />}
      {base !== null && (
        <form
          onSubmit={(e) => {
            e.preventDefault();
            void save();
          }}
        >
          <div className="space-y-4">
            <p className="m-0 text-xs text-text-muted">
              {base.revision === 0
                ? `A new skill in ${namespace}. Its name is the name in the text.`
                : revisionLine(base.revision, base.author, base.savedAt)}
              {base.files.length > 0 &&
                ` ${base.files.length === 1 ? "1 other file is" : `${base.files.length} other files are`} saved with it, unchanged. To change one, import the folder.`}
            </p>
            {from && <SeedNote seed={from} namespace={namespace} />}
            {conflict !== null && base.revision === 0 && (
              <Alert
                role="alert"
                state="warning"
                text={`There is no skill named ${conflict} in ${namespace} now. Nothing was saved: save again to start it as a new skill.`}
              />
            )}
            {conflict !== null && base.revision > 0 && (
              <>
                <Alert
                  role="alert"
                  state="warning"
                  text={`The latest revision of ${conflict} is ${lowerFirst(revisionLine(base.revision, base.author, base.savedAt))}. Merge it into your text, then save again.`}
                />
                {heldCites > 0 && (
                  <p className="m-0 text-xs text-text-muted">
                    Revision {base.revision} cites {entriesCount(heldCites)}; a draft started from memories cites those
                    memories instead.
                  </p>
                )}
                <section
                  aria-label={`Revision ${base.revision}`}
                  // biome-ignore lint/a11y/noNoninteractiveTabindex: the text scrolls in this box, and the keyboard scrolls it only once it has focus
                  tabIndex={0}
                  className="max-h-[30vh] overflow-auto rounded border border-border"
                >
                  <pre
                    data-testid="skill-newer"
                    className="m-0 whitespace-pre-wrap break-words p-3 font-mono text-xs text-text"
                  >
                    {base.content}
                  </pre>
                </section>
              </>
            )}
            <TextAreaField
              id="skill-editor-text"
              label={SKILL_FILE}
              value={text}
              onChange={(value) => {
                typed.current = true;
                setText(value);
              }}
              rows={16}
              maxLength={MAX_FILE_CHARS}
              className="font-mono"
            />
            {checkError !== null && (
              <Alert
                role="alert"
                state="danger"
                text={
                  <>
                    <strong>The text was not checked.</strong> {humanizeError(checkError, { read: true })}
                  </>
                }
              />
            )}
            {report !== null && <CheckedListing report={report} />}
            {report !== null && <CheckLists report={report} refused="Blocks saving" />}
            {current === null && <Loading label="Checking the text" layout="inline" />}
            <div className="space-y-2">
              <CitedEvidence
                cited={base.cited}
                dropped={dropped}
                added={added}
                disabled={busy}
                onToggle={(position, keep) =>
                  setDropped((held) => {
                    const next = new Set(held);
                    if (keep) next.delete(position);
                    else next.add(position);
                    return next;
                  })
                }
                onRemove={(entry) => {
                  setAdded((held) => held.filter((e) => e !== entry));
                  // The button pressed leaves with its line.
                  citeButton.current?.focus();
                }}
              />
              <CiteEvidence
                namespace={namespace}
                typed={citeId}
                onTyped={setCiteId}
                busy={busy}
                full={cites >= SKILL_EVIDENCE_MAX}
                cites={(kind, id) => [...base.cited.entries, ...added].some((e) => sameRow(e, { kind, namespace, id }))}
                onAdd={(entry) => setAdded((held) => [...held, entry])}
                opener={citeButton}
              />
            </div>
            <NoteField id="skill-editor-note" value={note} onChange={setNote} helper={NOTE_ON_SAVE} busy={busy} />
            {(refusals.length > 0 || saveError !== null) && (
              <Alert
                role="alert"
                state="danger"
                text={
                  <>
                    <strong>The draft was not saved.</strong> {saveError ?? refusals.map((r) => r.message).join(" ")}
                  </>
                }
              />
            )}
            <p className="m-0 text-xs text-text-muted wrap-anywhere">{reviewLine(whoami, namespace)}</p>
          </div>
          <ModalFooter>
            <Button type="secondary" htmlType="button" disabled={busy} onClick={() => void close()}>
              Cancel
            </Button>
            <Unavailable reason={saveReason}>
              <BusyButton type="primary" htmlType="submit" busy={busy}>
                Send for review
              </BusyButton>
            </Unavailable>
          </ModalFooter>
        </form>
      )}
      {base === null && (
        <ModalFooter>
          <Button type="secondary" htmlType="button" onClick={() => onClose(false)}>
            Close
          </Button>
        </ModalFooter>
      )}
    </Modal>
  );
}

/** Why an entry whose row is gone cannot be kept, after the entry's own words. */
const GONE_REASON = " gone: a draft cannot cite it";

/** The evidence the next save names: one checkbox an entry the revision under the text
 *  cites and the reader was answered, then one line an entry the person added, with a
 *  button that removes it, and what a save from here cannot carry. An entry whose row is
 *  gone stays in view, unchecked, with why: the server refuses a save that cites a row that
 *  does not exist. An added entry the last save's answer refused says so under its line. A
 *  revision that names none, with nothing added, draws nothing. */
function CitedEvidence({
  cited,
  dropped,
  added,
  disabled,
  onToggle,
  onRemove,
}: {
  cited: Cited;
  dropped: ReadonlySet<number>;
  added: Added[];
  disabled: boolean;
  onToggle: (position: number, keep: boolean) => void;
  onRemove: (entry: Added) => void;
}) {
  const withheld = cited.withheld ? withheldCount(cited.count, cited.entries.length) : 0;
  const gone = cited.entries.filter((e) => !isAvailable(e)).length;
  return (
    <>
      {(cited.entries.length > 0 || added.length > 0) && (
        <fieldset className="m-0 min-w-0 space-y-2 border-0 p-0">
          <legend className="mb-1 p-0 text-sm font-semibold">Evidence this draft cites</legend>
          {cited.entries.map((entry) => (
            <Checkbox
              key={entry.position}
              checked={isAvailable(entry) && !dropped.has(entry.position)}
              disabled={disabled || !isAvailable(entry)}
              onCheckedChange={(c) => onToggle(entry.position, c === true)}
              // The control's name is the label's words: Click UI names it from a string label only.
              aria-label={`${kindLabel(entry.kind)} ${entry.namespace} ${entry.memoryKey ? `${entry.memoryKey} ` : ""}${entry.id}${isAvailable(entry) ? "" : GONE_REASON}`}
              label={
                <span className="wrap-anywhere">
                  {kindLabel(entry.kind)} <span className="font-mono text-xs">{entry.namespace}</span>{" "}
                  {entry.memoryKey && <span className="font-mono text-xs">{entry.memoryKey} </span>}
                  <span className="font-mono text-xs">{entry.id}</span>
                  {!isAvailable(entry) && <span className="text-text-muted">{GONE_REASON}</span>}
                </span>
              }
            />
          ))}
          {added.map((entry) => (
            <div key={`${entry.kind}:${entry.id}`} className="space-y-1">
              <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
                <span className="wrap-anywhere">
                  {kindLabel(entry.kind)} <span className="font-mono text-xs">{entry.namespace}</span>{" "}
                  <span className="font-mono text-xs">{entry.id}</span>
                </span>
                <Button
                  type="secondary"
                  htmlType="button"
                  disabled={disabled}
                  aria-label={citeRemoveLabel(kindLabel(entry.kind), entry.id)}
                  onClick={() => onRemove(entry)}
                >
                  {CITE_REMOVE}
                </Button>
              </div>
              {entry.refused && (
                <div role="alert" className="text-xs text-danger">
                  {citeRefused(kindLabel(entry.kind))}
                </div>
              )}
            </div>
          ))}
        </fieldset>
      )}
      {withheld > 0 && (
        <p className="m-0 text-xs text-text-muted">
          {entriesCount(withheld)} of revision {cited.revision} {withheld === 1 ? "is" : "are"} in namespaces you cannot
          read. A save from here will not carry {withheld === 1 ? "it" : "them"}.
        </p>
      )}
      {gone > 0 && (
        <p className="m-0 text-xs text-text-muted">
          {entriesCount(gone)} no longer {gone === 1 ? "exists" : "exist"}. A save from here will not carry{" "}
          {gone === 1 ? "it" : "them"}.
        </p>
      )}
    </>
  );
}

/** The files a check and a save take: the text as `SKILL.md`, then the revision's other
 *  files as they were read. */
function filesOf(base: Base, text: string): SkillFile[] {
  return [{ path: SKILL_FILE, text }, ...base.files];
}

/** Why the text cannot be saved now, or null: a save is offered only on a check of this
 *  text that names no refusal. `name` is the skill the revision under the text was read
 *  from, null for a new one. */
function whyNot(report: SkillCheckResponse | null, checkError: unknown, name: string | null): string | null {
  if (checkError !== null) return "The text could not be checked, so it cannot be saved.";
  if (report === null) return "The text is still being checked.";
  if (!accepts(report)) return "The check refuses the text: see Blocks saving.";
  // A draft is saved under the name in its text: another name would save another skill,
  // on this one's revision and with this one's files.
  if (name !== null && report.name !== name) return `The name in the text must stay ${name}.`;
  return null;
}
