// Import a folder: the browser reads a picked folder, the server checks it, the dialog names
// the revision a save would replace, and only then can the folder be saved, as a draft and
// with its files as they were read, and with the note typed under the check. A folder names
// no evidence: the dialog says so when the revision it replaces names some.
import { useEffect, useRef, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { checkSkill, getLatestSkill, saveSkill, savedAt, type SkillCheckResponse, type SkillFile } from "../../api";
import { toast } from "../../components/Toast";
import { Alert, Loading, Unavailable } from "../../components/ui";
import { BusyButton } from "../../components/ui/BusyButton";
import { Modal, ModalFooter } from "../../components/ui/Modal";
import { callReason } from "../../lib/callReason";
import { humanizeError } from "../../lib/errorWords";
import { useNamespaceRoleRead } from "../../lib/namespaceRole";
import { isOpAbsent } from "../../lib/opAbsent";
import { NOTE_ON_SAVE } from "../../lib/skillWords";
import { useIdentity, useStore } from "../../lib/state";
import { accepts, canPickFolder, CheckLists, LeftOut, readFolder, Stopped } from "./CheckFolder";
import { entriesCount } from "./EvidencePanel";
import { checkNote, NoteField } from "./NoteField";
import { NotServed } from "./NotServed";
import { lowerFirst, reviewLine, revisionLine, savedToast } from "./revision";

/** The latest revision of the skill the folder names: what a save replaces. A revision of
 *  0 is a skill the namespace does not hold. `cites` is how many runs and memories that
 *  revision names as what it was built from. */
type Replaces =
  | { phase: "reading" }
  | { phase: "read"; revision: number; author: string; savedAt: string | null; cites: number }
  | { phase: "failed"; error: unknown };

type Import =
  | { phase: "reading" }
  | { phase: "stopped"; message: string }
  | { phase: "checking"; leftOut: string[] }
  | { phase: "failed"; error: unknown; leftOut: string[] }
  | { phase: "checked"; files: SkillFile[]; report: SkillCheckResponse; leftOut: string[]; replaces: Replaces | null };

/** The page's "Import a folder" button, its folder picker and the dialog that saves the
 *  folder to the namespace the header shows. It stays in view with its reason for an
 *  account that cannot save there. `onSaved` runs once a save answers a revision the
 *  dialog did not read: the draft it stored, or one that already held the files. */
export function ImportFolder({ onSaved }: { onSaved: () => void }) {
  const identity = useIdentity();
  const whoami = useStore((s) => s.whoami);
  const navigate = useStore((s) => s.navigate);
  const roleRead = useNamespaceRoleRead(identity.namespace);
  const reason =
    callReason("skill.save", roleRead, whoami, identity.namespace) ??
    (canPickFolder ? null : "This browser cannot pick a folder.");
  const input = useRef<HTMLInputElement | null>(null);
  const [flow, setFlow] = useState<Import | null>(null);
  const [busy, setBusy] = useState(false);
  const [notSaved, setNotSaved] = useState<string | null>(null);
  // What the person says of the draft: kept until the dialog closes.
  const [note, setNote] = useState("");
  // The run in flight: closing the dialog, or picking again, drops its answers.
  const run = useRef<AbortController | null>(null);
  useEffect(() => () => run.current?.abort(), []);
  const id = { org: identity.org, namespace: identity.namespace };

  /** Reads the revision a save of `name` would replace into the checked folder's state. */
  const readReplaced = async (name: string, mine: AbortController) => {
    const live = () => run.current === mine && !mine.signal.aborted;
    const set = (replaces: Replaces) => setFlow((f) => (f?.phase === "checked" && live() ? { ...f, replaces } : f));
    set({ phase: "reading" });
    try {
      const latest = await getLatestSkill(id, name, { includeEvidence: true, signal: mine.signal });
      const revision = latest.found ? (latest.revision ?? 0) : 0;
      set({
        phase: "read",
        revision,
        author: latest.author ?? "",
        savedAt: savedAt(latest, revision),
        cites: latest.found ? (latest.evidence_count ?? 0) : 0,
      });
    } catch (e) {
      set({ phase: "failed", error: e });
    }
  };

  const start = async (picked: File[]) => {
    run.current?.abort();
    const mine = new AbortController();
    run.current = mine;
    const live = () => run.current === mine && !mine.signal.aborted;
    setNotSaved(null);
    setFlow({ phase: "reading" });
    let folder: Awaited<ReturnType<typeof readFolder>>;
    try {
      folder = await readFolder(picked);
    } catch (e) {
      if (live()) setFlow({ phase: "stopped", message: e instanceof Stopped ? e.message : humanizeError(e) });
      return;
    }
    if (!live()) return;
    setFlow({ phase: "checking", leftOut: folder.leftOut });
    let report: SkillCheckResponse;
    try {
      report = await checkSkill(id, folder.files, { signal: mine.signal });
    } catch (e) {
      if (live()) setFlow({ phase: "failed", error: e, leftOut: folder.leftOut });
      return;
    }
    if (!live()) return;
    // A folder the check refuses is never saved, so what it would replace is not read.
    const saves = accepts(report) && !!report.name;
    setFlow({ phase: "checked", files: folder.files, report, leftOut: folder.leftOut, replaces: null });
    if (saves) await readReplaced(report.name, mine);
  };

  const close = () => {
    if (busy) return;
    run.current?.abort();
    setFlow(null);
    setNotSaved(null);
    setNote("");
  };

  const checked = flow?.phase === "checked" ? flow : null;
  const replaces = checked?.replaces ?? null;
  const noted = checkNote(note);
  const saveReason = !checked
    ? "The folder is not checked yet."
    : !accepts(checked.report)
      ? "The check refuses the folder: see Blocks saving."
      : replaces?.phase === "failed"
        ? "What a save would replace could not be read."
        : replaces?.phase !== "read"
          ? "Still reading what a save would replace."
          : noted.reason;

  const save = async () => {
    const mine = run.current;
    if (!checked || replaces?.phase !== "read" || saveReason || busy || !mine) return;
    setBusy(true);
    setNotSaved(null);
    try {
      const answer = noted.note
        ? await saveSkill(id, checked.files, replaces.revision, { note: noted.note })
        : await saveSkill(id, checked.files, replaces.revision);
      if (run.current !== mine) return;
      if (answer.conflict) {
        // Someone saved since the dialog read the skill: nothing was stored, and the
        // revision a save replaces now is read again before the button is live.
        setNotSaved(
          "The skill changed while this dialog was open. Nothing was saved: check the revision a save replaces now, then save again.",
        );
        void readReplaced(checked.report.name, mine);
        return;
      }
      if ((answer.refusals ?? []).length > 0) return setNotSaved(answer.refusals.map((r) => r.message).join(" "));
      if (answer.written) savedToast(answer, id.namespace, navigate);
      else toast("No change to save: the latest revision already holds these files", "ok");
      run.current?.abort();
      setFlow(null);
      setNote("");
      // An answer at a revision the dialog did not read is a skill the list has not read.
      if (answer.written || answer.revision !== replaces.revision) onSaved();
    } catch (e) {
      if (run.current === mine) setNotSaved(humanizeError(e));
    } finally {
      setBusy(false);
    }
  };

  return (
    <>
      <Unavailable reason={reason}>
        <Button type="secondary" htmlType="button" iconLeft="upload" onClick={() => input.current?.click()}>
          Import a folder
        </Button>
      </Unavailable>
      <input
        aria-label="Choose a folder to import"
        ref={(el) => {
          input.current = el;
          // React passes no `webkitdirectory`: set it on the element.
          el?.setAttribute("webkitdirectory", "");
        }}
        type="file"
        className="hidden"
        onChange={(e) => {
          const picked = Array.from(e.target.files ?? []);
          e.target.value = "";
          if (picked.length > 0 && !reason) void start(picked);
        }}
      />
      <Modal
        open={flow !== null}
        onOpenChange={(o) => {
          if (!o) close();
        }}
        title="Import a folder"
        className="max-w-[720px] w-full"
        initialFocus="dialog"
      >
        <div className="space-y-4">
          {flow?.phase === "reading" && <Loading label="Reading the folder" />}
          {flow?.phase === "checking" && <Loading label="Checking the folder" />}
          {flow?.phase === "stopped" && <Alert role="alert" state="danger" text={flow.message} />}
          {flow?.phase === "failed" &&
            (isOpAbsent(flow.error) ? (
              <NotServed />
            ) : (
              <Alert
                role="alert"
                state="danger"
                text={
                  <>
                    <strong>The folder was not checked.</strong> {humanizeError(flow.error, { read: true })}
                  </>
                }
              />
            ))}
          {checked && (
            <>
              {accepts(checked.report) && (
                <Replaced name={checked.report.name} namespace={id.namespace} replaces={replaces} />
              )}
              <CheckLists report={checked.report} refused="Blocks saving" />
              {accepts(checked.report) && (
                <>
                  <NoteField id="skill-import-note" value={note} onChange={setNote} helper={NOTE_ON_SAVE} busy={busy} />
                  <p className="m-0 text-xs text-text-muted wrap-anywhere">{reviewLine(whoami, id.namespace)}</p>
                </>
              )}
            </>
          )}
          {flow && "leftOut" in flow && flow.leftOut.length > 0 && <LeftOut paths={flow.leftOut} />}
          {notSaved !== null && (
            <Alert
              role="alert"
              state="danger"
              text={
                <>
                  <strong>The draft was not saved.</strong> {notSaved}
                </>
              }
            />
          )}
        </div>
        <ModalFooter>
          <Button type="secondary" htmlType="button" disabled={busy} onClick={close}>
            {checked ? "Cancel" : "Close"}
          </Button>
          {checked && (
            <Unavailable reason={saveReason}>
              <BusyButton type="primary" htmlType="button" busy={busy} onClick={() => void save()}>
                Send for review
              </BusyButton>
            </Unavailable>
          )}
        </ModalFooter>
      </Modal>
    </>
  );
}

/** What a save of the folder does: the skill it saves a draft of, the revision that
 *  draft replaces as the latest, and the evidence of that revision the draft will not name. */
function Replaced({ name, namespace, replaces }: { name: string; namespace: string; replaces: Replaces | null }) {
  if (replaces === null || replaces.phase === "reading")
    return <Loading label="Reading what a save would replace" layout="inline" />;
  if (replaces.phase === "failed")
    return <Alert role="alert" state="danger" text={humanizeError(replaces.error, { read: true })} />;
  const skill = <span className="font-mono">{name}</span>;
  const place = <span className="font-mono">{namespace}</span>;
  return (
    <div role="status" className="space-y-1 text-sm wrap-anywhere">
      <p className="m-0">
        {replaces.revision === 0 ? (
          <>
            {skill} is a new skill in {place}. A save stores it as a draft.
          </>
        ) : (
          <>
            This saves a draft of {skill} in {place} on top of{" "}
            {lowerFirst(revisionLine(replaces.revision, replaces.author, replaces.savedAt))}.
          </>
        )}
      </p>
      {replaces.revision > 0 && replaces.cites > 0 && (
        <p className="m-0">
          Revision {replaces.revision} cites {entriesCount(replaces.cites)}; an imported folder cites none.
        </p>
      )}
    </div>
  );
}
