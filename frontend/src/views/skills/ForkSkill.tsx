// Fork a skill to another namespace: a dialog that reads the original and the namespace
// picked, says what the fork changes there, and then sends it with the note typed. The
// server decides who may fork: the namespaces offered and the reasons only spare a call it
// would refuse, and its refusal is shown when the two disagree.
import { useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { Select } from "@clickhouse/click-ui/Select";
import {
  checkSkill,
  forkSkill,
  getLatestSkill,
  getSkill,
  revisionText,
  savedAt,
  type MyNamespaceEntry,
  type SkillDetail,
  type SkillKind,
  type SkillNote,
  type SkillState,
  type WhoAmI,
} from "../../api";
import { errorToastMs, toast } from "../../components/Toast";
import { Alert, Loading, Unavailable } from "../../components/ui";
import { BusyButton } from "../../components/ui/BusyButton";
import { Modal, ModalFooter } from "../../components/ui/Modal";
import { humanizeError } from "../../lib/errorWords";
import { useAbortableEffect, useMounted } from "../../lib/hooks";
import { isSelectableNamespace } from "../../lib/namespace";
import { roleOnNamespace, useNamespaceRoleRead, type NamespaceRoleRead } from "../../lib/namespaceRole";
import { NOTE_ON_FORK } from "../../lib/skillWords";
import { useIdentity, useStore } from "../../lib/state";
import { inline } from "../assistant/AnswerText";
import { checkNote, NoteField } from "./NoteField";
import { draftSavedLine, lowerFirst, reviewLine, revisionLine } from "./revision";

/** The skill a fork copies. */
export interface ForkOriginal {
  namespace: string;
  name: string;
}

/** The server's finding for a namespace's own name written out in a skill's text. */
const NAMES_NAMESPACE = "literal_namespace";

/** Said of an original whose read answers no served revision. */
const NO_REVISION = "This skill has no published revision now.";

/** The namespaces a fork of a skill of `own` is offered: the memory namespaces of the
 *  caller's list that are not pending and that the caller writes, other than `own`. The
 *  header's namespace comes first when it is one of them, the rest by name. */
export function forkTargets(
  whoami: WhoAmI | null,
  rows: MyNamespaceEntry[] | null,
  own: string,
  header: string,
): string[] {
  const names = (rows ?? [])
    .filter((m) => m.status !== "pending" && m.namespace !== own && isSelectableNamespace(m))
    .filter((m) => {
      const role = roleOnNamespace(whoami, rows, m.namespace);
      return role === "writer" || role === "admin";
    })
    .map((m) => m.namespace)
    .sort((a, b) => a.localeCompare(b));
  return names.includes(header) ? [header, ...names.filter((n) => n !== header)] : names;
}

/** Why a skill cannot be forked now, or null: the first that applies of its kind, its
 *  state, the read of the caller's namespaces, and the namespaces that read offers. */
export function forkReason(
  skill: { kind: SkillKind | ""; state?: SkillState | "" },
  read: NamespaceRoleRead,
  whoami: WhoAmI | null,
  targets: string[],
): string | null {
  if (skill.kind === "builtin") return "A built-in skill is not forked: add a skill of your own beside it.";
  if (skill.state !== "published") return "Only a published skill is forked.";
  if (!whoami || read.loading) return "Your namespaces are still loading.";
  if (read.rows === null) return "Your namespaces could not be read. Reload the page.";
  if (targets.length === 0) return "You write no other namespace.";
  return null;
}

/** The original's served revision with what its check found, or why there is none. */
type OriginalRead =
  | { reads: number; detail: SkillDetail; named: SkillNote[] }
  | { reads: number; missing: true }
  | { reads: number; error: unknown };

/** The picked namespace's skill of the same name at its latest revision (null when it
 *  holds none), or the read's failure. */
type TargetRead = { key: string } & ({ detail: SkillDetail | null } | { error: unknown });

/** What the last press of Fork answered, while nothing was stored. */
type Outcome =
  | { kind: "conflict"; now: number; sent: number }
  | { kind: "refused"; refusals: SkillNote[] }
  | { kind: "nothing" }
  | { kind: "error"; error: unknown };

/**
 * The dialog. `original` is the skill forked. With `fixed`, the fork goes to that
 * namespace alone and names `fixed.revision`, the latest revision its page shows, as the
 * revision it replaces. `onClose` gets whether a fork was stored, and whether the dialog,
 * closed with none stored, saw the namespace at another revision than its page shows.
 * Without `fixed`, a stored fork opens the draft's page.
 */
export function ForkSkillDialog({
  original,
  fixed,
  onClose,
}: {
  original: ForkOriginal;
  /** The namespace the fork goes to and the latest revision its page shows. */
  fixed?: { namespace: string; revision: number };
  onClose: (forked: boolean, movedOn: boolean) => void;
}) {
  const identity = useIdentity();
  const { org } = identity;
  const whoami = useStore((s) => s.whoami);
  const navigate = useStore((s) => s.navigate);
  const roleRead = useNamespaceRoleRead(identity.namespace);
  const { namespace: from, name } = original;
  const targets = fixed ? [fixed.namespace] : forkTargets(whoami, roleRead.rows, from, identity.namespace);
  const [target, setTarget] = useState(fixed?.namespace ?? "");
  const [originalReads, setOriginalReads] = useState(0);
  const [originalRead, setOriginalRead] = useState<OriginalRead | null>(null);
  const [targetReads, setTargetReads] = useState(0);
  const [targetRead, setTargetRead] = useState<TargetRead | null>(null);
  // A conflict was answered: the revision named from then on is the one read after it.
  const [moved, setMoved] = useState(false);
  const [outcome, setOutcome] = useState<Outcome | null>(null);
  const [busy, setBusy] = useState(false);
  // What the person says of the fork: kept through every outcome that stores nothing.
  const [note, setNote] = useState("");
  const noted = checkNote(note);
  const mounted = useMounted();

  // The original's served revision with its files, then the check of those files under the
  // original's namespace: what the text names there, before anything is written.
  useAbortableEffect(
    async (signal, live) => {
      const reads = originalReads;
      try {
        const detail = await getSkill({ org, namespace: from }, { name, kind: "team" }, { includeFiles: true, signal });
        if (!live()) return;
        if (!detail.found || !detail.revision) return setOriginalRead({ reads, missing: true });
        const { content, files } = revisionText(detail);
        const sent = [{ path: "SKILL.md", text: content }, ...files.map((f) => ({ path: f.path, text: f.text }))];
        const report = await checkSkill({ org, namespace: from }, sent, { signal });
        if (!live()) return;
        const named = (report.findings ?? []).filter((f) => f.code === NAMES_NAMESPACE);
        setOriginalRead({ reads, detail, named });
      } catch (e) {
        if (live()) setOriginalRead({ reads, error: e });
      }
    },
    [org, from, name, originalReads],
  );
  const source = originalRead?.reads === originalReads ? originalRead : null;

  const targetKey = `${target}/${targetReads}`;
  useAbortableEffect(
    async (signal, live) => {
      if (!target) return;
      try {
        const latest = await getLatestSkill({ org, namespace: target }, name, { signal });
        if (live()) setTargetRead({ key: targetKey, detail: latest.found && latest.revision ? latest : null });
      } catch (e) {
        if (live()) setTargetRead({ key: targetKey, error: e });
      }
    },
    [org, target, name, targetReads],
  );
  const held = targetRead?.key === targetKey ? targetRead : null;

  const forked = source && "detail" in source ? source.detail : null;
  const named = source && "named" in source ? source.named : [];
  const latest = held && "detail" in held ? held.detail : null;
  // The revision a fork replaces: the one the page showed, else the one read here.
  const shown = latest?.revision ?? 0;
  const expected = fixed && !moved ? fixed.revision : shown;
  // The namespace has moved past the revision its page showed: a fork that names the page's
  // revision saves nothing, so the dialog says that, never what a fork over the newer one does.
  const behind = !!held && "detail" in held && expected !== shown;
  const sameText = !!forked && !!latest && latest.content_sha256 === forked.content_sha256;
  const records =
    sameText &&
    latest.forked_from?.namespace === from &&
    latest.forked_from.name === name &&
    latest.forked_from.content_sha256 === forked.content_sha256;
  const nothing = `Nothing to fork: ${target}/${name} already holds this text and records this original.`;

  const reason = !target
    ? "Pick the namespace to fork into."
    : source === null
      ? "Still reading the original."
      : "missing" in source
        ? NO_REVISION
        : "error" in source
          ? "The original could not be read."
          : held === null
            ? `Still reading ${target}.`
            : "error" in held
              ? `${target} could not be read.`
              : records
                ? nothing
                : noted.reason;

  const send = async () => {
    if (busy || reason) return;
    setBusy(true);
    setOutcome(null);
    try {
      const answer = noted.note
        ? await forkSkill({ org, namespace: target }, from, name, expected, { note: noted.note })
        : await forkSkill({ org, namespace: target }, from, name, expected);
      if (!mounted.current) return;
      if (answer.conflict) {
        // Nothing is sent again by itself: the namespace is read again, and the next press
        // names the revision then shown.
        setOutcome({ kind: "conflict", now: answer.current?.revision ?? 0, sent: expected });
        setMoved(true);
        setTargetReads((n) => n + 1);
      } else if ((answer.refusals ?? []).length > 0) {
        setOutcome({ kind: "refused", refusals: answer.refusals });
      } else if (!answer.written) {
        setOutcome({ kind: "nothing" });
      } else {
        const line = draftSavedLine(`Forked ${name} into ${target} as a draft`, answer, target);
        toast(line, "ok", { durationMs: errorToastMs(line) });
        if (!fixed) navigate("skills", { query: { skill: `${target}/${name}`, revision: String(answer.revision) } });
        onClose(true, false);
      }
    } catch (e) {
      if (mounted.current) setOutcome({ kind: "error", error: e });
    } finally {
      if (mounted.current) setBusy(false);
    }
  };

  return (
    <Modal
      open
      onOpenChange={(o) => {
        if (!o && !busy) onClose(false, moved || behind);
      }}
      title={`Fork ${name} to another namespace`}
      className="w-full max-w-[560px]"
    >
      <div className="space-y-3 text-sm">
        <p className="m-0 wrap-anywhere">
          A fork is a copy of the published text of{" "}
          <span className="font-mono">
            {from}/{name}
          </span>
          , saved as a draft in{" "}
          {fixed ? <span className="font-mono">{fixed.namespace}</span> : "the namespace you pick"}. It records where it
          came from.
        </p>
        {source === null && <Loading label="Reading the original" layout="inline" />}
        {source && "missing" in source && <Alert role="status" state="info" text={NO_REVISION} />}
        {source && "error" in source && (
          <div className="space-y-2">
            <Alert
              role="alert"
              state="danger"
              text={<span>{inline(humanizeError(source.error, { read: true }))}</span>}
            />
            <Button type="secondary" htmlType="button" onClick={() => setOriginalReads((n) => n + 1)}>
              Retry
            </Button>
          </div>
        )}
        {!fixed && (
          <Select
            value={target || undefined}
            onSelect={(value) => {
              setTarget(value);
              setOutcome(null);
            }}
            // An answer in flight is about the namespace it was sent to.
            disabled={busy}
            placeholder="Select a namespace…"
            triggerProps={{ "aria-label": "Namespace to fork into" }}
          >
            {targets.map((t) => (
              <Select.Item key={t} value={t}>
                {t}
              </Select.Item>
            ))}
          </Select>
        )}
        {target && (
          <div data-testid="fork-target" className="space-y-2">
            <p className="m-0 wrap-anywhere">{reviewLine(whoami, target)}</p>
            {held === null && <Loading label={`Reading ${target}`} layout="inline" />}
            {held && "error" in held && (
              <div className="space-y-2">
                <Alert
                  role="alert"
                  state="danger"
                  text={<span>{inline(humanizeError(held.error, { read: true }))}</span>}
                />
                <Button type="secondary" htmlType="button" onClick={() => setTargetReads((n) => n + 1)}>
                  Retry
                </Button>
              </div>
            )}
            {behind && !records && (
              <p className="m-0 wrap-anywhere">
                {target}/{name} {shown ? `is at revision ${shown} now` : "holds no revision now"}, and its page showed
                revision {expected}. A fork made from revision {expected} saves nothing.
              </p>
            )}
            {forked && latest && !sameText && !behind && (
              <p className="m-0 wrap-anywhere">
                {target} already holds {name}: the fork becomes its next draft and replaces{" "}
                {lowerFirst(revisionLine(shown, latest.author ?? "", savedAt(latest, shown)))}. Lines {target} added are
                removed; add them back in the draft before review.
              </p>
            )}
            {sameText && !records && !behind && (
              <p className="m-0 wrap-anywhere">
                {target}/{name} already holds this text. The draft records where it came from.
              </p>
            )}
            {records && <p className="m-0 wrap-anywhere">{nothing}</p>}
          </div>
        )}
        {named.length > 0 && (
          <div className="space-y-1">
            <ul aria-label="Where the text names the original's namespace" className="m-0 list-disc space-y-1 pl-5">
              {named.map((f) => (
                <li key={`${f.path}:${f.line}`} className="wrap-anywhere">
                  The text names {from} at {f.path}:{f.line}. Sessions of {target || "the namespace you pick"} would be
                  told to use it.
                </li>
              ))}
            </ul>
            <p className="m-0">
              {inline("Write `{{loom.skill_namespace}}` in the draft to name the namespace that holds the skill.")}
            </p>
          </div>
        )}
        <NoteField id="skill-fork-note" value={note} onChange={setNote} helper={NOTE_ON_FORK} busy={busy} />
        {outcome && (
          <Alert
            role="alert"
            state={outcome.kind === "nothing" ? "info" : "danger"}
            text={
              <span>
                {outcome.kind === "conflict" &&
                  `${target}/${name} ${
                    outcome.now ? `is at revision ${outcome.now} now` : "holds no revision now"
                  }, and this fork was made from revision ${outcome.sent}. Nothing was saved.`}
                {outcome.kind === "refused" &&
                  `The fork was not saved. ${outcome.refusals.map((r) => r.message).join(" ")}`}
                {outcome.kind === "nothing" && nothing}
                {outcome.kind === "error" && inline(humanizeError(outcome.error))}
              </span>
            }
          />
        )}
      </div>
      <ModalFooter>
        <Button type="secondary" htmlType="button" disabled={busy} onClick={() => onClose(false, moved || behind)}>
          Cancel
        </Button>
        <Unavailable reason={reason}>
          <BusyButton type="primary" htmlType="button" busy={busy} onClick={() => void send()}>
            Fork
          </BusyButton>
        </Unavailable>
      </ModalFooter>
    </Modal>
  );
}

/** A page's fork control with its dialog. It stays in view, unavailable with the reason,
 *  for a built-in skill, a skill that serves no revision, and a caller who writes no
 *  other namespace. */
export function ForkSkillButton({
  original,
  kind,
  state,
}: {
  original: ForkOriginal;
  kind: SkillKind | "";
  state: SkillState | "" | undefined;
}) {
  const identity = useIdentity();
  const whoami = useStore((s) => s.whoami);
  const read = useNamespaceRoleRead(identity.namespace);
  const targets = forkTargets(whoami, read.rows, original.namespace, identity.namespace);
  const reason = forkReason({ kind, state }, read, whoami, targets);
  const [open, setOpen] = useState(false);
  return (
    <>
      <Unavailable reason={reason}>
        <Button type="secondary" htmlType="button" iconLeft="share-network" onClick={() => setOpen(true)}>
          Fork to another namespace…
        </Button>
      </Unavailable>
      {open && <ForkSkillDialog original={original} onClose={() => setOpen(false)} />}
    </>
  );
}
