// Archive a skill: a confirmation that shows who stops being served it and says what
// serving it again takes, then the decision, with the note typed.
import { useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { decideSkill, type SkillState } from "../../api";
import { toast } from "../../components/Toast";
import { Alert, Unavailable } from "../../components/ui";
import { BusyButton } from "../../components/ui/BusyButton";
import { Modal, ModalFooter } from "../../components/ui/Modal";
import { humanizeError } from "../../lib/errorWords";
import { useMounted } from "../../lib/hooks";
import { NOTE_ON_ARCHIVE } from "../../lib/skillWords";
import { useIdentity } from "../../lib/state";
import { useOpReason } from "../../lib/useOpReason";
import { inline } from "../assistant/AnswerText";
import { checkNote, NoteField } from "./NoteField";
import { ReachPanel } from "./ReachPanel";

/** The skill an archive names. */
export interface ArchiveTarget {
  namespace: string;
  name: string;
}

/** Why a skill in `state` cannot be archived, or null for one that serves a revision: an
 *  archive stops a skill being served, and the server refuses one that serves nothing. */
export function archiveStateReason(state: SkillState | "" | undefined): string | null {
  if (state === "archived") return "This skill is archived already.";
  if (state === "unpublished")
    return "No revision of this skill was published, so there is nothing to archive. Delete removes a draft or the whole skill.";
  return null;
}

/** The confirmation. `onClose` gets whether the skill was archived, so the page behind
 *  reads again. */
export function ArchiveSkillDialog({
  target,
  onClose,
}: {
  target: ArchiveTarget;
  onClose: (archived: boolean) => void;
}) {
  const { org } = useIdentity();
  const { namespace, name } = target;
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<unknown>(null);
  // Why the skill is archived: kept when the server refuses, to send again.
  const [note, setNote] = useState("");
  const noted = checkNote(note);
  const mounted = useMounted();

  const send = async () => {
    if (busy || noted.reason) return;
    setBusy(true);
    setError(null);
    try {
      await decideSkill(
        { org, namespace },
        name,
        noted.note ? { decision: "archive", note: noted.note } : { decision: "archive" },
      );
      toast(`Archived ${name}: no revision of it is served`, "ok");
      if (mounted.current) onClose(true);
    } catch (e) {
      if (mounted.current) setError(e);
    } finally {
      if (mounted.current) setBusy(false);
    }
  };

  return (
    <Modal
      open
      onOpenChange={(o) => {
        if (!o && !busy) onClose(false);
      }}
      title={`Archive ${name}?`}
      className="w-full max-w-[520px]"
    >
      <div className="space-y-3 text-sm">
        <p className="m-0 wrap-anywhere">
          Readers of <span className="font-mono">{namespace}</span> stop getting{" "}
          <span className="font-mono">{name}</span>: no revision of it is served. Its revisions stay.
        </p>
        {/* A folder the command wrote is not Loom's to remove. */}
        <p className="m-0">Pulled copies stay where they are.</p>
        <p className="m-0">
          Publishing it again needs a human administrator: one other than the contributors of its latest revision where
          the namespace requires independent review.
        </p>
        <ReachPanel namespace={namespace} />
        <NoteField id="skill-archive-note" value={note} onChange={setNote} helper={NOTE_ON_ARCHIVE} busy={busy} />
        {error !== null && <Alert role="alert" state="danger" text={<span>{inline(humanizeError(error))}</span>} />}
      </div>
      <ModalFooter>
        <Button type="secondary" htmlType="button" disabled={busy} onClick={() => onClose(false)}>
          Cancel
        </Button>
        <Unavailable reason={noted.reason}>
          <BusyButton type="danger" htmlType="button" busy={busy} onClick={() => void send()}>
            Archive
          </BusyButton>
        </Unavailable>
      </ModalFooter>
    </Modal>
  );
}

/** A page's Archive control with its confirmation. It stays in view, unavailable with the
 *  reason, for an account that is not an administrator of the skill's namespace and for a
 *  skill that serves nothing. */
export function ArchiveSkillButton({
  target,
  state,
  onArchived,
}: {
  target: ArchiveTarget;
  state: SkillState | "" | undefined;
  onArchived: () => void;
}) {
  const reason = useOpReason("skill.decide", target.namespace) ?? archiveStateReason(state);
  const [open, setOpen] = useState(false);
  return (
    <>
      <Unavailable reason={reason}>
        <Button type="secondary" htmlType="button" iconLeft="folder-closed" onClick={() => setOpen(true)}>
          Archive…
        </Button>
      </Unavailable>
      {open && (
        <ArchiveSkillDialog
          target={target}
          onClose={(archived) => {
            setOpen(false);
            if (archived) onArchived();
          }}
        />
      )}
    </>
  );
}
