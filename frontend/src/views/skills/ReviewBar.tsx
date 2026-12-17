// The decision on the revision a skill's page shows: Publish and Send back on a draft that
// waits, or the one reason neither is offered. The server decides who may publish. The
// reasons here only spare a call it would refuse, and its refusal is shown when the two
// disagree.
import { Fragment, lazy, Suspense, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { Link } from "@clickhouse/click-ui/Link";
import { TextAreaField } from "@clickhouse/click-ui/TextAreaField";
import {
  ApiError,
  decideSkill,
  getSkill,
  heldRevisions,
  SKILL_NOTE_MAX,
  type SkillDetail,
  type SkillOperation,
  type WhoAmI,
} from "../../api";
import { toast } from "../../components/Toast";
import { Alert, SectionHeading, Unavailable } from "../../components/ui";
import { BusyButton } from "../../components/ui/BusyButton";
import { Modal, ModalFooter } from "../../components/ui/Modal";
import { ACCESS_LOADING } from "../../lib/callReason";
import { humanizeError } from "../../lib/errorWords";
import { useAbortableEffect, useMounted } from "../../lib/hooks";
import { notOverMcpLine } from "../../lib/skillWords";
import { useIdentity, useStore } from "../../lib/state";
import { useOpReason } from "../../lib/useOpReason";
import { inline } from "../assistant/AnswerText";
import { isAvailable } from "./EvidencePanel";
import { ReachPanel } from "./ReachPanel";
import { lineageLine, noPublisherLine, signInOff, singleUser, sourceLine, STAYS_DRAFT } from "./revision";

// The members dialog pulls in the grants forms; its chunk loads on the first open.
const MembersDialog = lazy(() => import("../../flows/MembersDialog").then((m) => ({ default: m.MembersDialog })));

/** The id of the section's heading, which the page focuses after a decision. */
export const DECISION_HEADING_ID = "skill-decision";

/** Whether a revision's page holds a Decision section: on a draft, and on any revision
 *  of an archived skill. */
export const hasDecision = (detail: SkillDetail) => detail.revision_state === "draft" || detail.state === "archived";

/** The refusals that say the skill is no longer as the page drew it: the revision moved
 *  or is gone, or the caller may not decide on it. */
const ABOUT_THE_SKILL = new Set(["PRECONDITION_FAILED", "RESOURCE_NOT_FOUND", "AUTH_INSUFFICIENT"]);

/** Why the caller is no person who can publish, or null: a publish is recorded under a
 *  signed-in person's own name, or as the single user of a server only this machine
 *  reaches, whose whoami carries no subject. */
function personReason(whoami: WhoAmI | null, signInOffLine: string): string | null {
  if (!whoami) return ACCESS_LOADING;
  if (singleUser(whoami)) return null;
  // The server's sentence for this draft when it answered one, so the page says it once.
  if (signInOff(whoami)) return signInOffLine || STAYS_DRAFT;
  if (!whoami.subject) return "Publishing needs an administrator signed in as a person.";
  if (whoami.is_service_account !== false)
    return "This token is a service account's. Publishing needs an administrator signed in as a person.";
  return null;
}

/** Why the caller's own part in the revision keeps them from publishing it, or null. The
 *  server also compares the caller's other names in the org's directory. Their part keeps
 *  them from nothing where the server answers that they publish it themselves: the single
 *  user, and an administrator where the namespace does not require independent review. */
function contributorReason(whoami: WhoAmI | null, detail: SkillDetail): string | null {
  if (singleUser(whoami) || detail.self_publish) return null;
  const me = whoami?.subject?.toLowerCase();
  if (!me) return null;
  const author = (detail.author ?? "").replace(/^(human|process):/, "").toLowerCase();
  if (author === me) return "You wrote this revision. Another administrator publishes it.";
  if ((detail.contributors ?? []).some((name) => name.toLowerCase() === me))
    return "Written by a token you created, or on top of a draft you saved. Another administrator publishes it.";
  return null;
}

/** The operations and tools of a report that the server does not serve, in the order answered. */
const unserved = (operations: SkillOperation[] | undefined) => (operations ?? []).filter((o) => !o.known);

/** "1 operation" or "N operations": how many names the server does not serve. */
const counted = (n: number) => `${n} ${n === 1 ? "operation" : "operations"}`;

/** The published revision's declared source, read for the notice: its line ("" for none),
 *  or that it could not be read. */
type Served = { key: string } & ({ source: string } | { error: unknown });

/**
 * `detail` is the answer the page drew, from a read with its history: a publish approves
 * that answer's hash and no other. `reviewing` says the person asked to review an archived
 * skill's latest revision; `onReview` asks for it. `onDecided` and `onRefused` make the
 * page read again, the second with the server's refusal. The page hands that refusal back
 * as `refused`, shown under the heading: the focus goes there, and the page scrolls with it.
 * `onMembersClosed` makes the page read again once the members dialog closes: a grant made
 * there may give the draft someone to publish it. `evidenceGone` says the usage report
 * marks the skill's open draft as naming evidence that no longer exists.
 */
export function ReviewBar({
  namespace,
  detail,
  reviewing,
  refused,
  evidenceGone,
  onReview,
  onDecided,
  onRefused,
  onMembersClosed,
}: {
  namespace: string;
  detail: SkillDetail;
  reviewing: boolean;
  refused: unknown;
  evidenceGone: boolean;
  onReview: (revision: number) => void;
  onDecided: () => void;
  onRefused: (error: unknown) => void;
  onMembersClosed: () => void;
}) {
  const { org } = useIdentity();
  const whoami = useStore((s) => s.whoami);
  const roleReason = useOpReason("skill.decide", namespace);
  const [busy, setBusy] = useState(false);
  const [sendingBack, setSendingBack] = useState(false);
  const [note, setNote] = useState("");
  // Why the last send back did not land while the skill stayed as drawn: shown in the dialog.
  const [notSent, setNotSent] = useState<unknown>(null);
  const [served, setServed] = useState<Served | null>(null);
  const [membersOpen, setMembersOpen] = useState(false);
  const mounted = useMounted();

  const name = detail.name;
  const revision = detail.revision ?? 0;
  const latest = heldRevisions(detail).at(-1) ?? 0;
  const draft = detail.revision_state === "draft";
  // The draft that waits is the skill's open draft; a draft with a newer revision saved
  // after it waits for nothing.
  const waiting = draft && detail.open_draft?.revision === revision;
  const archived = detail.state === "archived";
  const decides = draft || (archived && revision === latest && reviewing);
  // A draft saved over a published revision is compared with that revision's source.
  const compares = decides && detail.state === "published";
  const servedKey = `${org}/${namespace}/${name}`;

  useAbortableEffect(
    async (signal, live) => {
      if (!compares) return;
      try {
        const published = await getSkill({ org, namespace }, { name, kind: "team" }, { signal });
        const source = published.found ? sourceLine(published.origin?.source) : "";
        if (live()) setServed({ key: servedKey, source });
      } catch (e) {
        if (live()) setServed({ key: servedKey, error: e });
      }
    },
    [org, namespace, name, compares],
  );

  const stale =
    draft && !waiting ? `Revision ${latest} was saved after this one, so this draft no longer waits for review.` : null;
  const contributed = contributorReason(whoami, detail);
  const servedNow = served?.key === servedKey ? served : null;
  // Why the draft may have nobody to publish it, as the server read it from the grants. It
  // is a hint: Publish and Send back are offered as without it.
  const noPublisher = noPublisherLine(detail.no_publisher, namespace);
  const noOtherAdmin = detail.no_publisher === "no_other_admin" ? noPublisher : "";
  const publishReason =
    personReason(whoami, detail.no_publisher === "sign_in_off" ? noPublisher : "") ??
    contributed ??
    roleReason ??
    stale ??
    (compares && servedNow === null ? "Still reading the published revision." : null);
  // Only the draft that waits is sent back, and a service account may send it back.
  const sendBackReason = roleReason ?? stale;
  // The server refuses a publish of a revision that names evidence which is gone: an entry
  // it answered as gone, or, for the open draft, the usage report's code, which also
  // counts the entries this reader is not answered. A warning and no reason: Publish
  // stays live, and the server is the judge.
  const evidenceBlocks = (detail.evidence ?? []).some((e) => !isAvailable(e)) || (evidenceGone && waiting);
  // The server's refusal for evidence says the same in its own words: the fact is said once.
  const refusedForEvidence = refused instanceof ApiError && refused.detail.reason === "evidence_unavailable";

  const publish = async () => {
    if (busy || publishReason) return;
    setBusy(true);
    try {
      // The hash of the answer drawn: never one read at the press, or taken from a refusal.
      const answer = await decideSkill({ org, namespace }, name, {
        decision: "publish",
        revision,
        approvedSha256: detail.content_sha256 ?? "",
      });
      // The publish answer's own report: the build that published judged the names.
      const missing = unserved(answer.operations).length;
      const names = missing ? `. It names ${counted(missing)} this server does not serve.` : "";
      toast(`Published revision ${revision} of ${name}${names}`, "ok");
      onDecided();
    } catch (e) {
      onRefused(e);
    } finally {
      if (mounted.current) setBusy(false);
    }
  };

  const sendBack = async () => {
    const why = note.trim();
    if (busy || !why) return;
    setBusy(true);
    setNotSent(null);
    try {
      await decideSkill({ org, namespace }, name, { decision: "reject", revision, note: why });
      toast(`Sent revision ${revision} of ${name} back`, "ok");
      onDecided();
    } catch (e) {
      // A refusal about the skill makes the page read it again. Any other failure (a note
      // the server refuses, a namespace busy with another write, a lost connection) leaves
      // the skill as drawn: the dialog stays, with the note typed, to send again.
      if (e instanceof ApiError && ABOUT_THE_SKILL.has(e.code)) onRefused(e);
      else if (mounted.current) setNotSent(e);
    } finally {
      if (mounted.current) setBusy(false);
    }
  };

  const neverPublished = !(detail.history ?? []).some((h) => h.act === "publish" && h.revision === latest);
  const published = servedNow && "source" in servedNow ? servedNow.source : "";
  const drafted = sourceLine(detail.origin?.source);
  // Of the revision drawn: the report the page read with it.
  const unknown = unserved(detail.operations);
  // How many names the build holds that a session on MCP cannot call. An unknown name has
  // its own line, and an answer that says nothing of MCP counts none.
  const offMcp = (detail.operations ?? []).filter((o) => o.known && o.mcp === "none").length;
  // A draft forked from another namespace's skill and edited since is no longer that text.
  const lineage = draft ? lineageLine(detail) : null;
  const edited = lineage?.changed ? lineage.original : null;
  return (
    <section aria-labelledby={DECISION_HEADING_ID} className="space-y-3 rounded border border-border p-3">
      <SectionHeading id={DECISION_HEADING_ID} level={2} label="Decision" focusable />
      {refused !== null && <Alert role="alert" state="danger" text={<span>{inline(humanizeError(refused))}</span>} />}
      {noOtherAdmin && (
        <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
          <p className="m-0 text-sm text-text-muted">{noOtherAdmin}</p>
          <Unavailable reason={roleReason ? `Only an administrator of ${namespace} grants roles.` : null}>
            <Button type="secondary" htmlType="button" onClick={() => setMembersOpen(true)}>
              Members…
            </Button>
          </Unavailable>
        </div>
      )}
      {archived && (
        <p className="m-0 text-sm">
          This skill is archived: no revision of it is served.
          {neverPublished && ` Revision ${latest} was never published.`}
        </p>
      )}
      {!decides ? (
        // An archived skill is served again by a review of its latest revision, never by a
        // control that restores it unread.
        revision === latest && contributed ? (
          <p className="m-0 text-sm text-text-muted">{contributed}</p>
        ) : (
          <Button type="secondary" htmlType="button" onClick={() => onReview(latest)}>
            Review revision {latest} to publish
          </Button>
        )
      ) : publishReason && (!waiting || sendBackReason) ? (
        <p className="m-0 text-sm text-text-muted">
          {publishReason}
          {stale === publishReason && (
            <>
              {" "}
              <Link component="button" type="button" onClick={() => onReview(latest)}>
                Open revision {latest}
              </Link>
            </>
          )}
        </p>
      ) : (
        <>
          <ReachPanel namespace={namespace} />
          {servedNow && "error" in servedNow && (
            <p className="m-0 text-sm text-text-muted">
              The published revision could not be read, so its declared source is not compared with this draft's.
            </p>
          )}
          {!!published !== !!drafted && servedNow && "source" in servedNow && (
            <Alert
              state="warning"
              text={
                drafted
                  ? "This draft declares a source and the published revision declares none: publishing it replaces text that was edited in Loom."
                  : `The published revision declares a source (${published}) and this draft declares none: publishing it makes the skill Loom-managed, and the declared repository no longer matches it.`
              }
            />
          )}
          {edited && (
            <Alert
              state="warning"
              text={`Changed since it was forked from ${edited.namespace}/${edited.name}, revision ${edited.revision}. Review it as this namespace's own text.`}
            />
          )}
          {unknown.length > 0 && (
            // Information, and Publish stays live: a skill may name an operation of another
            // server version, or a tool of its host.
            <Alert
              state="info"
              text={
                <span>
                  {`Names ${counted(unknown.length)} this server does not serve: `}
                  {unknown.map((o, i) => (
                    <Fragment key={`${o.kind}:${o.name}`}>
                      {i > 0 && ", "}
                      <code className="code-inline break-all">{o.name}</code>
                    </Fragment>
                  ))}
                  {`. A session that follows this skill is told to call ${unknown.length === 1 ? "it" : "them"}. `}
                  The Checks tab lists every operation it names.
                </span>
              }
            />
          )}
          {/* A warning, and Publish stays live: the Checks tab names each one. */}
          {offMcp > 0 && <Alert state="warning" text={notOverMcpLine(offMcp)} />}
          {evidenceBlocks && !refusedForEvidence && (
            <Alert
              state="warning"
              text="This draft cannot be published: evidence it names no longer exists. Save it again without that evidence."
            />
          )}
          <div className="flex flex-wrap items-center gap-2">
            <Unavailable reason={publishReason}>
              <BusyButton type="primary" htmlType="button" busy={busy && !sendingBack} onClick={() => void publish()}>
                Publish
              </BusyButton>
            </Unavailable>
            {waiting && (
              <Unavailable reason={sendBackReason}>
                <Button
                  type="secondary"
                  htmlType="button"
                  disabled={busy}
                  onClick={() => {
                    setNotSent(null);
                    setSendingBack(true);
                  }}
                >
                  Send back
                </Button>
              </Unavailable>
            )}
          </div>
        </>
      )}
      {membersOpen && (
        <Suspense fallback={null}>
          <MembersDialog
            open
            onOpenChange={(open) => {
              setMembersOpen(open);
              // A grant made there may give the draft someone to publish it.
              if (!open) onMembersClosed();
            }}
            org={org}
            namespace={namespace}
          />
        </Suspense>
      )}
      {sendingBack && (
        <Modal
          open
          onOpenChange={(o) => {
            if (!o && !busy) setSendingBack(false);
          }}
          title={`Send revision ${revision} of ${name} back?`}
          className="w-full max-w-[520px]"
        >
          <form
            onSubmit={(e) => {
              e.preventDefault();
              void sendBack();
            }}
          >
            <div className="space-y-3 text-sm">
              <p className="m-0">
                The revision stays, marked Sent back, and what readers are served does not change. The namespace's
                writers read your note.
              </p>
              <TextAreaField
                id="skill-send-back-note"
                label="Why it is sent back"
                value={note}
                onChange={setNote}
                rows={4}
                maxLength={SKILL_NOTE_MAX}
              />
              {notSent !== null && (
                <Alert role="alert" state="danger" text={<span>{inline(humanizeError(notSent))}</span>} />
              )}
            </div>
            <ModalFooter>
              <Button type="secondary" htmlType="button" disabled={busy} onClick={() => setSendingBack(false)}>
                Cancel
              </Button>
              <Unavailable reason={note.trim() ? null : "Say why: a revision is sent back with a note."}>
                <BusyButton type="primary" htmlType="submit" busy={busy}>
                  Send back
                </BusyButton>
              </Unavailable>
            </ModalFooter>
          </form>
        </Modal>
      )}
    </section>
  );
}
