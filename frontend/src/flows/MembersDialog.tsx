import { useEffect, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { Icon } from "@clickhouse/click-ui/Icon";
import { IconButton as ClickIconButton } from "@clickhouse/click-ui/IconButton";
import { Select } from "@clickhouse/click-ui/Select";
import { TextField } from "@clickhouse/click-ui/TextField";
import { createGrant, revokeGrant, approveGrant, type GrantEntry, type GrantRole, isAuthDisabled } from "../api";
import { withdrawRequest } from "../lib/membership";
import { useStore } from "../lib/state";
import { holdsAdminGrant } from "../lib/role";
import { needsRole } from "../lib/namespaceRole";
import { manageLine } from "../lib/callReason";
import { invalidateShared } from "../lib/sharedReads";
import { toast, toastError, toastErrorLine } from "../components/Toast";
import { confirmAction } from "../components/ConfirmDialog";
import { IconButton } from "../components/IconButton";
import { SubjectHelp } from "../components/SubjectHelp";
import { Modal, ModalFooter } from "../components/ui/Modal";
import { fieldError, ListTime, Loading, Unavailable } from "../components/ui";
import { ListState } from "../components/ui/ListState";
import { humanizeError } from "../lib/errorWords";
import { oneOf } from "../lib/oneOf";
import { isCollectionName, roleWord as kindRoleWord, withdrawWords } from "../lib/namespace";
import { allGrants, GRANTS_READ } from "../lib/grantPages";
import { andList, fmtInt } from "../lib/format";
import { MORE_SHOWN, type ShowMoreRows, useShowMore } from "../lib/useShowMore";
import { grantSpellings, isAgentSubject, mySpellings, namesMe, subjectLabel } from "../lib/grantSubject";
import { PlaceLink } from "../components/ui/PlaceLink";
import { invite, isPersonSpelling, type InviteResult } from "../api/invites";
import { InviteLinks, OpenInvitations } from "../components/Invitations";
import { connectedSourceMayStop, ImportedCopiesNote, useImportedCopies } from "./ImportedCopiesNote";

/** What Remove's confirm says: who still gets in once the grant here goes. Sign-in off serves
 *  every request, so it says only that the grant is revoked. */
function removeConfirm(o: {
  toEveryone: boolean;
  who: string;
  name: string;
  org: string;
  signInOff: boolean;
  /** Another grant here, to everyone. */
  everyoneHere: boolean;
  /** The parents whose grants still let them in. */
  through: string[];
  /** Parents being read, or not all read: they may let anyone in. */
  unknownAbove: boolean;
  /** No collection it sits in: a top-level collection. */
  noParents: boolean;
  /** A collection; a namespace's Remove keeps its own words. */
  collection: boolean;
  /** A person's grant where a connected source is listed, or the sources are not known:
   *  the server stops a connected source whose owner no longer holds writer there. */
  sourceMayStop: boolean;
}): { title: string; message: string } {
  if (o.toEveryone) {
    const title = `Stop sharing ${o.name} with everyone in ${o.org}?`;
    const revoked = "The grant here is revoked.";
    if (o.signInOff) return { title, message: revoked };
    if (o.through.length) {
      return { title, message: `${revoked} Everyone in ${o.org} can still see it through ${andList(o.through)}.` };
    }
    if (o.unknownAbove) return { title, message: `${revoked} A collection it sits in may still let others in.` };
    return {
      title,
      message: o.noParents
        ? `${revoked} Only those named here, and the members of groups named, keep access.`
        : `${revoked} Only those named here or on a parent, and the members of groups named, keep access.`,
    };
  }
  const title = `Remove ${o.who} from ${o.name}?`;
  // The dashboard is not shown who owns a connected source, so the sentence is conditional.
  const stops = o.sourceMayStop ? " If they own a connected source here, it stops and its copies are deleted." : "";
  // A namespace keeps its own words: no parent, and a token's roles may still let them in.
  if (!o.collection) {
    return {
      title,
      message: `Their JWT keeps any org-level roles, but the namespace-specific grant is revoked. They can re-request access later.${stops}`,
    };
  }
  const revoked = "Their grant here is revoked.";
  if (o.signInOff) return { title, message: revoked + stops };
  if (o.everyoneHere) return { title, message: `${revoked} Everyone in ${o.org} can still see it.${stops}` };
  if (o.through.length)
    return { title, message: `${revoked} They can still see it through ${andList(o.through)}.${stops}` };
  if (o.unknownAbove) return { title, message: `${revoked} A collection it sits in may still let them in.${stops}` };
  return { title, message: revoked + stops };
}

/** A row's Remove: the grant to everyone is no member, so removing it stops sharing. */
function removeLabel(subject: string, org: string): string {
  return subject === "everyone" ? `Stop sharing with everyone in ${org}` : `Remove ${subjectLabel(subject, org)}`;
}

/** A row's name: the subject as a person reads it, with the subject itself beneath when the
 *  two differ. */
function SubjectName({ r, me, org }: { r: GrantEntry; me: readonly string[]; org: string }) {
  const label = subjectLabel(r.subject, org);
  return (
    <>
      {/* Wrapped, not cut: a long subject (an email on a request) is read whole. */}
      <div className="break-all text-sm">
        {label}
        {namesMe(r, me) && <span className="ml-2 text-xs text-text-muted">(you)</span>}
      </div>
      {label !== r.subject && <div className="break-all font-mono text-xs text-text-muted">{r.subject}</div>}
    </>
  );
}

/** A members list drawn a step at a time: rows by subject, each focusing its first control,
 *  else itself. */
const MEMBER_ROWS: ShowMoreRows<GrantEntry> = {
  key: (r) => r.subject,
  rows: (list) =>
    [...(list?.querySelectorAll<HTMLLIElement>(":scope > li[data-subject]") ?? [])].map((li) => [
      li.dataset.subject ?? "",
      li.querySelector<HTMLElement>("button") ?? li,
    ]),
};

/** Show more under a list drawn a step at a time. */
function MoreButton({ label, onClick }: { label: string | null; onClick: () => void }) {
  if (!label) return null;
  return (
    <Button type="empty" htmlType="button" onClick={onClick}>
      {label}
    </Button>
  );
}

/** Who else can see a collection through one of the collections it sits in: read-only. */
export interface InheritedAccess {
  /** The parent's name, which keys its section; "" for the one entry that is no parent the
   *  person can open (one they cannot, or the parents when their grants failed to read). */
  namespace: string;
  /** The parent's title, or words for the "" entry. */
  title: string;
  /** Its grants; null when there are none to show (`note` says why). */
  rows: GrantEntry[] | null;
  /** More grants followed than were read. */
  cut?: boolean;
  /** Said in place of the rows when there are none to show; "Its members couldn't be read."
   *  when unset. */
  note?: string;
  /** Shows the parent (`namespace`) in the Library, on a plain click of its link. */
  onOpen?: () => void;
}

interface Props {
  open: boolean;
  onOpenChange: (v: boolean) => void;
  org: string;
  namespace: string;
  /** "code" switches the dialog to repository mode: members are readers (viewer only);
   *  maintainers (admin) are named by an org admin or a maintainer of it. */
  kind?: string;
  /** A human name for the namespace — for a code index "owner/name @ branch"
   *  — shown in the heading with the identifier beneath it, so the approver
   *  reads where access is being asked for (nothing in the heading truncates). */
  label?: string;
  /** The same requester's pending requests on the other branches of this repository, by
   *  subject. Approve / Reject here applies to every one of them in one go — one request
   *  per person and repository is what the approver decides on, never a branch at a time.
   *  */
  pendingElsewhere?: Record<string, { namespace: string; label: string }[]>;
  /** Fires after the dialog changes who holds a grant: an add, a role change, a removal, an
   *  approval or a rejection. Withdrawing one's own request changes no live grant. */
  onChanged?: () => void;
  /** Whether the caller may change the members, when the page knows it: a collection's role
   *  from `collection.list`, the gate's own answer (it reaches through parents and groups,
   *  and no token claim reaches a collection). Unset: the token's claims and the caller's
   *  own grant decide. */
  manage?: boolean;
  /** A collection's parents, nearest first, and who can see it through each: listed under
   *  its own members, read-only, since they are changed on the parent. Null while they are
   *  read: the dialog says nothing of an empty list until it knows who else can see it. */
  inherited?: InheritedAccess[] | null;
  /** Where the focus goes as the dialog closes; unset, back to the control that opened it. */
  onCloseAutoFocus?: (e: Event) => void;
  /** Open on the add field, for an Invite button: the members list stays above it. */
  startAdding?: boolean;
}

/** A collection holds documents: its roles say what they let one do with them. */
const COLLECTION_ROLES: Array<{ value: GrantRole; label: string; desc: string }> = [
  { value: "viewer", label: "Viewer", desc: "Read its documents" },
  { value: "writer", label: "Writer", desc: "Read, add, move and delete documents, and add collections inside" },
  {
    value: "admin",
    label: "Admin",
    desc: "What a writer does, and manage its members and sources, move it and delete it",
  },
];

// The add field's error and help, which its description names.
const ADD_ERROR_ID = "add-member-error";
const ADD_HELP_ID = "add-member-help";

const ROLES: Array<{ value: GrantRole; label: string; desc: string }> = [
  { value: "viewer", label: "Viewer", desc: "Read only" },
  { value: "writer", label: "Writer", desc: "Read and contribute memories" },
  { value: "admin", label: "Admin", desc: "Manage members + settings + delete" },
];

export function MembersDialog({
  open,
  onOpenChange,
  org,
  namespace,
  kind,
  label,
  pendingElsewhere,
  onChanged,
  manage,
  inherited = [],
  onCloseAutoFocus,
  startAdding = false,
}: Props) {
  const whoami = useStore((s) => s.whoami);
  const isCode = kind === "code";
  // A collection is also shared with a group, an agent or everyone (`grants.create`).
  const isCollection = isCollectionName(namespace);
  // A code index has two roles: readers (viewer) and maintainers (admin); an org admin or a
  // maintainer of it names a maintainer (the server enforces the ceiling — ROLE_CEILING).
  const roles = isCollection
    ? COLLECTION_ROLES
    : isCode
      ? ROLES.filter((r) => r.value === "viewer" || r.value === "admin").map((r) =>
          r.value === "viewer"
            ? { ...r, label: "Reader", desc: "Read the index (read-only)" }
            : { ...r, label: "Maintainer", desc: "Approve readers, set how people join" },
        )
      : ROLES;
  const roleValues = roles.map((r) => r.value);
  const [rows, setRows] = useState<GrantEntry[] | null>(null);
  // More members followed than the pages read.
  const [cut, setCut] = useState(false);
  const [adding, setAdding] = useState(startAdding);
  const [newSubject, setNewSubject] = useState("");
  // The invitations adds made, newest first, each with its link to copy (Loom keeps only its
  // hash, so a link taken off the screen is gone), shown only on the namespace it was made
  // for (`key`).
  const [sent, setSent] = useState<{ key: string; email: string; result: InviteResult }[]>([]);
  // Invitations made here; a change reads the open ones again.
  const [invited, setInvited] = useState(0);
  // A code index has no writer role, so its default must be one the select offers; a
  // collection is shared to read unless its admin picks more.
  const defaultRole: GrantRole = isCode || isCollection ? "viewer" : "writer";
  // A role as this namespace names it: a repository's are reader and maintainer.
  const roleWord = (role: string) => kindRoleWord(kind, role);
  const [newRole, setNewRole] = useState<GrantRole>(defaultRole);
  const [err, setErr] = useState<string | null>(null);
  const [busy, setBusy] = useState<string | null>(null);

  // Bumped after a mutation to re-read the grants; the effect owns every load, so a
  // response for a namespace the dialog has left is dropped instead of shown.
  const [reloadSeq, setReloadSeq] = useState(0);
  const load = () => setReloadSeq((n) => n + 1);
  // The re-read after a change keeps the members on screen, marked busy, and so does a
  // failed one; a failed first read is said as one, with Retry, never as "no members".
  // Another namespace resets during render, so its members (and their actions) never
  // paint under the new one.
  const [refreshing, setRefreshing] = useState(false);
  const [loadError, setLoadError] = useState<unknown>(null);
  const rowsKey = `${org}/${namespace}`;
  const [rowsFor, setRowsFor] = useState(rowsKey);
  if (rowsFor !== rowsKey) {
    setRowsFor(rowsKey);
    setRows(null);
    setCut(false);
    setLoadError(null);
  }

  useEffect(() => {
    if (!open) return;
    let live = true;
    // A read of many pages stops when the dialog closes, moves or reads again.
    const ctl = new AbortController();
    setRefreshing(true);
    setLoadError(null);
    allGrants({ org, namespace }, ctl.signal)
      .then((r) => {
        if (!live) return;
        setRows(r.rows);
        setCut(!!r.cut);
      })
      .catch((e) => {
        if (live) setLoadError(e);
      })
      .finally(() => {
        if (live) setRefreshing(false);
      });
    return () => {
      live = false;
      ctl.abort();
    };
  }, [open, org, namespace, reloadSeq]);

  // The person under every spelling a grant here or on a parent ties to whoami's.
  const me = mySpellings(whoami?.subject || "", [...(rows ?? []), ...(inherited ?? []).flatMap((p) => p.rows ?? [])]);
  const canManage =
    manage ??
    holdsAdminGrant(
      whoami,
      rows?.find((r) => namesMe(r, me)),
    );
  // What a change of members does to the documents imported here, read at each open for
  // whoever can make one.
  const copies = useImportedCopies(org, namespace, open && canManage);
  // Named by its label (a repository's "owner/name @ branch", a collection's title), else
  // by its address.
  const name = label ?? namespace;
  // A scoped token with no grant here may be an admin the client cannot see; a grant of its own caps it.
  const manageReason =
    canManage || rows === null
      ? null
      : manage === false
        ? needsRole("admin", name)
        : manageLine(
            whoami,
            rows.some((r) => namesMe(r, me)),
            isCode,
            name,
          );

  const onAdd = async () => {
    const subj = newSubject.trim();
    // Enter while an add is in flight would make a second invitation and email.
    if (!subj || busy === "__add__") return;
    setBusy("__add__");
    setErr(null);
    try {
      // A person by handle or email goes through grants.invite, which grants at once or
      // answers a link. Any other principal is granted as typed.
      if (isPersonSpelling(subj)) {
        const out = await invite({ org, namespace }, subj, newRole);
        if (out.outcome === "invited") {
          // The link stays on screen to copy, and the add field open for the next person.
          setSent((s) => [{ key: rowsKey, email: subj, result: out }, ...s]);
          setInvited((n) => n + 1);
          setNewSubject("");
          return;
        }
        const told = out.emailed ? ", and emailed them" : "";
        toast(`Added ${subjectLabel(out.subject, org)} as ${roleWord(newRole)}${told}`, "ok");
      } else {
        await createGrant({ org, namespace }, subj, newRole);
        toast(`Added ${subjectLabel(subj, org)} as ${roleWord(newRole)}`, "ok");
      }
      setNewSubject("");
      setNewRole(defaultRole);
      setAdding(false);
      load();
      onChanged?.();
    } catch (e) {
      setErr(humanizeError(e));
    } finally {
      setBusy(null);
    }
  };

  const onChangeRole = async (subject: string, role: GrantRole) => {
    setBusy(subject);
    try {
      // The role Select is the one deliberate "lower this member" control;
      // it says so to the server. onAdd never does.
      await createGrant({ org, namespace }, subject, role, { replace: true });
      toast(`${subjectLabel(subject, org)} → ${roleWord(role)}`, "ok");
      load();
      onChanged?.();
    } catch (e) {
      toastError("Update failed", e);
    } finally {
      setBusy(null);
    }
  };

  const onRemove = async (subject: string) => {
    const signInOff = isAuthDisabled();
    // Who still lets them in: a grant to everyone here, else a parent whose grants name them
    // under any spelling, or name everyone.
    const theirs = grantSpellings(rows?.find((r) => r.subject === subject) ?? { subject });
    const reaches = (list: GrantEntry[] | null | undefined) =>
      !!list?.some(
        (x) =>
          x.status === "active" && (x.subject === "everyone" || grantSpellings(x).some((sp) => theirs.includes(sp))),
      );
    const everyoneHere = !!rows?.some((x) => x.status === "active" && x.subject === "everyone");
    const through = (inherited ?? []).filter((p) => reaches(p.rows)).map((p) => p.title);
    // Parents still being read (null), or one whose grants were not all read (unread,
    // hidden, or cut), may let anyone in.
    const unknownAbove = inherited === null || inherited.some((p) => p.rows === null || p.cut);
    const who = subjectLabel(subject, org);
    // The grant to everyone is no member: removing it narrows the collection to who is named.
    const toEveryone = subject === "everyone";
    if (
      !(await confirmAction({
        ...removeConfirm({
          toEveryone,
          who,
          name,
          org,
          signInOff,
          everyoneHere,
          through,
          unknownAbove,
          noParents: inherited !== null && inherited.length === 0,
          collection: isCollection,
          // Only a signed-in person owns a connected source, never a group, an agent or a
          // service account; the grant to everyone has its own words.
          sourceMayStop: !subject.startsWith("group:") && !isAgentSubject(subject) && connectedSourceMayStop(copies),
        }),
        confirmLabel: toEveryone ? "Stop sharing" : "Remove",
        danger: true,
      }))
    )
      return;
    setBusy(subject);
    try {
      await revokeGrant({ org, namespace }, subject);
      toast(toEveryone ? `Stopped sharing with everyone in ${org}` : `Removed ${who}`, "ok");
      load();
      onChanged?.();
    } catch (e) {
      toastError("Remove failed", e);
    } finally {
      setBusy(null);
    }
  };

  /** Every namespace the decision applies to: this one plus the requester's
   * pending siblings (one decision per person and repository). */
  const targetsFor = (subject: string): { namespace: string; label: string }[] => [
    { namespace, label: label ?? namespace },
    ...(pendingElsewhere?.[subject] ?? []),
  ];

  const onApprove = async (subject: string, decision: "approve" | "reject") => {
    const targets = targetsFor(subject);
    setBusy(subject);
    let ok = 0;
    let firstError: unknown = null;
    for (const t of targets) {
      try {
        await approveGrant({ org, namespace: t.namespace }, subject, decision);
        ok++;
      } catch (e) {
        firstError ??= e;
      }
    }
    const verb = decision === "approve" ? "Approved" : "Rejected";
    const who = subjectLabel(subject, org);
    if (ok === targets.length) {
      toast(targets.length > 1 ? `${verb} ${who} on ${ok} branches` : `${verb} ${who}`, "ok");
    } else if (ok === 0) {
      toastError(`Couldn't ${decision} ${who}`, firstError);
    } else {
      const msg = `${verb} ${who} on ${ok} of ${targets.length} branches; the rest failed: ${humanizeError(firstError, { bare: true })}`;
      toastErrorLine(msg, firstError);
    }
    setBusy(null);
    load();
    if (ok > 0) onChanged?.();
  };

  type PendingEntry = GrantEntry & { requested_role: GrantRole };
  const isPending = (r: GrantEntry) => r.status === "pending" || !!r.pending_role;
  // A member whose request for more waits holds their role meanwhile: listed as a member too.
  const activeRows = (rows || []).filter((r) => r.status !== "pending");
  const pendingRows: PendingEntry[] = (rows || []).filter(isPending).map((r) => ({
    ...r,
    requested_role: r.pending_role || r.role,
  }));

  const addLabel = isCode ? "Add reader" : "Add member";
  const inheritedSeen = (inherited ?? []).some((p) => p.rows === null || p.rows.some((r) => r.status === "active"));
  // Up to GRANTS_READ grants are read, so the counts and "(you)" cover them; the rows are
  // drawn a step at a time.
  const members = useShowMore(activeRows, MORE_SHOWN, MEMBER_ROWS);
  const pending = useShowMore(pendingRows, MORE_SHOWN, MEMBER_ROWS);

  return (
    <Modal
      open={open}
      onOpenChange={(v) => {
        if (!v) {
          // The next open, if the caller keeps the dialog mounted, starts where this one did.
          setAdding(startAdding);
          setErr(null);
          setSent([]);
        }
        onOpenChange(v);
      }}
      title={`${isCode ? "Readers of" : "Members of"} ${label ?? namespace}`}
      // A repository's address under its label; a collection's `col-…` address is shown nowhere.
      description={label && !isCollection ? namespace : undefined}
      className="w-full max-w-[600px]"
      onCloseAutoFocus={onCloseAutoFocus}
    >
      <div data-testid="members-body" aria-busy={(rows !== null && refreshing) || undefined}>
        {isAuthDisabled() && (
          <p className="mb-3 text-sm text-text-muted">
            Sign-in is off: everyone who can reach this server can see it, whoever is listed here.
          </p>
        )}
        {rows === null && loadError === null && <Loading label={isCode ? "Loading readers" : "Loading members"} />}
        {loadError !== null && rows === null && (
          <ListState kind="error" things={isCode ? "readers" : "members"} error={loadError} onRetry={load} />
        )}
        {loadError !== null && rows !== null && (
          <div className="mb-3 text-xs text-text-muted" role="status">
            {`Couldn't refresh the ${isCode ? "readers" : "members"}; showing the last read.`}
          </div>
        )}
        {rows !== null && rows.length === 0 && inherited !== null && (
          <div className={`text-center text-sm text-text-muted ${inherited.length > 0 ? "py-3" : "py-8"}`}>
            {/* Seen through a parent only when one names someone, or may (unread or hidden). */}
            {inheritedSeen
              ? "No one is named here; who can see it comes from the collections it sits in."
              : "No members yet."}
            {/* While the add field is open, the Add button it names is hidden. */}
            {canManage &&
              !adding &&
              ` Click ${addLabel} below to ${inheritedSeen ? "name someone here" : "invite the first one"}.`}
          </div>
        )}
        {cut && (
          <p className="mb-3 text-xs text-text-muted">{`Only the first ${fmtInt(GRANTS_READ)} grants were read.`}</p>
        )}
        {canManage && (
          <OpenInvitations
            key={rowsKey}
            scope={{ org, namespace }}
            version={invited}
            onJoined={load}
            onClosed={(inviteId) => setSent((s) => s.filter((x) => x.result.invite_id !== inviteId))}
            roleWord={roleWord}
          />
        )}
        {pendingRows.length > 0 && (
          <div className="mb-4">
            <div className="mb-2 text-xs font-medium text-info">{`Pending requests (${fmtInt(pendingRows.length)})`}</div>
            <ul ref={pending.list} className="space-y-1">
              {pending.shown.map((r) => {
                const sinceDate = r.pending_since || r.granted_at;
                const hasBase = !!r.pending_role && r.role !== r.requested_role;
                const elsewhere = pendingElsewhere?.[r.subject] ?? [];
                const targets = targetsFor(r.subject).length;
                return (
                  <li
                    key={`p-${r.subject}`}
                    data-subject={r.subject}
                    tabIndex={-1}
                    className="flex items-center gap-3 rounded-lg border border-info/40 bg-info/10 p-2.5"
                  >
                    <RoleIcon role={r.requested_role} word={roleWord(r.requested_role)} />
                    <div className="min-w-0 flex-1">
                      <SubjectName r={r} me={me} org={org} />
                      <div className="text-xs text-text-muted">
                        {hasBase ? (
                          <>
                            currently <span className="font-medium">{roleWord(r.role)}</span> · requesting{" "}
                            <span className="font-medium">{roleWord(r.requested_role)}</span>
                          </>
                        ) : (
                          <>
                            requested <span className="font-medium">{roleWord(r.requested_role)}</span>
                          </>
                        )}{" "}
                        · <ListTime time={sinceDate} quiet />
                        {elsewhere.length > 0 && (
                          <div className="mt-0.5 break-words">
                            also waiting on {elsewhere.map((t) => t.label).join(", ")} — one decision covers all
                          </div>
                        )}
                      </div>
                    </div>
                    {!namesMe(r, me) || canManage ? (
                      <>
                        <Unavailable
                          reason={manageReason}
                          tip={targets > 1 ? `Also approves: ${elsewhere.map((t) => t.label).join(", ")}` : undefined}
                        >
                          <Button
                            type="secondary"
                            htmlType="button"
                            onClick={() => onApprove(r.subject, "approve")}
                            disabled={busy === r.subject}
                          >
                            {`Approve as ${roleWord(r.requested_role)}${targets > 1 ? ` on ${targets} branches` : ""}`}
                          </Button>
                        </Unavailable>
                        <Unavailable reason={manageReason}>
                          <Button
                            type="empty"
                            htmlType="button"
                            onClick={() => onApprove(r.subject, "reject")}
                            disabled={busy === r.subject}
                          >
                            Reject
                          </Button>
                        </Unavailable>
                      </>
                    ) : (
                      <Button
                        type="secondary"
                        htmlType="button"
                        onClick={async () => {
                          if (
                            !(await confirmAction({
                              title: `Withdraw your ${roleWord(r.requested_role)} request on ${name}?`,
                              // Reading the members takes a role held here, a claim no grant caps
                              // (a `*` claim, platform authority), the creator's grant of a
                              // delegated token or of a service account that inherits it, or an
                              // org-readable repository: withdrawing keeps each.
                              message: withdrawWords({ held: true, kind }),
                              confirmLabel: "Withdraw",
                            }))
                          )
                            return;
                          setBusy(r.subject);
                          try {
                            await withdrawRequest(org, namespace);
                            toast(`Withdrew ${roleWord(r.requested_role)} request`, "ok");
                            // The shared list_mine read still holds the request, which the
                            // pending-request notice and the picker show.
                            invalidateShared("mine:");
                            load();
                          } catch (e) {
                            toastError("Cancel failed", e);
                          } finally {
                            setBusy(null);
                          }
                        }}
                        disabled={busy === r.subject}
                      >
                        Withdraw
                      </Button>
                    )}
                  </li>
                );
              })}
            </ul>
            <MoreButton label={pending.moreLabel} onClick={pending.showMore} />
          </div>
        )}
        {activeRows.length > 0 && (
          <div className="space-y-1">
            {(pendingRows.length > 0 || activeRows.length > MORE_SHOWN) && (
              <div className="mb-1 text-xs font-medium text-text-muted">
                {`${isCode ? "Readers" : "Members"} (${fmtInt(activeRows.length)})`}
              </div>
            )}
            <ul ref={members.list} className="space-y-1">
              {members.shown.map((r) => (
                <li
                  key={r.subject}
                  data-subject={r.subject}
                  tabIndex={-1}
                  className="flex items-center gap-3 rounded-lg p-2.5 hover:bg-surface-2"
                >
                  <RoleIcon role={r.role} word={roleWord(r.role)} />
                  <div className="min-w-0 flex-1">
                    <SubjectName r={r} me={me} org={org} />
                    <div className="text-xs text-text-muted">
                      {/* A request for more rewrites the row as the requester's, from the time they asked;
                          an admin who changes the role while it waits writes the row as theirs. */}
                      {r.pending_role && r.granted_by === r.subject ? (
                        <>
                          Asked for {roleWord(r.pending_role)} <ListTime time={r.pending_since || r.granted_at} quiet />
                        </>
                      ) : (
                        <>
                          Granted <ListTime time={r.granted_at} quiet /> by {r.granted_by}
                          {r.pending_role && (
                            <>
                              {" "}
                              · asked for {roleWord(r.pending_role)}{" "}
                              {r.pending_since && <ListTime time={r.pending_since} quiet />}
                            </>
                          )}
                        </>
                      )}
                    </div>
                  </div>
                  {canManage && !namesMe(r, me) ? (
                    <>
                      <div className="w-36 shrink-0">
                        <Select
                          triggerProps={{ "aria-label": `Role for ${subjectLabel(r.subject, org)}` }}
                          value={r.role}
                          disabled={busy === r.subject}
                          onSelect={(value) => {
                            const role = oneOf(roleValues, value);
                            if (role !== null && role !== r.role) onChangeRole(r.subject, role);
                          }}
                          options={roles.map((opt) => ({ value: opt.value, label: opt.label }))}
                        />
                      </div>
                      <IconButton
                        icon="trash"
                        type="danger"
                        size="sm"
                        label={removeLabel(r.subject, org)}
                        tooltip={r.subject === "everyone" ? removeLabel(r.subject, org) : `Remove from ${name}`}
                        onClick={() => onRemove(r.subject)}
                        disabled={busy === r.subject}
                      />
                    </>
                  ) : (
                    <>
                      <span className="px-2 text-xs capitalize text-text-muted">{roleWord(r.role)}</span>
                      {manageReason && !namesMe(r, me) && (
                        <Unavailable reason={manageReason}>
                          <ClickIconButton
                            type="danger"
                            size="sm"
                            icon="trash"
                            aria-label={removeLabel(r.subject, org)}
                          />
                        </Unavailable>
                      )}
                    </>
                  )}
                </li>
              ))}
            </ul>
            <MoreButton label={members.moreLabel} onClick={members.showMore} />
          </div>
        )}
        {inherited === null ? (
          <Loading label="Loading who else can see it" />
        ) : (
          inherited.map((p) => <InheritedSection key={p.namespace} access={p} me={me} org={org} />)
        )}
      </div>

      {/* Under the rows and above the add controls, so nothing above it moves when it arrives. */}
      {canManage && (
        <ImportedCopiesNote
          copies={copies}
          who="Anyone you add"
          noun={isCollection ? "collection" : isCode ? "repository" : "namespace"}
          removal
        />
      )}

      {canManage && adding && (
        <div className="mt-4 space-y-2 border-t border-border pt-4">
          <div className="flex items-start gap-2">
            <div className="min-w-0 flex-1">
              <TextField
                aria-label={
                  isCollection
                    ? "Login handle, email, group, agent or everyone to share with"
                    : `Login handle or email of the ${isCode ? "reader" : "member"} to add`
                }
                value={newSubject}
                onChange={(value) => setNewSubject(value)}
                placeholder={isCollection ? "login handle, email, group:, agent: or everyone" : "login handle or email"}
                autoFocus
                onKeyDown={(e) => e.key === "Enter" && onAdd()}
                {...fieldError(ADD_ERROR_ID, err)}
                aria-describedby={err ? `${ADD_ERROR_ID} ${ADD_HELP_ID}` : ADD_HELP_ID}
              />
            </div>
            <div className="w-36 shrink-0">
              <Select
                triggerProps={{ "aria-label": `Role for the new ${isCode ? "reader" : "member"}` }}
                value={newRole}
                onSelect={(value) => {
                  const role = oneOf(roleValues, value);
                  if (role !== null) setNewRole(role);
                }}
                options={roles.map((opt) => ({ value: opt.value, label: opt.label }))}
              />
            </div>
          </div>
          <p className="text-xs text-text-muted">{roles.find((r) => r.value === newRole)?.desc}</p>
          <SubjectHelp id={ADD_HELP_ID} collection={isCollection} />
        </div>
      )}
      {/* Outside the add field, which a grant or Cancel closes: an earlier link stays to copy. */}
      {canManage && <InviteLinks links={sent.filter((x) => x.key === rowsKey)} className="mt-4 space-y-2" />}

      {manageReason && (
        <ModalFooter>
          <Unavailable reason={manageReason}>
            <Button type="primary" htmlType="button" iconLeft="plus">
              {addLabel}
            </Button>
          </Unavailable>
        </ModalFooter>
      )}
      {canManage && (
        <ModalFooter>
          {adding ? (
            <>
              <Button
                type="secondary"
                htmlType="button"
                onClick={() => {
                  setAdding(false);
                  setNewSubject("");
                  setErr(null);
                }}
              >
                Cancel
              </Button>
              <Button
                type="primary"
                htmlType="button"
                iconLeft="plus"
                onClick={onAdd}
                disabled={!newSubject.trim()}
                loading={busy === "__add__"}
              >
                Add
              </Button>
            </>
          ) : (
            <Button type="primary" htmlType="button" iconLeft="plus" onClick={() => setAdding(true)}>
              {addLabel}
            </Button>
          )}
        </ModalFooter>
      )}
    </Modal>
  );
}

/** "Also can see it, through <parent>": the parent's active members, read-only, and its link. */
function InheritedSection({ access, me, org }: { access: InheritedAccess; me: readonly string[]; org: string }) {
  const active = (access.rows ?? []).filter((r) => r.status === "active");
  const heading = `Also can see it, through ${access.title}`;
  const rows = useShowMore(active, MORE_SHOWN, MEMBER_ROWS);
  return (
    <section aria-label={heading} className="mt-4 border-t border-border pt-3">
      <div className="mb-1 text-xs font-medium text-text-muted">
        {"Also can see it, through "}
        {access.onOpen ? (
          // A real link: a modified click opens it in a new tab, a plain one in place.
          <PlaceLink collection={access.namespace} onOpen={access.onOpen}>
            {access.title}
          </PlaceLink>
        ) : (
          access.title
        )}
      </div>
      {access.rows === null ? (
        <p className="py-1 text-sm text-text-muted">{access.note ?? "Its members couldn't be read."}</p>
      ) : active.length === 0 ? (
        <p className="py-1 text-sm text-text-muted">No one is named there.</p>
      ) : (
        <div className="space-y-1">
          {active.length > MORE_SHOWN && (
            <div className="text-xs text-text-muted">{`Members there (${fmtInt(active.length)})`}</div>
          )}
          <ul ref={rows.list} className="space-y-1">
            {rows.shown.map((r) => (
              <li
                key={r.subject}
                data-subject={r.subject}
                tabIndex={-1}
                className="flex items-center gap-3 rounded-lg p-2.5"
              >
                {/* A parent is a collection, whose roles are named as they are. */}
                <RoleIcon role={r.role} word={r.role} />
                <div className="min-w-0 flex-1">
                  <SubjectName r={r} me={me} org={org} />
                </div>
                <span className="px-2 text-xs capitalize text-text-muted">{r.role}</span>
              </li>
            ))}
          </ul>
          <MoreButton label={rows.moreLabel} onClick={rows.showMore} />
        </div>
      )}
      {access.cut && (
        <p className="text-xs text-text-muted">{`Only the first ${fmtInt(GRANTS_READ)} grants there were read.`}</p>
      )}
    </section>
  );
}

/** `role`'s icon, labelled `word`: the role as the namespace names it. */
function RoleIcon({ role, word }: { role: GrantRole; word: string }) {
  const label = word.charAt(0).toUpperCase() + word.slice(1);
  if (role === "admin") return <Icon name="star" size="xs" color="var(--global-color-text-muted)" aria-label={label} />;
  if (role === "writer") return <Icon name="user" size="xs" color="var(--color-text-muted)" aria-label={label} />;
  return <Icon name="eye" size="xs" color="var(--color-text-muted)" aria-label={label} />;
}
