import { memo, useDeferredValue, useEffect, useId, useMemo, useRef, useState, type ReactNode } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { Icon } from "@clickhouse/click-ui/Icon";
import { Link } from "@clickhouse/click-ui/Link";
import { Select } from "@clickhouse/click-ui/Select";
import { SearchField } from "@clickhouse/click-ui/SearchField";
import { browseNamespaces, type BrowseEntry, type MyNamespaceEntry } from "../api";
import { invalidateShared, sharedMine } from "../lib/sharedReads";
import { joinMembership, leaveMembership, withdrawRequest } from "../lib/membership";
import { joinsThroughCreator } from "../lib/joinActions";
import { MembersDialog } from "../flows/MembersDialog";
import { NamespaceSettingsDialog } from "../flows/NamespaceSettingsDialog";
import { SqlAccessDialog } from "../flows/SqlAccessLine";
import { GuideDialog } from "../flows/GuideDialog";
import {
  COLLECTION_PREFIX,
  NAMESPACE_NAME,
  claimStanding,
  isCollectionName,
  isPersonalCollection,
  withdrawWords,
} from "../lib/namespace";
import { RANK } from "../lib/canCall";
import { canEditGuide, roleOnNamespace } from "../lib/namespaceRole";
import { callReason } from "../lib/callReason";
import { CreateNamespaceDialog } from "../flows/CreateNamespaceDialog";
import { InvitationCard } from "./InvitationCard";
import { useStore, useIdentity } from "../lib/state";
import { RowSkeleton } from "../components/Skeleton";
import { Alert, ListRow, LoadingSkeleton, PageHeader, Panel, SectionHeading, Tip } from "../components/ui";
import { ListState } from "../components/ui/ListState";
import { ListToolbar } from "../components/ui/ListToolbar";
import { RowMenu, type RowMenuItem } from "../components/ui/RowMenu";
import { useRowNav } from "../lib/useRowNav";
import { useFold } from "../lib/folds";
import { ChoiceGroup } from "../components/ui/ChoiceGroup";
import { Modal, ModalFooter } from "../components/ui/Modal";
import { toast, toastError } from "../components/Toast";
import { confirmAction } from "../components/ConfirmDialog";
import { isSystemKind, sentenceCase } from "../lib/format";
import { humanizeError } from "../lib/errorWords";
import { ApiError } from "../lib/errors";
import { useAbortableEffect } from "../lib/hooks";
import { PageContainer } from "../layout/PageContainer";
import { ScopeBadge } from "../components/ScopeBadge";
import { oneOf } from "../lib/oneOf";
import { PHONE_QUERY, useMedia } from "../lib/useMedia";

const isCodeKind = (kind: string | undefined) => kind === "code";
const isTrackerKind = (kind: string | undefined) => kind === "qa" || kind === "tracker";

type JoinRole = "viewer" | "writer" | "admin";

/** The page of public namespaces one browse read asks for. A read that comes back this full
 *  may leave more out, so the search box then asks the server instead of filtering the page. */
const BROWSE_LIMIT = 200;
/** How long the typed text settles before the server search is sent. */
const SEARCH_DEBOUNCE_MS = 250;
/** Rows drawn before "Show all N": mounting a full page of rows at once is one long task. */
const ROW_CAP = 50;

const JOIN_ROLES: Array<{
  value: JoinRole;
  label: string;
  blurb: string;
  pending: "always" | "if-required" | "never";
}> = [
  {
    value: "viewer",
    label: "Viewer",
    blurb: "Read memories. Cannot write or manage. Active at once on an open namespace.",
    pending: "if-required",
  },
  {
    value: "writer",
    label: "Writer",
    blurb: "Read and contribute memories. Requires approval from an existing admin.",
    pending: "always",
  },
  {
    value: "admin",
    label: "Admin",
    blurb: "Manage members, settings, deletion. Requires approval from an existing admin.",
    pending: "always",
  },
];

/**
 * Namespaces in your org: the public namespaces to join (`namespace.browse`,
 * `namespace.join`), the ones the caller manages, and, for a search that names
 * an unlisted namespace, a request card or a pointer to the page that holds it
 * (Repositories or the Library).
 */
export function Browse() {
  const identity = useIdentity();
  const phone = useMedia(PHONE_QUERY);
  const [rows, setRows] = useState<BrowseEntry[] | null>(null);
  // The browse read came back full (BROWSE_LIMIT rows): more may exist than the page holds.
  const [full, setFull] = useState(false);
  // The server's answer for a search over a full page, tagged with the text it answers.
  // `repos` keeps the repositories the server's search found: they leave the list but still
  // point the typed name to the Repositories page. `full`: the search too came back with
  // BROWSE_LIMIT rows, so more namespaces may match than it holds.
  const [searched, setSearched] = useState<{
    q: string;
    rows: BrowseEntry[] | null;
    repos: string[];
    full: boolean;
    error: unknown;
  } | null>(null);
  const [searchReads, setSearchReads] = useState(0);
  const [showAll, setShowAll] = useState(false);
  const publicList = useRef<HTMLDivElement | null>(null);
  // The browse read failed: its error, in place of the public list; Retry reads again.
  const [error, setError] = useState<unknown>(null);
  const [reads, setReads] = useState(0);
  // A reload after a join or a create keeps the list on screen and marks it busy.
  const [refreshing, setRefreshing] = useState(false);
  const [mine, setMine] = useState<Set<string>>(new Set());
  // Per-namespace current role so the row can offer "Request upgrade"
  // when the caller is already a member but at a role below admin.
  // A Map, not an object: a namespace may be named like an Object.prototype key.
  const [myRole, setMyRole] = useState<Map<string, "viewer" | "writer" | "admin" | "jwt">>(new Map());
  // Where a client token reads through its creator's grant (`inherited`): it has none to leave.
  const [inherited, setInherited] = useState<Set<string>>(new Set());
  const [mineRows, setMineRows] = useState<MyNamespaceEntry[] | null>(null);
  const [pending, setPending] = useState<Set<string>>(new Set());
  // Namespaces I can invite to (admin, active), memory ones and code / tracker ones apart.
  const [adminNs, setAdminNs] = useState<MyNamespaceEntry[]>([]);
  const [query, setQuery] = useState("");
  const [joining, setJoining] = useState<string | null>(null);
  const [joinDialog, setJoinDialog] = useState<{ ns: string; row: BrowseEntry } | null>(null);
  const [manageNs, setManageNs] = useState<string | null>(null);
  const [settingsNs, setSettingsNs] = useState<string | null>(null);
  const [guideNs, setGuideNs] = useState<string | null>(null);
  const [sqlAccessNs, setSqlAccessNs] = useState<string | null>(null);
  const [createOpen, setCreateOpen] = useState(false);
  // Repository names (listed and the caller's own): the hint's count and the search's pointer.
  const [browseRepos, setBrowseRepos] = useState<string[]>([]);
  const repoNames = useMemo(
    () => [...new Set([...browseRepos, ...(mineRows ?? []).filter((r) => isCodeKind(r.kind)).map((r) => r.namespace)])],
    [browseRepos, mineRows],
  );
  const repoCount = repoNames.length;
  const setView = useStore((s) => s.setView);
  const navigate = useStore((s) => s.navigate);
  const whoami = useStore((s) => s.whoami);

  // The latest read wins: a join's, a withdraw's or a leave's read still in flight when the
  // org changes, or when a newer read starts, answers nothing.
  const loads = useRef(0);
  const load = (signal?: AbortSignal, live: () => boolean = () => true) => {
    // A join, withdraw or leave that answered after the org changed reads nothing: the page
    // now shows the other org, whose own read must stay the latest.
    if (identity.org !== useStore.getState().identity?.org) return;
    const read = ++loads.current;
    setRefreshing(true);
    let failed: unknown = null;
    Promise.all([
      browseNamespaces(identity.org, { limit: BROWSE_LIMIT, signal }).catch((e: unknown) => {
        failed = e;
        return [] as BrowseEntry[];
      }),
      // The shared membership read, not a second list_mine; null when it fails, which keeps the
      // membership the page last read, and with none read the guide's Edit says the access
      // could not be checked.
      sharedMine(identity.org).catch(() => null),
    ]).then(([browseRows, mineResult]) => {
      if (!live() || read !== loads.current) return;
      setRefreshing(false);
      setError(failed);
      // Repositories are surfaced in the Repositories section, not as joinable memory. The server
      // lists no collection here: one is shared in the Library, never joined.
      setRows(failed === null ? browseRows.filter((r) => r.kind !== "code") : null);
      // Counted before the code rows are dropped: the server's limit applies to every kind.
      setFull(failed === null && browseRows.length >= BROWSE_LIMIT);
      // A search over the page reads again too: a join, a leave or a create may change it.
      setSearchReads((n) => n + 1);
      setBrowseRepos(browseRows.filter((r) => isCodeKind(r.kind)).map((r) => r.namespace));
      // A failed membership read keeps the standing the page last read (none in a new org).
      if (mineResult) {
        setMineRows(mineResult);
        setMine(new Set(mineResult.map((r) => r.namespace)));
        // Roles held only: a request's own row holds none until it is approved.
        setMyRole(new Map(mineResult.filter((r) => r.status !== "pending").map((r) => [r.namespace, r.role] as const)));
        setInherited(new Set(mineResult.filter((r) => r.inherited).map((r) => r.namespace)));
        setPending(new Set(mineResult.filter((r) => r.pending_role || r.status === "pending").map((r) => r.namespace)));
        // Excludes pending-admin requests — until approved I can't act.
        setAdminNs(mineResult.filter((r) => r.role === "admin" && r.status === "active"));
      }
    });
  };

  // Another org's standing is not this one's; a Retry keeps it, as a failed membership read does.
  useEffect(() => {
    setMineRows(null);
    setMine(new Set());
    setMyRole(new Map());
    setInherited(new Set());
    setPending(new Set());
    setAdminNs([]);
  }, [identity.org]);

  // Another org's list is not this one's: start from the skeleton.
  useAbortableEffect(
    (signal, live) => {
      setRows(null);
      setError(null);
      setShowAll(false);
      // Nothing of the last org's page or search stays: its answer is not this org's.
      setFull(false);
      setSearched(null);
      setBrowseRepos([]);
      load(signal, live);
    },
    [identity.org, reads],
  );

  const onJoin = async (ns: string, role: JoinRole) => {
    setJoining(ns);
    try {
      const r = await joinMembership(identity.org, ns, { role });
      invalidateShared("mine:");
      load();
      const isPending = r.status === "pending";
      if (isPending) {
        const admins = (r.pending_admins || []).slice(0, 3).join(", ") || "an admin";
        const asked = r.requested_role || role;
        // A member's request waits beside the role they hold; anyone else's row is the request
        // itself, which holds no role until an admin approves it.
        const line = `${asked} request on ${ns} is awaiting approval from ${admins}.`;
        // Access no row caps (`claimStanding`) may give more than the role held.
        const kept = claimStanding(whoami, ns).uncapped ? "current" : r.role;
        toast(r.role !== asked ? `You keep your ${kept} access; your ${line}` : `Your ${line}`, "ok");
      } else if (r.joined) {
        toast(`Joined ${ns} as ${role}`, "ok");
      } else {
        toast(`Already a member of ${ns}`, "info");
      }
      setJoinDialog(null);
    } catch (e) {
      toastError("Join failed", e);
    } finally {
      setJoining(null);
    }
  };

  // A repository is kind=code and a tracker record kind=qa or tracker, as the server says; a
  // collection is known by its reserved name and managed in the Library.
  const managedCollections = adminNs.filter((r) => isCollectionName(r.namespace)).length;
  const managedMemory = adminNs.filter(
    (r) => !isCodeKind(r.kind) && !isTrackerKind(r.kind) && !isCollectionName(r.namespace),
  );
  const managedCode = adminNs.filter((r) => isCodeKind(r.kind));
  const managedTracker = adminNs.filter((r) => isTrackerKind(r.kind));
  const repoHint = repoCount > 0 && (
    <div className="text-xs text-text-muted">
      Repositories are joined from the{" "}
      <Link component="button" type="button" size="sm" onClick={() => setView("code")}>
        Repositories page
      </Link>{" "}
      — {repoCount} repositor{repoCount === 1 ? "y" : "ies"} available, each with its issues & PRs when a record covers
      it, read-only.
    </div>
  );
  const managedProps = {
    subject: whoami?.subject ?? identity.org,
    onInvite: setManageNs,
    onSettings: setSettingsNs,
    onRepositories: () => setView("code"),
  };

  // The rows filter by the text a render behind the box, so a keystroke paints the box
  // first; the memoised rows render again only when what they show changes.
  const listQuery = useDeferredValue(query).trim();
  // Names are lowercase, so the search is compared lowercased.
  const typedName = listQuery.toLowerCase();
  // Over a full page the text goes to the server (`namespace.browse` `query`), which also
  // reaches the namespaces past the page; below the limit the page holds every namespace and
  // the filter stays local.
  const serverQuery = full ? listQuery : "";
  useEffect(() => {
    if (!serverQuery) {
      setSearched(null);
      return;
    }
    const ctl = new AbortController();
    const timer = window.setTimeout(() => {
      browseNamespaces(identity.org, { query: serverQuery, limit: BROWSE_LIMIT, signal: ctl.signal })
        .then((found) => {
          if (ctl.signal.aborted) return;
          setSearched({
            q: serverQuery,
            rows: found.filter((r) => !isCodeKind(r.kind)),
            repos: found.filter((r) => isCodeKind(r.kind)).map((r) => r.namespace),
            // Counted before the code rows are dropped, as for the browse read.
            full: found.length >= BROWSE_LIMIT,
            error: null,
          });
        })
        .catch((e: unknown) => {
          if (!ctl.signal.aborted) setSearched({ q: serverQuery, rows: null, repos: [], full: false, error: e });
        });
    }, SEARCH_DEBOUNCE_MS);
    // A retype, or a reload of the page under it, aborts this read before it can land.
    return () => {
      window.clearTimeout(timer);
      ctl.abort();
    };
  }, [identity.org, serverQuery, searchReads]);
  const answer = serverQuery && searched?.q === serverQuery ? searched : null;
  // The server's matches are the answer (it also matches guide summaries): not filtered again here.
  const serverRows = answer?.rows ?? null;
  const searchError = answer?.error ?? null;
  // The list on screen may be missing namespaces: a full page with no text typed, or a full
  // answer to the text typed.
  const cut = listQuery ? !!answer?.full : full;
  // Typed over a full page and not answered yet: the page's own matches show meanwhile, and
  // nothing says a name is missing until the server has said so.
  const searching = !!serverQuery && !answer;
  const filtered = useMemo(() => {
    if (serverRows) return serverRows;
    if (!rows || !typedName) return rows ?? [];
    const matches = rows.filter((r) => matchesSpace(r, typedName));
    return matches.length === rows.length ? rows : matches;
  }, [rows, serverRows, typedName]);
  const shown = useMemo(() => (showAll ? filtered : filtered.slice(0, ROW_CAP)), [showAll, filtered]);
  const managedShown = managedMemory.filter((r) => matchesSpace(r, typedName));
  // A namespace name no listed row carries may be a private one to request, even beside
  // partial matches; a repository's or collection's name points to its page instead.
  // Active rows only (a pending request grants nothing); the "you read" lines use this,
  // since an admin claim reaches no restricted repository and makes no collection exist.
  const typedRole = mineRows?.find((r) => r.namespace === typedName && r.status !== "pending")?.role;
  // The role the server would act on, for the request card: an admin claim admins every namespace.
  const typedReach = roleOnNamespace(whoami, mineRows, typedName);
  // A repository past the first page is known only from the server's search.
  const elsewhere =
    repoNames.includes(typedName) || answer?.repos.includes(typedName)
      ? "repository"
      : isCollectionName(typedName) && typedName.length > COLLECTION_PREFIX.length && !isPersonalCollection(typedName)
        ? "collection"
        : null;
  const offersRequest =
    NAMESPACE_NAME.test(typedName) &&
    !elsewhere &&
    !isCollectionName(typedName) &&
    typedReach !== "admin" &&
    !searching &&
    searchError === null &&
    !filtered.some((r) => r.namespace === typedName);
  const memberCount = (ns: string) =>
    (rows?.find((r) => r.namespace === ns) ?? serverRows?.find((r) => r.namespace === ns))?.member_count;
  const dialogOpen = !!(joinDialog || manageNs || settingsNs || createOpen);
  // The rows of both sections are one tab stop; the arrows move through them.
  const nav = useRowNav({ enabled: !dialogOpen && filtered.length + managedShown.length > 0 });

  const withdraw = async (ns: string) => {
    if (
      !(await confirmAction({
        title: `Withdraw your request on ${ns}?`,
        // The role map holds roles held only, so a row whose request is all the caller has is absent.
        message: withdrawWords({
          held: myRole.has(ns),
          claimed: claimStanding(whoami, ns).claimed,
        }),
        confirmLabel: "Withdraw",
      }))
    )
      return;
    try {
      await withdrawRequest(identity.org, ns);
      toast(`Withdrew request on ${ns}`, "ok");
      invalidateShared("mine:");
      load();
    } catch (e) {
      toastError("Cancel failed", e);
    }
  };
  const leave = async (ns: string) => {
    if (
      !(await confirmAction({
        title: `Leave ${ns}?`,
        message: "You stop reading its memories, and new tokens no longer include it. An admin can add you again.",
        confirmLabel: "Leave",
        danger: true,
      }))
    )
      return;
    try {
      await leaveMembership(identity.org, ns);
      toast(`Left ${ns}`, "ok");
      invalidateShared("mine:");
      load();
    } catch (e) {
      toastError("Leave failed", e);
    }
  };
  // The rows call the latest render's handlers through one object that keeps its identity,
  // so a memoised row renders again only when its own fields change.
  const handlers = useRef({ withdraw, leave });
  handlers.current = { withdraw, leave };
  const rowActions = useMemo<SpaceActions>(
    () => ({
      withdraw: (ns) => void handlers.current.withdraw(ns),
      settings: setSettingsNs,
      guide: setGuideNs,
      sqlAccess: setSqlAccessNs,
      join: (row) => setJoinDialog({ ns: row.namespace, row }),
      invite: setManageNs,
      leave: (ns) => void handlers.current.leave(ns),
    }),
    [],
  );
  // A keystroke whose deferred filter still matches the same page leaves the row tree untouched.
  const publicRows = useMemo(() => {
    const standingOf = (ns: string): SpaceStanding => {
      if (!mine.has(ns)) return "none";
      if (pending.has(ns)) return "pending";
      return myRole.get(ns) === "admin" ? "admin" : "member";
    };
    return shown.map((r) => (
      <SpaceRow
        key={r.namespace}
        namespace={r.namespace}
        visibility={r.visibility ?? "public"}
        kind={isSystemKind(r.kind) ? r.kind : undefined}
        description={r.description}
        guideSummary={r.guide_summary}
        members={r.member_count}
        standing={standingOf(r.namespace)}
        role={myRole.get(r.namespace)}
        inherited={inherited.has(r.namespace)}
        delegated={!!whoami?.delegated}
        entry={r}
        joining={joining === r.namespace}
        actions={rowActions}
      />
    ));
  }, [shown, mine, pending, myRole, inherited, joining, rowActions, whoami?.delegated]);

  return (
    <PageContainer>
      <PageHeader
        title="Namespaces in your org"
        actions={
          <Button type="primary" htmlType="button" iconLeft="plus" onClick={() => setCreateOpen(true)}>
            Create namespace
          </Button>
        }
      >
        {/* The phone's top bar names the namespace; the title row keeps its action beside it. */}
        <span className="hidden sm:contents">
          <ScopeBadge kind="namespace" value={identity.namespace} />
        </span>
      </PageHeader>
      <p className="mb-3 max-w-2xl text-sm text-text-muted">
        A namespace is a project's or an agent's memory. Join public namespaces in your org, or invite people into the
        ones you manage.
      </p>
      <InvitationCard />
      {/* The Repositories hint: under the description, or inside the folded code section when there is one. */}
      {managedCode.length === 0 && repoHint && <div className="mb-3">{repoHint}</div>}

      {/* It counts the public list below; the managed list has its own count. */}
      <ListToolbar
        label="Namespaces"
        count={
          rows
            ? `${filtered.length}${cut ? "+" : ""} public ${filtered.length === 1 && !cut ? "namespace" : "namespaces"}`
            : undefined
        }
      >
        <div className="min-w-0 flex-1">
          <SearchField
            aria-label="Search namespaces"
            value={query}
            onChange={setQuery}
            // A phone's field holds the short form only.
            placeholder={
              phone
                ? "Search namespaces"
                : "Search namespaces, or type an exact private namespace name to request access…"
            }
          />
        </div>
      </ListToolbar>

      <div ref={nav}>
        {/* SECTION 1: namespaces you admin — proactive invitation surface.
            Hidden when the caller doesn't admin anything. */}
        {managedShown.length > 0 && (
          <section className="mb-6">
            <SectionHeading level={2} label="Namespaces you manage" count={managedShown.length} />
            <div className="mt-2 space-y-2">
              {managedShown.map((r) => (
                <SpaceRow
                  key={r.namespace}
                  namespace={r.namespace}
                  visibility={r.visibility}
                  description={r.description}
                  members={memberCount(r.namespace)}
                  standing="admin"
                  actions={rowActions}
                />
              ))}
            </div>
          </section>
        )}
        {managedCollections > 0 && (
          <p className="mb-6 text-xs text-text-muted">
            {managedCollections === 1 ? "The collection you manage is" : "Collections you manage are"} in the{" "}
            <Link component="button" type="button" size="sm" onClick={() => setView("knowledge")}>
              Library
            </Link>
            .
          </p>
        )}

        {/* SECTION 2: public namespaces in the org to join. */}
        <section aria-labelledby="spaces-public-heading">
          <SectionHeading
            level={2}
            id="spaces-public-heading"
            label="Public namespaces to join"
            caption={`in ${identity.org}`}
            className="mb-2"
          />

          {error !== null && (
            <ListState kind="error" things="namespaces" error={error} onRetry={() => setReads((n) => n + 1)} />
          )}

          {rows === null && error === null && (
            <LoadingSkeleton label="Loading namespaces">
              <div className="space-y-2">
                <RowSkeleton />
                <RowSkeleton />
                <RowSkeleton />
              </div>
            </LoadingSkeleton>
          )}

          {rows !== null && filtered.length === 0 && !listQuery && (
            <ListState
              kind="empty"
              icon="globe"
              title="No public namespaces yet"
              description="Nobody in your org has opened a public namespace yet. Use Create namespace and make it public, and it appears here for everyone in the org to join. Until then, your own private namespace is the only one you can use."
            />
          )}

          {/* Keep the notice mounted so rows stay put while the search runs. */}
          {rows !== null && full && (!listQuery || searching) && (
            <p className="mb-2 text-xs text-text-muted" data-testid={listQuery ? undefined : "browse-cut"}>
              {searching
                ? "Searching all public namespaces…"
                : `Showing the first ${BROWSE_LIMIT} namespaces. Search to find one past them.`}
            </p>
          )}

          {rows !== null && listQuery && answer?.full && (
            <p className="mb-2 text-xs text-text-muted" data-testid="search-cut">
              More namespaces may match “{listQuery}” than the {BROWSE_LIMIT} the search returns. Type more of the name
              to narrow it.
            </p>
          )}

          {rows !== null && searchError !== null && (
            <ListState
              kind="error"
              things="namespaces"
              error={searchError}
              onRetry={() => setSearchReads((n) => n + 1)}
            />
          )}

          {rows !== null &&
            filtered.length === 0 &&
            listQuery &&
            !searching &&
            searchError === null &&
            !offersRequest &&
            !elsewhere && (
              <ListState kind="filtered" things="public namespaces" filter={listQuery} onClear={() => setQuery("")} />
            )}

          {rows !== null && searchError === null && filtered.length > 0 && (
            <div
              ref={publicList}
              className="space-y-2"
              data-testid="browse-list"
              aria-busy={refreshing || searching || undefined}
            >
              {publicRows}
              {shown.length < filtered.length && (
                <Button
                  type="empty"
                  htmlType="button"
                  onClick={() => {
                    const next = filtered[ROW_CAP];
                    setShowAll(true);
                    // The button goes away: the focus moves to the first row it drew.
                    if (next)
                      window.setTimeout(
                        () =>
                          publicList.current
                            ?.querySelector<HTMLElement>(
                              `[data-focus-key="${CSS.escape(`space:${next.namespace}`)}"] [data-row-open]`,
                            )
                            ?.focus(),
                        0,
                      );
                  }}
                >
                  {`Show all ${filtered.length}`}
                </Button>
              )}
            </div>
          )}

          {rows !== null && elsewhere && (
            <p className={`text-sm text-text-muted ${filtered.length > 0 ? "mt-3" : ""}`}>
              <span className="font-mono">{typedName}</span>{" "}
              {/* One the caller already reads is opened there, not requested. */}
              {elsewhere === "repository" ? (
                <>
                  {typedRole ? "is a repository you read: open it in" : "is a repository: join or request it from"}{" "}
                  <Link component="button" type="button" size="sm" onClick={() => setView("code")}>
                    Repositories
                  </Link>
                </>
              ) : (
                <>
                  {typedRole
                    ? "is a collection you read: open it in the"
                    : "is a collection: ask its admin for a grant; the collections you can read are in the"}{" "}
                  {/* One you read opens selected in the Library, which reads `?collection=`. */}
                  <Link
                    component="button"
                    type="button"
                    size="sm"
                    onClick={() =>
                      typedRole ? navigate("knowledge", { query: { collection: typedName } }) : setView("knowledge")
                    }
                  >
                    Library
                  </Link>
                </>
              )}
              .
            </p>
          )}

          {rows !== null && offersRequest && (
            <div className={filtered.length > 0 ? "mt-3" : undefined}>
              <RequestAccessCard
                org={identity.org}
                typedName={typedName}
                existingRole={typedRole}
                onSuccess={() => {
                  setQuery("");
                  load();
                }}
              />
            </div>
          )}
        </section>
      </div>

      <ManagedKindSection kind="code" rows={managedCode} hint={repoHint} {...managedProps} />
      <ManagedKindSection kind="tracker" rows={managedTracker} {...managedProps} />

      <JoinDialog
        target={joinDialog}
        busy={joining}
        // The resolved rule, not `requires_approval` alone: only an open namespace admits a
        // viewer at once.
        requiresApproval={joinDialog ? joinDialog.row.join_policy !== "open" : false}
        currentRole={joinDialog ? myRole.get(joinDialog.ns) : undefined}
        onCancel={() => setJoinDialog(null)}
        onConfirm={(role) => joinDialog && onJoin(joinDialog.ns, role)}
      />

      <CreateNamespaceDialog
        open={createOpen}
        onOpenChange={setCreateOpen}
        onCreated={() => {
          setCreateOpen(false);
          load();
        }}
      />

      {manageNs && (
        <MembersDialog
          open={true}
          onOpenChange={(v) => {
            if (!v) {
              setManageNs(null);
              load();
            }
          }}
          org={identity.org}
          namespace={manageNs}
          kind={(rows?.find((r) => r.namespace === manageNs) ?? adminNs.find((r) => r.namespace === manageNs))?.kind}
          startAdding
        />
      )}
      {settingsNs && (
        <NamespaceSettingsDialog
          open={true}
          onOpenChange={(v) => {
            if (!v) {
              setSettingsNs(null);
              load();
            }
          }}
          org={identity.org}
          namespace={settingsNs}
        />
      )}
      {sqlAccessNs && (
        <SqlAccessDialog
          org={identity.org}
          namespace={sqlAccessNs}
          onOpenChange={(v) => {
            if (!v) setSqlAccessNs(null);
          }}
        />
      )}
      {guideNs && (
        <GuideDialog
          open={true}
          onOpenChange={(v) => {
            if (!v) setGuideNs(null);
          }}
          org={identity.org}
          namespace={guideNs}
          // The Memories header's rule, from the same rows: one answer for one caller.
          canEdit={canEditGuide(roleOnNamespace(whoami, mineRows, guideNs), guideNs)}
          // As the tune card's: from the same gate, so loading and the server's say show too.
          editReason={
            isPersonalCollection(guideNs)
              ? null
              : callReason(
                  "namespace.guide_set",
                  { role: roleOnNamespace(whoami, mineRows, guideNs), loading: false, rows: mineRows },
                  whoami,
                  guideNs,
                )
          }
          onSaved={load}
        />
      )}
    </PageContainer>
  );
}

const matchesSpace = (r: { namespace: string; description?: string }, q: string) =>
  !q || r.namespace.toLowerCase().includes(q) || (r.description || "").toLowerCase().includes(q);

/** Where the caller stands in a namespace: its row's open action, inline button and menu follow. */
type SpaceStanding = "none" | "pending" | "member" | "admin";

interface SpaceActions {
  withdraw: (ns: string) => void;
  settings: (ns: string) => void;
  /** The namespace's guide: read it, or edit it as a writer. */
  guide: (ns: string) => void;
  /** Who reads the namespace through the SQL views, read-only. */
  sqlAccess: (ns: string) => void;
  /** The join dialog: Join, or Request upgrade for a member. */
  join: (row: BrowseEntry) => void;
  invite: (ns: string) => void;
  leave: (ns: string) => void;
}

/**
 * One namespace: line 1 the namespace in mono and its visibility, line 2 its
 * description, line 3 its guide's summary when it has one (a link to the guide for a
 * member, raised above the open button); at the right its member count, the one inline
 * action and the More menu. The name is the row's open button (`data-row-open`), stretched
 * over the row.
 * Memoised: two hundred rows of badges, buttons and menus rendered again on every
 * keystroke in the search.
 */
const SpaceRow = memo(function SpaceRow({
  namespace,
  visibility,
  kind,
  description,
  guideSummary,
  members,
  standing,
  role,
  inherited = false,
  delegated = false,
  entry,
  joining = false,
  actions,
}: {
  namespace: string;
  visibility: string;
  kind?: string;
  description?: string;
  /** The one-line summary of the namespace's guide, when it has one. */
  guideSummary?: string;
  members?: number;
  standing: SpaceStanding;
  role?: string;
  /** The role is the creator's grant a client token reads through, not one of its own. */
  inherited?: boolean;
  delegated?: boolean;
  /** The browse row the join dialog opens on; a managed row has none (it is never joined). */
  entry?: BrowseEntry;
  joining?: boolean;
  actions: SpaceActions;
}) {
  const hintId = useId();
  const join = () => {
    if (entry) actions.join(entry);
  };
  const withdraw = () => actions.withdraw(namespace);
  const settings = () => actions.settings(namespace);
  // namespace.browse excludes restricted non-code rows; Browse removes its code rows.
  const creatorJoins =
    !!entry && joinsThroughCreator(delegated, "standard") && (standing === "none" || standing === "member");
  const open = creatorJoins ? undefined : standing === "pending" ? withdraw : standing === "admin" ? settings : join;
  const member = standing === "member" || standing === "admin";
  // Reading a guide takes a role on the namespace (a public row's visibility widens no
  // read); a viewer waiting on an upgrade still holds one.
  const canReadGuide = member || !!role;
  /** The More menu: Settings where you manage it, Guide where no summary is shown, Copy name,
   *  Leave where you belong. */
  const menu: RowMenuItem[] = [
    ...(standing === "admin" ? [{ label: "Settings", icon: "gear" as const, onSelect: settings }] : []),
    // A row whose summary is shown opens the guide from it: one way in, not two.
    ...(canReadGuide && !guideSummary
      ? [{ label: "Guide", icon: "info-in-circle" as const, onSelect: () => actions.guide(namespace) }]
      : []),
    // An admin reads it in Settings, with the SQL users' names; any other role, here.
    ...(canReadGuide && standing !== "admin"
      ? [{ label: "SQL read access", icon: "database" as const, onSelect: () => actions.sqlAccess(namespace) }]
      : []),
    {
      label: "Copy name",
      icon: "copy",
      onSelect: () =>
        void navigator.clipboard
          ?.writeText(namespace)
          .then(() => toast(`Copied ${namespace}`, "ok"))
          .catch(() => toast("Couldn't copy the name", "error")),
    },
    // A token's claim is no grant to leave: the token names the namespace. Nor is its
    // creator's grant, which namespace.leave does not drop.
    ...(member && role !== "jwt" && !inherited
      ? [{ label: "Leave", icon: "cross" as const, danger: true, onSelect: () => actions.leave(namespace) }]
      : []),
  ];
  const action =
    standing === "pending" ? (
      <Tip content="Your request is waiting for an admin">
        <Button type="secondary" htmlType="button" iconLeft="clock" onClick={withdraw}>
          Withdraw request
        </Button>
      </Tip>
    ) : standing === "admin" ? (
      <Tip content={`Invite people to ${namespace}`}>
        <Button
          type="secondary"
          htmlType="button"
          iconLeft="users"
          aria-label={`Invite people to ${namespace}`}
          onClick={() => actions.invite(namespace)}
        >
          Invite
        </Button>
      </Tip>
    ) : creatorJoins ? (
      <span id={hintId} className="text-xs text-text-muted">
        Not joinable with this token — the account that created it joins
      </span>
    ) : standing === "member" ? (
      <Tip
        content={
          role === "jwt"
            ? "Your token gives you access here — join or request a role"
            : `You're a ${role} — request ${role === "writer" ? "admin" : "writer or admin"}`
        }
      >
        <Button type="secondary" htmlType="button" onClick={join}>
          {role === "jwt" ? "Join" : "Request upgrade"}
        </Button>
      </Tip>
    ) : (
      <Button type="secondary" htmlType="button" loading={joining} onClick={join}>
        Join
      </Button>
    );
  return (
    // Back to this page focuses the namespace that had the focus.
    <ListRow data-focus-key={`space:${namespace}`}>
      <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
        <div className="min-w-0 flex-1 basis-60">
          <div className="flex flex-wrap items-center gap-2">
            <button
              type="button"
              data-row-open=""
              onClick={open}
              aria-disabled={creatorJoins || undefined}
              aria-describedby={creatorJoins ? hintId : undefined}
              className="list-row-open min-w-0 break-all font-mono text-sm text-text"
            >
              <code>{namespace}</code>
            </button>
            {/* Visibility is not a status: neutral either way. */}
            <Badge text={sentenceCase(visibility)} state="neutral" size="sm" />
            {kind && <Badge text={sentenceCase(kind)} state="neutral" size="sm" />}
          </div>
          {description && <p className="mt-0.5 truncate text-xs text-text-muted">{description}</p>}
          {guideSummary &&
            (canReadGuide ? (
              // Above the row's stretched open button, so it takes its own click; the link
              // truncates its own text, so nothing clips its ring.
              <span className="list-row-control mt-0.5 inline-flex max-w-full min-w-0 align-top">
                <Link
                  component="button"
                  type="button"
                  size="xs"
                  className="min-w-0 max-w-full"
                  data-guide-link=""
                  onClick={() => actions.guide(namespace)}
                >
                  <span className="truncate">Guide: {guideSummary}</span>
                </Link>
              </span>
            ) : (
              <p className="mt-0.5 truncate text-xs text-text-muted">Guide: {guideSummary}</p>
            ))}
        </div>
        <div className="list-row-control ml-auto flex shrink-0 items-center gap-2">
          {members !== undefined && (
            <span className="whitespace-nowrap text-xs text-text-muted tabular">
              {members} member{members === 1 ? "" : "s"}
            </span>
          )}
          {action}
          <RowMenu name={namespace} items={menu} />
        </div>
      </div>
    </ListRow>
  );
});

const MANAGED = {
  code: { label: "Repositories you manage", icon: "code", link: "Manage indexing in Repositories" },
  tracker: { label: "Tracker records you manage", icon: "flag", link: "Manage tracker sources in Repositories" },
} as const;

/**
 * The code indexes (or tracker records) someone manages: a section at the bottom of the
 * page, folded until opened (remembered per person in this browser), drawn only when it
 * has rows. Each row is the repository first and the namespace in mono under it.
 */
function ManagedKindSection({
  kind,
  rows,
  hint,
  subject,
  onInvite,
  onSettings,
  onRepositories,
}: {
  kind: keyof typeof MANAGED;
  rows: MyNamespaceEntry[];
  hint?: ReactNode;
  subject: string;
  onInvite: (ns: string) => void;
  onSettings: (ns: string) => void;
  onRepositories: () => void;
}) {
  const meta = MANAGED[kind];
  const [open, toggle] = useFold(`spaces-${kind}-${subject}`);
  const bodyId = `managed-${kind}-body`;
  if (rows.length === 0) return null;
  return (
    <section className="mt-8">
      <SectionHeading
        level={2}
        label={meta.label}
        count={rows.length}
        fold={{ open, onToggle: toggle, controls: bodyId }}
      />
      <div id={bodyId} hidden={!open} className="mt-3 space-y-2">
        {open && (
          <>
            {hint}
            {rows.map((r) => (
              <ListRow
                key={r.namespace}
                data-focus-key={`space:${r.namespace}`}
                leading={<Icon name={meta.icon} size="sm" aria-hidden="true" />}
              >
                <div className="flex items-center gap-3">
                  <div className="min-w-0 flex-1">
                    <div className="text-sm text-text truncate">{r.description || r.namespace}</div>
                    {r.description && (
                      <code className="block text-xs font-mono text-text-muted truncate">{r.namespace}</code>
                    )}
                  </div>
                  <Badge text={sentenceCase(r.visibility)} state="neutral" size="sm" />
                  <Tip content={`Invite people to ${r.namespace}`}>
                    <Button
                      type="secondary"
                      htmlType="button"
                      iconLeft="users"
                      aria-label={`Invite people to ${r.namespace}`}
                      onClick={() => onInvite(r.namespace)}
                      className="shrink-0"
                    >
                      Invite
                    </Button>
                  </Tip>
                  <RowMenu
                    name={r.namespace}
                    items={[{ label: "Settings", icon: "gear", onSelect: () => onSettings(r.namespace) }]}
                  />
                </div>
              </ListRow>
            ))}
            <Link component="button" type="button" size="sm" onClick={onRepositories}>
              {meta.link}
            </Link>
          </>
        )}
      </div>
    </section>
  );
}

function JoinDialog({
  target,
  busy,
  requiresApproval,
  currentRole,
  onCancel,
  onConfirm,
}: {
  target: { ns: string; row: BrowseEntry } | null;
  busy: string | null;
  requiresApproval: boolean;
  /** Caller's current role on `target.ns`. A viewer or writer's join is an elevation: the
   *  dialog says so, offers the roles above it and picks the next. A token's claim (`jwt`)
   *  is no grant, so its join is a newcomer's. Undefined for first-time joins. */
  currentRole?: "viewer" | "writer" | "admin" | "jwt";
  onCancel: () => void;
  onConfirm: (role: JoinRole) => void;
}) {
  const holdsGrant = currentRole === "viewer" || currentRole === "writer";
  const whoami = useStore((s) => s.whoami);
  // A newcomer starts at viewer, as a join that names no role does; a member at the next role.
  const defaultRole: JoinRole = currentRole === "writer" ? "admin" : currentRole === "viewer" ? "writer" : "viewer";
  const [role, setRole] = useState<JoinRole>(defaultRole);
  // Reset to the right default whenever a new namespace dialog opens.
  useEffect(() => {
    if (target) setRole(defaultRole);
  }, [target?.ns, defaultRole]);
  // Only the roles above the one held: asking for one held changes nothing.
  const visibleRoles = holdsGrant ? JOIN_ROLES.filter((opt) => RANK[opt.value] > RANK[currentRole]) : JOIN_ROLES;
  if (!target) return null;
  // Access no row caps (`claimStanding`) may give more than nothing, which this page cannot
  // tell: the alert says nothing of its holder's access.
  const { claimed, uncapped } = claimStanding(whoami, target.ns);
  const capped = currentRole === "jwt" && claimed;
  // What a waiting request leaves held; a capped claim's holder reads it in the notice below.
  const meanwhile = holdsGrant
    ? " You keep your current access meanwhile."
    : capped || uncapped
      ? ""
      : " The request itself gives no access until an admin approves it.";
  const willPend = (r: JoinRole) => {
    // An elevation above the role held needs an admin's approval.
    if (holdsGrant && RANK[r] > RANK[currentRole]) return true;
    const pending = JOIN_ROLES.find((x) => x.value === r)?.pending;
    return pending === "always" || (pending === "if-required" && requiresApproval);
  };
  return (
    <Modal
      open={!!target}
      onOpenChange={(v) => {
        if (!v) onCancel();
      }}
      title={`${holdsGrant ? "Request elevation on" : "Join"} ${target.ns}`}
      description={
        currentRole === "jwt"
          ? "Your token gives you access here. Pick the role you want."
          : holdsGrant
            ? `You are currently ${currentRole}. Pick the role you want.`
            : "Pick the role you want."
      }
      className="max-w-[520px] w-full"
    >
      <ChoiceGroup
        label="Role"
        value={role}
        onChange={setRole}
        options={visibleRoles.map((opt) => ({
          value: opt.value,
          label: opt.label,
          hint: willPend(opt.value) ? `${opt.blurb} Needs approval.` : opt.blurb,
        }))}
      />
      {willPend(role) && role !== "viewer" && (
        <Alert
          className="mt-3"
          state="warning"
          size="small"
          text={
            <>
              Your <strong>{role}</strong> request waits in the admin queue — you'll get a notification once it's
              approved.{meanwhile}
            </>
          }
        />
      )}
      {willPend(role) && role === "viewer" && (
        <Alert
          className="mt-3"
          state="warning"
          size="small"
          text={`This namespace requires admin approval for every join, including read-only. Your request will sit in the admin queue until reviewed.${meanwhile}`}
        />
      )}
      {capped && <ClaimCapNotice />}
      <ModalFooter>
        <Button type="secondary" htmlType="button" onClick={onCancel}>
          Cancel
        </Button>
        <Button type="primary" htmlType="button" loading={busy === target.ns} onClick={() => onConfirm(role)}>
          {willPend(role) ? `Request ${role}` : `Join as ${role}`}
        </Button>
      </ModalFooter>
    </Modal>
  );
}

/** For a caller whose access is their token's claim on the namespace: any grant row there,
 *  a join's or a request's, caps that claim. Not for a platform admin or a service account
 *  (an `sa:` subject), whose access no row of theirs may cap (`claimStanding`). */
function ClaimCapNotice() {
  return (
    <Alert
      className="mt-3"
      state="warning"
      size="small"
      text="Your access here comes from your token, and a grant here caps it: joining caps it at the role you join, and a request leaves you no access until an admin approves it, or at all if it is rejected or withdrawn."
    />
  );
}

// Inline card that appears when no public row is named what the search holds: the caller
// may have typed the exact name of a private namespace, so the card reuses that input
// rather than asking for it again.
function RequestAccessCard({
  org,
  typedName,
  existingRole,
  onSuccess,
}: {
  org: string;
  typedName: string;
  existingRole: "viewer" | "writer" | "admin" | "jwt" | undefined;
  onSuccess: () => void;
}) {
  const whoami = useStore((s) => s.whoami);
  const [role, setRole] = useState<JoinRole>("viewer");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  // Reset when the typed name changes so a fresh attempt clears stale
  // errors from a previous submit.
  useEffect(() => {
    setError(null);
  }, [typedName]);

  const standing = claimStanding(whoami, typedName);
  // A token's claim (jwt) is no grant: its holder asks as a newcomer.
  const alreadyHasIt = existingRole !== undefined && existingRole !== "jwt" && RANK[existingRole] >= RANK[role];

  const submit = async () => {
    if (!typedName || alreadyHasIt || busy) return;
    setBusy(true);
    setError(null);
    try {
      const r = await joinMembership(org, typedName, { role });
      invalidateShared("mine:");
      if (r.status === "pending") {
        const admins =
          (r.pending_admins || []).slice(0, 3).join(", ") + ((r.pending_admins?.length || 0) > 3 ? ", …" : "");
        toast(`Requested ${role} on ${typedName}. Pending admin approval${admins ? ` (${admins})` : ""}.`, "ok");
      } else {
        toast(`Joined ${typedName} as ${r.role}.`, "ok");
      }
      onSuccess();
    } catch (e) {
      // A missing namespace gets a line that says what to do instead of the server's words.
      if (e instanceof ApiError && (e.status === 404 || /does not exist/i.test(e.serverMessage))) {
        setError(
          `No namespace named "${typedName}" in ${org}. Check the spelling, or ask whoever shared it with you to confirm the exact name.`,
        );
      } else {
        setError(humanizeError(e));
      }
    } finally {
      setBusy(false);
    }
  };

  return (
    <Panel padding="none" className="p-5">
      <div className="flex items-start gap-3">
        <Icon name="globe" size="md" aria-hidden="true" className="mt-0.5 shrink-0" />
        <div className="flex-1 min-w-0">
          <div className="text-sm font-medium">
            No listed public namespace named <span className="font-mono">{typedName}</span>.
          </div>
          <div className="text-xs text-text-muted mt-1">
            If <span className="font-mono">{typedName}</span> is a private namespace someone told you about, request
            access — an admin of that namespace will see and approve.
          </div>
          <div className="mt-3 flex items-center gap-2 flex-wrap">
            <Select
              label="Role"
              orientation="horizontal"
              value={role}
              onSelect={(value) => {
                const v = oneOf(
                  JOIN_ROLES.map((o) => o.value),
                  value,
                );
                if (v !== null) setRole(v);
              }}
              className="w-56"
            >
              {JOIN_ROLES.map((o) => (
                <Select.Item key={o.value} value={o.value}>
                  {o.label}
                </Select.Item>
              ))}
            </Select>
            <Button type="primary" htmlType="button" loading={busy} disabled={alreadyHasIt} onClick={submit}>
              Request access
            </Button>
          </div>
          {alreadyHasIt && (
            <Alert
              className="mt-3"
              state="warning"
              size="small"
              text={
                <>
                  You're already <strong>{existingRole}</strong> on <span className="font-mono">{typedName}</span> —
                  that's at least {role}. Pick a higher role above to request an upgrade.
                </>
              }
            />
          )}
          {existingRole === "jwt" && standing.claimed && <ClaimCapNotice />}
          {/* With no row there, a claim capped at an ended grant or request included (list_mine
              lists none for it), a request that waits leaves nothing meanwhile. The card cannot
              see the namespace's rule, so it does not say the request waits. */}
          {existingRole === undefined && !standing.uncapped && (
            <div className="text-xs text-text-muted mt-3">
              A request that waits for an admin gives no access until one approves it.
            </div>
          )}
          {error && <div className="text-xs text-danger mt-3">{error}</div>}
        </div>
      </div>
    </Panel>
  );
}
