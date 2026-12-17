// The Skills page: the skills this server holds and the ones the caller's namespaces hold,
// a skill's own page, a check of a folder against the package rules, the authoring of a
// namespace's skill (a draft written or imported, and a delete) and its review: what
// changed, what the checks found, and the decision. Every name, description, count and
// state shown is the server's: the page keeps no record of its own.
import { lazy, Suspense, useEffect, useRef, useState } from "react";
import { Badge, type BadgeState } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { ButtonGroup } from "@clickhouse/click-ui/ButtonGroup";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { Icon } from "@clickhouse/click-ui/Icon";
import { Link } from "@clickhouse/click-ui/Link";
import { Select } from "@clickhouse/click-ui/Select";
import { Tabs } from "@clickhouse/click-ui/Tabs";
import {
  getLatestSkill,
  getSkill,
  heldRevisions,
  listSkills,
  revisionText,
  savedAt,
  SKILL_USAGE_DEFAULT_DAYS,
  skillUsage,
  type SkillDetail,
  type SkillFileEntry,
  type SkillKind,
  type SkillListResponse,
  type SkillRow,
  type SkillState,
} from "../api";
import { PastTimeControl, usePastTime } from "../components/PastTimeControl";
import { NOT_ANSWERED, SINCE } from "../lib/pastTimeWords";
import { ScopeBadge } from "../components/ScopeBadge";
import { RowSkeleton } from "../components/Skeleton";
import {
  Alert,
  ExternalLink,
  ListRow,
  ListTime,
  Loading,
  LoadingSkeleton,
  MetaList,
  MetaRow,
  PageHeader,
  SectionHeading,
  TabTrigger,
  Unavailable,
} from "../components/ui";
import { BusyButton } from "../components/ui/BusyButton";
import { DraftSearch } from "../components/ui/DraftSearch";
import { ListState } from "../components/ui/ListState";
import { ListToolbar, ListToolbarSearch } from "../components/ui/ListToolbar";
import { RowMenu, type RowMenuItem } from "../components/ui/RowMenu";
import { PageContainer } from "../layout/PageContainer";
import { callReason } from "../lib/callReason";
import { docsUrl } from "../lib/docsLinks";
import { errorLine, humanizeError } from "../lib/errorWords";
import { formatBytesShort } from "../lib/format";
import { useAbortableEffect, useMounted } from "../lib/hooks";
import { isMemoryNamespace } from "../lib/namespace";
import { roleOnNamespace, useNamespaceRoleRead, type NamespaceRoleRead } from "../lib/namespaceRole";
import { oneOf } from "../lib/oneOf";
import { isOpAbsent } from "../lib/opAbsent";
import { focusViewHeading, readBackLabel } from "../lib/place";
import { setViewParam, urlParam, useIdentity, useStore } from "../lib/state";
import { RUNS_SERVED_THIS } from "../lib/runsWords";
import { PageLink } from "../components/PageLink";
import { useLastPageFocus } from "../lib/useLastPageFocus";
import { PHONE_QUERY, useMedia } from "../lib/useMedia";
import { useOpReason } from "../lib/useOpReason";
import { useRowNav } from "../lib/useRowNav";
import { useUrlParam } from "../lib/useUrlParam";
import { AnswerText, inline } from "./assistant/AnswerText";
import { CodeBlock } from "./assistant/CodeBlock";
import { ArchiveSkillButton, ArchiveSkillDialog, archiveStateReason, type ArchiveTarget } from "./skills/ArchiveSkill";
import { ChangesTab } from "./skills/ChangesTab";
import { CheckFolder } from "./skills/CheckFolder";
import { ChecksTab } from "./skills/ChecksTab";
import { DeleteSkillButton, DeleteSkillDialog, type DeleteTarget } from "./skills/DeleteSkill";
import { EvidencePanel } from "./skills/EvidencePanel";
import type { UsageRead } from "./skills/FetchesTab";
import { forkReason, ForkSkillButton, ForkSkillDialog, forkTargets, type ForkOriginal } from "./skills/ForkSkill";
import { DownloadFile, GetItTab } from "./skills/GetIt";
import { HistoryTab } from "./skills/HistoryTab";
import { ImportFolder } from "./skills/ImportFolder";
import { NotServed } from "./skills/NotServed";
import {
  actLabel,
  authorName,
  lastDecision,
  lineageLine,
  noPublisherLine,
  revisionLine,
  revisionNotice,
  revisionState,
  signInOff,
  sourceLabel,
  sourceLine,
  sourceNote,
  STAYS_DRAFT,
} from "./skills/revision";
import { DECISION_HEADING_ID, hasDecision, ReviewBar } from "./skills/ReviewBar";
import { hasListing, NotListedNamespaces, SessionListing } from "./skills/SessionListing";
import { SkillEditor } from "./skills/SkillEditor";
import { StaleBadges, StaleMeanings } from "./skills/stale";

// Loaded when the tab is opened: a skill's page loads none of it before that.
const FetchesTab = lazy(() => import("./skills/FetchesTab").then((m) => ({ default: m.FetchesTab })));

const SEARCH_DEBOUNCE_MS = 250;
/** The longest search the server takes. */
const MAX_SEARCH_CHARS = 128;

/** The words for a skill's state. */
const STATE_LABEL: Record<SkillState, string> = {
  published: "Published",
  unpublished: "Not published",
  archived: "Archived",
};
const STATE_FILTERS = ["all", "published", "unpublished", "archived"] as const;
const SCOPES = ["all_mine", "this"] as const;

/** A skill's address on this page: the holder (`builtin` for one built into the server, else
 *  the namespace), then its name. */
function addressOf(row: SkillRow): string {
  return `${row.kind === "builtin" ? "builtin" : row.namespace}/${row.name}`;
}

/** What an address names: a skill built into the server, or a namespace's skill. Null for
 *  an address with no holder or no name. */
function skillAt(address: string): { kind: SkillKind; namespace: string; name: string } | null {
  const at = address.indexOf("/");
  const holder = address.slice(0, at);
  const name = address.slice(at + 1);
  if (at <= 0 || !name) return null;
  return holder === "builtin" ? { kind: "builtin", namespace: "", name } : { kind: "team", namespace: holder, name };
}

/** The skill an editor is open on: with no name, a new skill of the namespace. */
interface Editing {
  namespace: string;
  name: string | null;
}

export function Skills() {
  // The skill whose page is open is the address's (`?skill=`): a row opened here, Back and
  // Forward, a reload and a copied link all show the same page.
  const address = useUrlParam("skill");
  return address === null ? <SkillList /> : <SkillPage key={address} address={address} />;
}

/** The stale codes of the header namespace's skills, by name, with the namespace asked. */
interface StaleRead {
  scope: string;
  codes: Record<string, string[]>;
}

/** The pages read of one list, or the first page's failure, with what was asked. The count,
 *  the namespaces left out and the ones not listed are the newest page's. */
interface ListRead {
  scope: string;
  key: string;
  skills: SkillRow[];
  total: number | null;
  /** How many of the caller's namespaces the read left out. */
  skipped: number;
  /** The namespaces read whose skills no session of the caller is listed. */
  notListed: string[];
  /** The cursor of the page after the newest one read; empty when the list ended. */
  nextCursor: string;
  error: unknown;
}

/** What one page of `skill.list` adds to a read. */
function pageOf(answer: SkillListResponse) {
  return {
    // A count the server did not send is no count, never zero.
    total: typeof answer.total === "number" ? answer.total : null,
    skipped: (answer.namespaces_skipped ?? []).length,
    notListed: answer.namespaces_not_listed ?? [],
    nextCursor: answer.next_cursor ?? "",
  };
}

function SkillList() {
  const identity = useIdentity();
  const navigate = useStore((s) => s.navigate);
  const phone = useMedia(PHONE_QUERY);
  const whoami = useStore((s) => s.whoami);
  const mine = useStore((s) => s.myNamespaces);
  const [query, setQuery] = useState("");
  const [builtinOnly, setBuiltinOnly] = useState(false);
  // Which namespaces are read, which state a skill is in, and whether its latest revision
  // is a draft: each is sent with the read, so it covers what the server holds.
  const [within, setWithin] = useState<(typeof SCOPES)[number]>("all_mine");
  const [state, setState] = useState<(typeof STATE_FILTERS)[number]>("all");
  const [draftOnly, setDraftOnly] = useState(false);
  // Bumped by Clear filters: the search box empties with the filters.
  const [searchBox, setSearchBox] = useState(0);
  // Bumped by Retry, and by a save or a delete, whose row the list must show or drop.
  const [reads, setReads] = useState(0);
  const [read, setRead] = useState<ListRead | null>(null);
  // A later page that failed, with the list's key and the cursor asked.
  const [moreFailed, setMoreFailed] = useState<{ key: string; cursor: string; error: unknown } | null>(null);
  const [editing, setEditing] = useState<Editing | null>(null);
  const [deleting, setDeleting] = useState<DeleteTarget | null>(null);
  const [archiving, setArchiving] = useState<ArchiveTarget | null>(null);
  const [forking, setForking] = useState<ForkOriginal | null>(null);
  const rowNav = useRowNav();

  const scope = `${identity.org}/${identity.namespace}`;
  const key = `${scope}/${builtinOnly}/${within}/${state}/${draftOnly}/${query}/${reads}`;
  // What every page of this list is asked with; a later page adds the cursor.
  const asks = {
    kind: builtinOnly ? ("builtin" as const) : ("all" as const),
    scope: within,
    state,
    openDraftOnly: draftOnly,
    query,
  };
  useAbortableEffect(
    async (signal, live) => {
      const asked = { scope, key };
      // A first page starts the list again: a later page that failed before it is not this
      // list's failure, although a filter set and taken off gives the same key.
      try {
        const answer = await listSkills(identity, { ...asks, signal });
        if (!live()) return;
        setMoreFailed(null);
        setRead({ ...asked, skills: answer.skills ?? [], ...pageOf(answer), error: null });
      } catch (e) {
        if (!live()) return;
        setMoreFailed(null);
        setRead({ ...asked, skills: [], total: null, skipped: 0, notListed: [], nextCursor: "", error: e });
      }
    },
    [identity.org, identity.namespace, builtinOnly, within, state, draftOnly, query, reads],
  );

  // Rows of another namespace never show under this one; rows of this one stay, marked
  // busy, while a new search or filter is read.
  const here = read?.scope === scope ? read : null;
  const current = here?.key === key ? here : null;
  const error = current?.error ?? null;
  const shown = error === null && here && here.error === null ? here : null;

  // Load more: the page after the newest one, asked with the same search and filters. The
  // key of the list a read was pressed on stamps the read in flight and its failure, so
  // neither shows under another search, filter or namespace, or after a reload. A failure
  // also holds its cursor: it shows only while the list drawn still waits on that page.
  const drawnKey = useRef(key);
  drawnKey.current = key;
  const mounted = useMounted();
  const [moreKey, setMoreKey] = useState<string | null>(null);
  const loadingMore = moreKey === key;
  const moreError = moreFailed?.key === key && moreFailed.cursor === current?.nextCursor ? moreFailed.error : null;
  const listBox = useRef<HTMLDivElement | null>(null);
  const markShown = useLastPageFocus({
    loading: loadingMore,
    more: !!current?.nextCursor,
    rows: () =>
      [...(listBox.current?.querySelectorAll<HTMLElement>("[data-row-open]") ?? [])].map((el) => [
        el.dataset.key ?? "",
        el,
      ]),
    fallback: () => null,
  });
  const loadMore = async () => {
    if (!current || !current.nextCursor || loadingMore) return;
    const pressed = current.key;
    const cursor = current.nextCursor;
    markShown(current.skills.map(addressOf));
    setMoreKey(pressed);
    try {
      const answer = await listSkills(identity, { ...asks, cursor });
      // A page of a list the page has left is dropped: its rows belong to another search.
      if (!mounted.current || drawnKey.current !== pressed) return;
      setMoreFailed(null);
      setRead((held) =>
        held?.key === pressed && held.nextCursor === cursor
          ? { ...held, skills: [...held.skills, ...(answer.skills ?? [])], ...pageOf(answer) }
          : held,
      );
    } catch (e) {
      // As for a page that answers: a failure of a list the page has left is dropped.
      if (mounted.current && drawnKey.current === pressed) setMoreFailed({ key: pressed, cursor, error: e });
    } finally {
      if (mounted.current) setMoreKey((held) => (held === pressed ? null : held));
    }
  };

  // What needs attention on the header namespace's skills: one read, made only while the
  // list shows a skill of that namespace. It asks the shortest window, because a row
  // shows the codes and no count. The labels are an addition to the rows: without an
  // answer the rows stand as the list read drew them.
  const [stale, setStale] = useState<StaleRead | null>(null);
  const listsOwn = !!shown?.skills.some((r) => r.kind !== "builtin" && r.namespace === identity.namespace);
  useAbortableEffect(
    async (signal, live) => {
      if (!listsOwn) return;
      try {
        const answer = await skillUsage(identity, { days: 1, signal });
        const codes = Object.fromEntries((answer.skills ?? []).map((s) => [s.name, s.stale ?? []]));
        if (live()) setStale({ scope, codes });
      } catch {
        if (live()) setStale(null);
      }
    },
    [identity.org, identity.namespace, listsOwn, reads],
  );
  const staleOf = (row: SkillRow): string[] =>
    stale?.scope === scope && row.namespace === identity.namespace ? (stale.codes[row.name] ?? []) : [];
  const filtering = builtinOnly || within !== "all_mine" || state !== "all" || draftOnly || query !== "";
  const clearFilters = () => {
    setQuery("");
    setBuiltinOnly(false);
    setWithin("all_mine");
    setState("all");
    setDraftOnly(false);
    setSearchBox((n) => n + 1);
  };

  // A skill is written to the namespace the header shows, and only a memory namespace
  // holds one. A row's actions follow the role on the row's own namespace.
  const roleRead = useNamespaceRoleRead(identity.namespace);
  const roleOn = (namespace: string): NamespaceRoleRead =>
    namespace === identity.namespace
      ? roleRead
      : { ...roleRead, role: roleOnNamespace(whoami, roleRead.rows, namespace) };
  const holdsSkills = isMemoryNamespace(identity.namespace, mine);
  const newReason = callReason("skill.save", roleRead, whoami, identity.namespace);
  const newSkill = () => setEditing({ namespace: identity.namespace, name: null });
  const reload = () => setReads((n) => n + 1);

  // The empty state of a writer's namespace offers New skill: the header's copy of it
  // leaves while that one shows.
  const noneHeld =
    !!current && current.error === null && !filtering && !current.skills.some((r) => r.kind !== "builtin");
  const offeredBelow = noneHeld && holdsSkills && newReason === null;
  const header = (action: boolean) => (
    <PageHeader
      title="Skills"
      actions={
        action ? (
          <>
            <CheckFolder />
            {holdsSkills && <ImportFolder onSaved={reload} />}
            {holdsSkills && !offeredBelow && (
              <Unavailable reason={newReason}>
                <Button type="primary" htmlType="button" iconLeft="plus" onClick={newSkill}>
                  New skill
                </Button>
              </Unavailable>
            )}
          </>
        ) : undefined
      }
    >
      <span className="hidden sm:contents">
        <ScopeBadge kind="namespace" value={identity.namespace} />
      </span>
    </PageHeader>
  );
  if (error !== null && isOpAbsent(error)) {
    return (
      <PageContainer>
        {header(false)}
        <NotServed />
      </PageContainer>
    );
  }

  const count =
    current && current.error === null && current.total !== null && current.skills.length > 0
      ? countText(current.skills.length, current.total)
      : undefined;
  const filter = (
    <>
      <Select
        value={within}
        onSelect={(value) => setWithin(oneOf(SCOPES, value) ?? "all_mine")}
        triggerProps={{ "aria-label": "Namespace" }}
        className="w-auto"
      >
        <Select.Item value="all_mine">All my namespaces</Select.Item>
        <Select.Item value="this">{identity.namespace} only</Select.Item>
      </Select>
      <Select
        value={state}
        onSelect={(value) => setState(oneOf(STATE_FILTERS, value) ?? "all")}
        triggerProps={{ "aria-label": "State" }}
        className="w-auto"
      >
        <Select.Item value="all">Any state</Select.Item>
        <Select.Item value="published">{STATE_LABEL.published}</Select.Item>
        <Select.Item value="unpublished">{STATE_LABEL.unpublished}</Select.Item>
        <Select.Item value="archived">{STATE_LABEL.archived}</Select.Item>
      </Select>
      <Checkbox label="Waiting for review" checked={draftOnly} onCheckedChange={(c) => setDraftOnly(c === true)} />
      <Checkbox
        label="Built into this server"
        checked={builtinOnly}
        onCheckedChange={(c) => setBuiltinOnly(c === true)}
      />
      {/* The read's own word on what it left out, never a count the page made. */}
      {current && current.skipped > 0 && (
        <span className="text-xs text-text-muted">
          {current.skipped === 1
            ? "1 of your namespaces is not shown"
            : `${current.skipped.toLocaleString()} of your namespaces are not shown`}
        </span>
      )}
    </>
  );
  // A namespace's skill opens at its latest revision, which the address then names. A draft
  // that waits opens on Changes for a caller who decides on it in the row's namespace.
  const open = (row: SkillRow) =>
    navigate("skills", {
      query: {
        skill: addressOf(row),
        ...(row.kind !== "builtin" && row.latest_revision ? { revision: String(row.latest_revision) } : {}),
        ...(row.open_draft && callReason("skill.decide", roleOn(row.namespace), whoami, row.namespace) === null
          ? { revision: String(row.open_draft.revision), tab: "changes" }
          : {}),
      },
      back: "Skills",
    });
  // The namespaces a fork may go to, read once for the list: each row leaves its own out.
  const writable = forkTargets(whoami, roleRead.rows, "", identity.namespace);
  const menu = (row: SkillRow): RowMenuItem[] => [
    {
      label: "Edit…",
      icon: "pencil",
      reason: callReason("skill.save", roleOn(row.namespace), whoami, row.namespace),
      onSelect: () => setEditing({ namespace: row.namespace, name: row.name }),
    },
    {
      label: "Fork to another namespace…",
      icon: "share-network",
      reason: forkReason(
        row,
        roleRead,
        whoami,
        writable.filter((n) => n !== row.namespace),
      ),
      onSelect: () => setForking({ namespace: row.namespace, name: row.name }),
    },
    {
      label: "Archive…",
      icon: "folder-closed",
      reason: callReason("skill.decide", roleOn(row.namespace), whoami, row.namespace) ?? archiveStateReason(row.state),
      onSelect: () => setArchiving({ namespace: row.namespace, name: row.name }),
    },
    {
      label: "Delete…",
      icon: "trash",
      danger: true,
      reason: callReason("skill.delete", roleOn(row.namespace), whoami, row.namespace),
      onSelect: () => setDeleting({ namespace: row.namespace, name: row.name, revision: 0 }),
    },
  ];
  const builtin = shown?.skills.filter((r) => r.kind === "builtin") ?? [];
  const held = shown?.skills.filter((r) => r.kind !== "builtin") ?? [];

  return (
    <PageContainer>
      {header(true)}
      <ListToolbar label="Search and filters" count={count}>
        <ListToolbarSearch>
          <DraftSearch
            key={searchBox}
            onSearch={(text) => setQuery(text.trim())}
            settle={{ debounceMs: SEARCH_DEBOUNCE_MS }}
            placeholder="Search skills by name or description"
            aria-label="Search skills"
            maxLength={MAX_SEARCH_CHARS}
          />
        </ListToolbarSearch>
        {!phone && filter}
      </ListToolbar>
      {/* A phone's toolbar has room for the search only: the filters sit under it. */}
      {phone && <div className="mb-3 flex flex-wrap items-center gap-2">{filter}</div>}
      {!holdsSkills && (
        <div className="mb-3">
          <Alert
            state="info"
            text="Skills live in memory namespaces. Pick one in the header to write or import a skill."
          />
        </div>
      )}

      {current && current.error === null && <NotListedNamespaces namespaces={current.notListed} />}
      {error !== null && <ListState kind="error" things="skills" error={error} onRetry={reload} />}
      {/* Also the read in flight after an answer with no rows: there are no rows to mark busy. */}
      {error === null && current === null && (shown === null || shown.skills.length === 0) && (
        <LoadingSkeleton label="Loading skills">
          <div className="space-y-2">
            <RowSkeleton />
            <RowSkeleton />
            <RowSkeleton />
          </div>
        </LoadingSkeleton>
      )}
      {/* Said only of the read of what is asked now: a new filter's read in flight is not it. */}
      {current && current.error === null && current.skills.length === 0 && filtering && (
        <ListState kind="filtered" things="skills" filter={query || undefined} onClear={clearFilters} />
      )}
      {/* No namespace of the caller holds a skill: said above the built-in ones. */}
      {noneHeld && holdsSkills && (
        <div className="mb-4">
          <ListState
            kind="empty"
            icon="puzzle-piece"
            title="No skills yet"
            description={`A skill is a folder of instructions an agent loads by its description. The skills of your namespaces are listed here: the published ones, and the drafts where you can write.${signInOff(whoami) ? ` ${STAYS_DRAFT}` : ""}`}
            action={offeredBelow ? { label: "New skill", onClick: newSkill } : undefined}
          />
        </div>
      )}
      {shown && shown.skills.length > 0 && (
        <div
          ref={(el) => {
            listBox.current = el;
            rowNav(el);
          }}
          aria-busy={shown !== current || loadingMore || undefined}
          className="space-y-4"
        >
          {held.length > 0 && <SkillRows label="Skills" rows={held} onOpen={open} menu={menu} staleOf={staleOf} />}
          {builtin.length > 0 && (
            <section aria-labelledby="skills-builtin">
              <SectionHeading id="skills-builtin" level={2} label="Built into this server" />
              <div className="mb-2 text-sm text-text-muted">
                <p className="m-0">
                  These are the skills this server holds. Each one's page says how the server serves it.
                </p>
                {/* On a line of its own: in the sentence, only its colour would tell it from the text. */}
                <div>
                  <ExternalLink href={docsUrl("features/integrations/standalone-skills.md")}>
                    Install them without the plugin
                  </ExternalLink>
                </div>
              </div>
              <SkillRows label="Built into this server" rows={builtin} onOpen={open} />
            </section>
          )}
        </div>
      )}
      {/* The next page of the list drawn. A page that failed leaves the rows as they are: the
          same button, so the focus stays on it, then reads that cursor again. */}
      {current && current.error === null && current.nextCursor && (
        <div className="mt-3 space-y-2">
          {moreError !== null && (
            <Alert
              role="alert"
              state="danger"
              text={`Couldn't load more skills: ${errorLine(moreError, { read: true })}`}
            />
          )}
          <BusyButton type="secondary" htmlType="button" fillWidth busy={loadingMore} onClick={() => void loadMore()}>
            {moreError !== null ? "Retry" : "Load more"}
          </BusyButton>
        </div>
      )}
      {editing && (
        <SkillEditor
          namespace={editing.namespace}
          name={editing.name}
          onClose={(saved) => {
            setEditing(null);
            if (saved) reload();
          }}
        />
      )}
      {deleting && (
        <DeleteSkillDialog
          target={deleting}
          onClose={(deleted) => {
            setDeleting(null);
            if (deleted) reload();
          }}
        />
      )}
      {archiving && (
        <ArchiveSkillDialog
          target={archiving}
          onClose={(archived) => {
            setArchiving(null);
            if (archived) reload();
          }}
        />
      )}
      {/* A fork that was stored opens its draft's page: the list is left. */}
      {forking && <ForkSkillDialog original={forking} onClose={() => setForking(null)} />}
    </PageContainer>
  );
}

/** The toolbar's count, from the server's total: "73 skills", or "50 of 73 skills" while
 *  the rows drawn are fewer than match. */
function countText(shown: number, total: number): string {
  const noun = total === 1 ? "skill" : "skills";
  return shown < total
    ? `${shown.toLocaleString()} of ${total.toLocaleString()} ${noun}`
    : `${total.toLocaleString()} ${noun}`;
}

/** The rows of one group. A namespace's skill also shows its state, the revision that is
 *  served, a mark for a draft the read answered, a label for each stale code with what it
 *  means, when it last changed, and its menu. */
function SkillRows({
  label,
  rows,
  onOpen,
  menu,
  staleOf,
}: {
  label: string;
  rows: SkillRow[];
  onOpen: (row: SkillRow) => void;
  menu?: (row: SkillRow) => RowMenuItem[];
  staleOf?: (row: SkillRow) => string[];
}) {
  return (
    <ul aria-label={label} className="space-y-2">
      {rows.map((row) => (
        <li key={addressOf(row)}>
          <ListRow
            data-focus-key={`skill:${addressOf(row)}`}
            trailing={menu && <RowMenu name={row.name} items={menu(row)} />}
          >
            <div className="flex min-w-0 flex-wrap items-baseline gap-x-2 gap-y-1">
              <button
                type="button"
                data-row-open=""
                data-key={addressOf(row)}
                onClick={() => onOpen(row)}
                className="list-row-open min-w-0 break-all font-mono text-sm text-text"
              >
                {row.name}
              </button>
              <span className="text-xs text-text-muted">
                {row.kind === "builtin" ? "Built into this server" : <span className="font-mono">{row.namespace}</span>}
              </span>
              {row.kind !== "builtin" && (
                <>
                  {row.state && (
                    <Badge
                      text={STATE_LABEL[row.state]}
                      state={row.state === "published" ? "success" : "neutral"}
                      size="sm"
                    />
                  )}
                  {/* Only where the read answered a draft: the page infers none. */}
                  {row.open_draft && <Badge text="A draft waits" state="info" size="sm" />}
                  <StaleBadges codes={staleOf?.(row) ?? []} />
                  {!!row.published_revision && (
                    <span className="text-xs text-text-muted">revision {row.published_revision}</span>
                  )}
                  <ListTime time={row.updated_at} quiet className="text-xs text-text-muted" />
                </>
              )}
            </div>
            {row.description && <p className="m-0 mt-0.5 line-clamp-2 text-xs text-text-muted">{row.description}</p>}
            <StaleMeanings codes={staleOf?.(row) ?? []} className="mt-0.5" />
          </ListRow>
        </li>
      ))}
    </ul>
  );
}

/** One read of a skill, or its failure, with what was asked. */
interface SkillRead {
  key: string;
  detail: SkillDetail | null;
  error: unknown;
}

const SKILL_TABS = ["files", "changes", "checks", "history", "fetches", "get"] as const;
type SkillTab = (typeof SKILL_TABS)[number];
const TAB_LABEL: Record<SkillTab, string> = {
  files: "Files",
  changes: "Changes",
  checks: "Checks",
  history: "History",
  fetches: "Fetches",
  get: "Get it",
};

function SkillPage({ address }: { address: string }) {
  const identity = useIdentity();
  const navigate = useStore((s) => s.navigate);
  const skill = skillAt(address);
  const team = skill?.kind === "team";
  // A built-in is read under the header's namespace; a namespace's skill in its own.
  const namespace = team ? skill.namespace : identity.namespace;
  // The revision the address names; without one, a namespace's skill opens at its latest.
  const asked = team ? revisionParam() : 0;
  const [reads, setReads] = useState(0);
  const [read, setRead] = useState<SkillRead | null>(null);
  const [view, setView] = useState<"raw" | "rendered">("raw");
  const [editing, setEditing] = useState(false);
  // The dialog that forks the original's new revision into this namespace is open.
  const [forkingAgain, setForkingAgain] = useState(false);
  const [tab, setTab] = useState<SkillTab>(() => oneOf(SKILL_TABS, urlParam("tab")) ?? "files");
  // The revision Changes compares with the latest one: 0 is the published revision.
  const [compared, setCompared] = useState(0);
  // The person asked to review an archived skill's latest revision.
  const [reviewing, setReviewing] = useState(false);
  // The server's refusal of the last decision, shown with the read that followed it.
  const [refused, setRefused] = useState<unknown>(null);
  // Set by a press in the Decision section, until the focus was moved for it.
  const [toDecision, setToDecision] = useState(false);
  const saveReason = useOpReason("skill.save", namespace);
  const forkAgainReason = useOpReason("skill.fork", namespace);
  // The record time the page reads a namespace's skill at (`?known_as_of=`); a built-in
  // has no recorded history.
  const [time, setTime] = usePastTime();
  const at = team ? time.knownAsOf : null;

  const key = `${identity.org}/${namespace}/${asked}/${reads}/${at ?? ""}`;
  useAbortableEffect(
    async (signal, live) => {
      // An address that names no skill is the not-found state, with no read.
      if (skill === null) return;
      const id = { org: identity.org, namespace };
      try {
        const detail =
          skill.kind === "builtin"
            ? await getSkill(id, { name: skill.name, kind: skill.kind }, { signal })
            : at
              ? await readSkillAt(id, skill.name, at, signal)
              : await readTeamSkill(id, skill.name, asked, signal);
        if (live()) setRead({ key, detail, error: null });
      } catch (e) {
        if (live()) setRead({ key, detail: null, error: e });
      }
    },
    [identity.org, namespace, skill?.kind, skill?.name, asked, reads, at],
  );
  const now = read?.key === key ? read : null;
  // The answer of a read at a time, found or not: its coverage and what happened since.
  const then = at ? (now?.detail ?? null) : null;
  const since = then?.since ? SKILL_SINCE[then.since] : undefined;
  // What the request ledger holds of a namespace's skill over the window the Fetches tab
  // shows: the tab is drawn from this read. A decision changes what is stale, so it is
  // made again with each read of the skill.
  const [days, setDays] = useState<number>(SKILL_USAGE_DEFAULT_DAYS);
  const [usageReads, setUsageReads] = useState(0);
  const [usageRead, setUsageRead] = useState<(UsageRead & { key: string }) | null>(null);
  // The stale codes of the newest answered read of this skill and this page read, which
  // the header and the Decision section draw. The codes do not depend on the window: a
  // change of window does not blink them, and a failed read of another window leaves them
  // as the last answer drew them.
  const [staleRead, setStaleRead] = useState<{ scope: string; codes: string[] } | null>(null);
  const staleScope = `${identity.org}/${namespace}/${skill?.name}/${reads}`;
  const usageKey = `${staleScope}/${days}/${usageReads}`;
  useAbortableEffect(
    async (signal, live) => {
      if (skill?.kind !== "team") return;
      try {
        const answer = await skillUsage({ org: identity.org, namespace }, { name: skill.name, days, signal });
        if (!live()) return;
        setUsageRead({ key: usageKey, answer, error: null });
        const codes = (answer.skills ?? []).find((s) => s.name === skill.name)?.stale ?? [];
        setStaleRead({ scope: staleScope, codes });
      } catch (e) {
        if (live()) setUsageRead({ key: usageKey, answer: null, error: e });
      }
    },
    [identity.org, namespace, skill?.kind, skill?.name, reads, days, usageReads],
  );
  const usage = usageRead?.key === usageKey ? usageRead : null;
  // A press in the Decision section redraws it, most often from a new read, and the
  // control pressed is gone with what it was drawn from. The focus then goes to the
  // section's heading once it is drawn again, or to the page's when the answer has none.
  useEffect(() => {
    if (!toDecision || now === null) return;
    setToDecision(false);
    const heading = document.getElementById(DECISION_HEADING_ID);
    if (heading) heading.focus();
    else focusViewHeading();
  }, [toDecision, now]);
  const detail = now?.detail?.found ? now.detail : null;
  const missing = skill === null || (now !== null && now.error === null && detail === null);
  const text = detail ? revisionText(detail) : null;
  const notice = detail ? revisionNotice(detail) : "";
  const revision = detail?.revision ?? 0;
  // The history is answered to a writer of the namespace alone: with it the page is the
  // review of the revision, and without it the page of what was published.
  const reviewable = team && (detail?.history ?? []).length > 0;
  // Whether the Decision section is drawn: a refusal is shown in it, where the focus goes.
  const hasSection = detail !== null && reviewable && hasDecision(detail);
  const held = detail ? heldRevisions(detail) : [];
  const latest = held.at(-1) ?? 0;
  // The two revisions Changes compares, when the read answered a second one: for a writer
  // the latest against the one picked in History, else the published one; for any other
  // reader a superseded revision against the published one.
  const sides = !detail
    ? null
    : reviewable
      ? held.length > 1
        ? { from: compared, to: latest }
        : null
      : team && detail.revision_state === "superseded" && detail.state === "published"
        ? { from: revision, to: 0 }
        : null;
  // The routes to a skill are those to its published revision: a skill that serves none has no tab for them.
  const served = team && detail?.state === "published";
  // The server reports the fetches of the skills it lists to the caller: a served one to
  // every reader, any other to a writer alone.
  const counted = served || reviewable;
  const offered = (t: SkillTab) =>
    t === "files" || (t === "changes" ? sides !== null : t === "get" ? served : t === "fetches" ? counted : reviewable);
  const shown = offered(tab) ? tab : "files";
  const selectTab = (t: SkillTab) => {
    setTab(t);
    setViewParam("tab", t === "files" ? null : t);
  };
  const state = detail?.revision_state ? revisionState(detail.revision_state) : null;
  const decision = detail && reviewable ? lastDecision(detail, revision) : null;
  const noPublisher = detail ? noPublisherLine(detail.no_publisher, namespace) : "";
  const staleCodes = detail && staleRead?.scope === staleScope ? staleRead.codes : [];
  const lineage = detail && team ? lineageLine(detail) : null;
  // The original a fork is made from again: named only where the server answered it, and
  // only while the usage read says it serves another revision.
  const forkAgain = staleCodes.includes("fork_original_changed") ? (lineage?.original ?? null) : null;
  const openSkill = (address: string) => navigate("skills", { query: { skill: address } });
  const readAgain = () => setReads((n) => n + 1);
  // Opens another revision of the skill on this page. A refusal was of the revision left.
  const openRevision = (n: number) => {
    if (n === revision) return;
    setViewParam("revision", String(n));
    setRefused(null);
    readAgain();
  };
  // After a save or a revision's delete the address names no revision, so the read that
  // follows answers the latest one the skill holds.
  const showLatest = () => {
    setViewParam("revision", null);
    setRefused(null);
    readAgain();
  };

  // The way back: the entry the row was opened from (its scroll and focus restored), else
  // the list, for a page a link or a reload opened.
  const back = readBackLabel();
  return (
    <PageContainer>
      <div className="mb-2">
        <Link
          component="button"
          type="button"
          size="sm"
          onClick={() => (back ? history.back() : navigate("skills", { query: {} }))}
        >
          <Icon name="arrow-left" size="sm" aria-hidden="true" />
          Back to {back ?? "Skills"}
        </Link>
      </div>
      <PageHeader
        title={detail ? detail.name : "Skills"}
        tab={detail ? TAB_LABEL[shown] : undefined}
        actions={
          detail && team && at ? (
            // The skill of then is read, not written: Edit stays in view with the reason.
            <Unavailable reason={PAST_READ_ONLY}>
              <Button type="primary" htmlType="button" iconLeft="pencil">
                Edit
              </Button>
            </Unavailable>
          ) : detail && team ? (
            <>
              <ForkSkillButton original={{ namespace, name: detail.name }} kind="team" state={detail.state} />
              <ArchiveSkillButton
                target={{ namespace, name: detail.name }}
                state={detail.state}
                onArchived={() => {
                  setRefused(null);
                  readAgain();
                }}
              />
              <DeleteSkillButton
                target={{ namespace, name: detail.name, revision: 0 }}
                label="Delete…"
                onDeleted={() => navigate("skills", { query: {} })}
              />
              <Unavailable reason={saveReason}>
                <Button type="primary" htmlType="button" iconLeft="pencil" onClick={() => setEditing(true)}>
                  Edit
                </Button>
              </Unavailable>
            </>
          ) : detail ? (
            // A built-in belongs to no namespace: the control stays in view with the reason.
            <ForkSkillButton original={{ namespace: "", name: detail.name }} kind="builtin" state="" />
          ) : undefined
        }
      >
        {detail && !team && <span className="text-xs text-text-muted">Built into this server</span>}
        {detail && team && <span className="font-mono text-xs text-text-muted">{namespace}</span>}
        <StaleBadges codes={staleCodes} />
      </PageHeader>
      <StaleMeanings codes={staleCodes} className="mb-3" />
      {forkAgain && (
        <div className="mb-3">
          <Unavailable reason={at ? PAST_READ_ONLY : forkAgainReason}>
            <Button type="secondary" htmlType="button" iconLeft="share-network" onClick={() => setForkingAgain(true)}>
              Fork the original's new revision
            </Button>
          </Unavailable>
        </div>
      )}
      {detail && !team && (
        <div className="mb-3 text-sm">
          <ExternalLink href={docsUrl("features/skills.md", "fork-a-skill-to-another-namespace")}>
            Add a skill of your own beside it
          </ExternalLink>
        </div>
      )}
      {team && (
        <div className="mb-4 space-y-2">
          <PastTimeControl recordOnly time={time} onChange={setTime} coverage={then?.coverage ?? null} />
          {since && (
            <div data-testid="skill-since">
              <Badge size="sm" state={since.state} text={since.text} />
            </div>
          )}
        </div>
      )}
      {/* One state for a skill that is not there and one the caller may not read, and
          nothing of the address in it. At a time, the same for one that served nothing then. */}
      {missing && (
        <Alert
          role="status"
          state="info"
          text={
            !at
              ? "No skill with this name on this server."
              : then?.since === "deleted"
                ? "The revision published at that time was deleted since. Its text is not kept."
                : "Nothing was published under this name at that time."
          }
        />
      )}
      {now?.error != null &&
        (isOpAbsent(now.error) ? (
          <NotServed />
        ) : (
          <ListState kind="error" things="this skill" error={now.error} onRetry={readAgain} />
        ))}
      {skill !== null && now === null && <Loading label="Loading skill" />}
      {/* The server's words for a decision it refused, while no Decision section is drawn to
          show them in: the read after it is in flight, or left no decision. The view is at
          its top then, and the page's heading takes the focus without scrolling. */}
      {refused !== null && !hasSection && (
        <div className="mb-4">
          <Alert role="alert" state="danger" text={<span>{inline(humanizeError(refused))}</span>} />
        </div>
      )}
      {detail && text && (
        <div className="space-y-4">
          {/* The server's own words for how it serves the skill, or for whether the revision
              was reviewed (with the page's word for a revision sent back); a name in
              backticks is code. Text that is not served is marked. */}
          {(notice || text.unserved) && (
            <Alert
              state={text.unserved ? "warning" : "info"}
              text={<span>{notice ? inline(notice) : "Not reviewed."}</span>}
            />
          )}
          {hasListing(detail) && <SessionListing detail={detail} org={identity.org} namespace={namespace} />}
          {team && (
            <MetaList>
              <MetaRow label="State">
                {detail.state ? STATE_LABEL[detail.state] : "—"}
                {/* Why the draft shown may have nobody to publish it, as the decision bar
                    says it, in place of the line that says who it waits for. */}
                {noPublisher ? (
                  <span className="block text-xs text-text-muted">{noPublisher}</span>
                ) : (
                  // The open draft shown waits; a draft sent back, or one a newer
                  // revision replaced, waits for nothing.
                  detail.state === "unpublished" &&
                  detail.revision_state === "draft" &&
                  detail.open_draft?.revision === revision && (
                    <span className="block text-xs text-text-muted">
                      {detail.self_publish
                        ? "Waits to be published. You can publish it."
                        : "Waits for an administrator, signed in as a person, to publish it."}
                    </span>
                  )
                )}
                {detail.state === "archived" && (
                  <span className="block text-xs text-text-muted">Pulled copies stay where they are.</span>
                )}
              </MetaRow>
              <MetaRow label="Revision">
                <span className="flex flex-wrap items-center gap-x-3 gap-y-1">
                  <span>
                    {revisionLine(revision, "", savedAt(detail, revision))}
                    {state && ` · ${state.label}`}
                  </span>
                  {state?.means && <span className="text-xs text-text-muted">{state.means}</span>}
                  {!at && (
                    <DeleteSkillButton
                      target={{
                        namespace,
                        name: detail.name,
                        revision,
                        served: detail.revision_state === "published",
                      }}
                      label="Delete this revision"
                      // The last revision's delete leaves no skill: back to the list.
                      onDeleted={() =>
                        heldRevisions(detail).length > 1 ? showLatest() : navigate("skills", { query: {} })
                      }
                    />
                  )}
                </span>
              </MetaRow>
              <MetaRow label="Author">{detail.author ? authorName(detail.author) : "—"}</MetaRow>
              <MetaRow label="Contributors">{(detail.contributors ?? []).map(authorName).join(", ") || "—"}</MetaRow>
              <SourceRow detail={detail} />
              {/* Where a forked revision's text came from, as the server answered it. */}
              {lineage && (
                <MetaRow label="Fork">
                  {lineage.lead}
                  {lineage.original && (
                    <>
                      {" "}
                      <Link
                        component="button"
                        type="button"
                        onClick={() => openSkill(`${lineage.original?.namespace}/${lineage.original?.name}`)}
                      >
                        {lineage.original.namespace}/{lineage.original.name}
                      </Link>
                      , revision {lineage.original.revision}
                    </>
                  )}
                </MetaRow>
              )}
              {/* Who decided last on this revision, when, and the note they left. */}
              {decision && (
                <MetaRow label="Last decision">
                  <span className="flex flex-wrap items-center gap-x-2">
                    <span>
                      {actLabel(decision.act)}
                      {decision.actor && ` by ${authorName(decision.actor)}`}
                    </span>
                    <ListTime time={decision.at} quiet className="text-xs text-text-muted" />
                  </span>
                  {decision.note && <span className="block wrap-anywhere">{decision.note}</span>}
                </MetaRow>
              )}
            </MetaList>
          )}
          {!team && (
            <MetaList>
              <SourceRow detail={detail} />
            </MetaList>
          )}
          {detail.description && !hasListing(detail) && (
            <p className="m-0 text-sm wrap-anywhere">{detail.description}</p>
          )}
          <section aria-labelledby="skill-text">
            <SectionHeading id="skill-text" level={2} label="SKILL.md" />
            <div className="mb-2 flex flex-wrap items-center gap-x-3">
              <ButtonGroup
                aria-label="Show the text"
                options={[
                  { value: "raw", label: "Raw" },
                  { value: "rendered", label: "Rendered" },
                ]}
                selected={view}
                onClick={(v) => setView(v === "rendered" ? "rendered" : "raw")}
              />
              <DownloadFile
                namespace={namespace}
                name={detail.name}
                kind={team ? "team" : "builtin"}
                revision={revision}
                path="SKILL.md"
                text={text.content}
              />
            </div>
            {/* The rendered view draws emphasis, lists, tables and code as text nodes: a link
                or an image in the skill shows as it is written, and nothing is fetched. */}
            {view === "raw" ? (
              <CodeBlock testId="skill-raw">{text.content}</CodeBlock>
            ) : (
              <div data-testid="skill-rendered">
                <AnswerText text={text.content} />
              </div>
            )}
          </section>
          <Tabs value={shown} onValueChange={(v) => selectTab(oneOf(SKILL_TABS, v) ?? "files")}>
            <Tabs.TriggersList aria-label="Skill sections" className="mb-3">
              <TabTrigger value="files">{TAB_LABEL.files}</TabTrigger>
              {sides && <TabTrigger value="changes">{TAB_LABEL.changes}</TabTrigger>}
              {reviewable && <TabTrigger value="checks">{TAB_LABEL.checks}</TabTrigger>}
              {reviewable && <TabTrigger value="history">{TAB_LABEL.history}</TabTrigger>}
              {counted && <TabTrigger value="fetches">{TAB_LABEL.fetches}</TabTrigger>}
              {served && <TabTrigger value="get">{TAB_LABEL.get}</TabTrigger>}
            </Tabs.TriggersList>
            <Tabs.Content value="files">
              <SkillFiles
                key={key}
                namespace={namespace}
                name={detail.name}
                kind={team ? "team" : "builtin"}
                revision={revision}
                files={text.files}
              />
            </Tabs.Content>
            {sides && (
              <Tabs.Content value="changes">
                <ChangesTab namespace={namespace} name={detail.name} from={sides.from} to={sides.to} />
              </Tabs.Content>
            )}
            {reviewable && (
              <Tabs.Content value="checks">
                <ChecksTab namespace={namespace} detail={detail} />
              </Tabs.Content>
            )}
            {reviewable && (
              <Tabs.Content value="history">
                <HistoryTab
                  detail={detail}
                  compared={compared}
                  onCompare={(n) => {
                    setCompared(n);
                    selectTab("changes");
                  }}
                />
              </Tabs.Content>
            )}
            {counted && (
              <Tabs.Content value="fetches">
                <Suspense fallback={null}>
                  <FetchesTab
                    namespace={namespace}
                    name={detail.name}
                    usage={usage}
                    days={days}
                    onDays={setDays}
                    onRetry={() => setUsageReads((n) => n + 1)}
                  />
                </Suspense>
                {/* The Runs page lists the header's namespace, where the name is another skill. */}
                {namespace === identity.namespace && (
                  <div className="mt-2">
                    <PageLink
                      view="runs"
                      query={{ served_kind: "skill", served_key: detail.name }}
                      namespace={namespace}
                      mono={false}
                    >
                      {RUNS_SERVED_THIS}
                    </PageLink>
                  </div>
                )}
              </Tabs.Content>
            )}
            {served && (
              <Tabs.Content value="get">
                <GetItTab namespace={namespace} name={detail.name} />
              </Tabs.Content>
            )}
          </Tabs>
          {/* What the revision was built from: the last thing read before the decision. */}
          {team && <EvidencePanel detail={detail} />}
          {hasSection && (
            <ReviewBar
              namespace={namespace}
              detail={detail}
              reviewing={reviewing}
              refused={refused}
              evidenceGone={staleCodes.includes("draft_evidence_gone")}
              onReview={(n) => {
                setToDecision(true);
                setReviewing(true);
                openRevision(n);
              }}
              onDecided={() => {
                setToDecision(true);
                setRefused(null);
                // The sidebar's Review queue badge counts the drafts that wait: it reads
                // again now, as after a decision in the queue.
                useStore.setState((s) => ({ reviewDecisions: s.reviewDecisions + 1 }));
                readAgain();
              }}
              onRefused={(e) => {
                setToDecision(true);
                setRefused(e);
                readAgain();
              }}
              onMembersClosed={() => {
                setToDecision(true);
                readAgain();
              }}
            />
          )}
        </div>
      )}
      {editing && detail && (
        <SkillEditor
          namespace={namespace}
          name={detail.name}
          onClose={(saved) => {
            setEditing(false);
            if (saved) showLatest();
          }}
        />
      )}
      {forkingAgain && forkAgain && (
        <ForkSkillDialog
          original={forkAgain}
          // The revision named is the latest one this page shows, never one the dialog read.
          fixed={{ namespace, revision: latest }}
          onClose={(forked, movedOn) => {
            setForkingAgain(false);
            if (forked) {
              // Changes compares the new draft with the served revision.
              setCompared(0);
              selectTab("changes");
            }
            // A dialog closed after it saw a revision this page has not read: the page reads
            // again, so it and the next fork name that revision.
            if (forked || movedOn) showLatest();
          }}
        />
      )}
    </PageContainer>
  );
}

/** Where the text of the revision shown lives and how it changes: built into the server, a
 *  repository its save declared, or Loom alone. The declared repository, path and commit
 *  show as declared: Loom fetched none of them. */
function SourceRow({ detail }: { detail: SkillDetail }) {
  const declared = detail.kind === "builtin" ? "" : sourceLine(detail.origin?.source);
  return (
    <MetaRow label="Source">
      {sourceLabel(detail)}
      {declared && (
        <>
          <span className="block font-mono break-all">{declared}</span>
          <span className="block text-xs text-text-muted">declared by the author; Loom did not fetch it</span>
        </>
      )}
      <span className="block text-xs text-text-muted">{inline(sourceNote(detail))}</span>
      {/* On a line of its own: in the sentence, only its colour would tell it from the text. */}
      <span className="block">
        <ExternalLink href={docsUrl("features/skills.md", "where-a-skills-text-lives")}>
          Where a skill's text lives
        </ExternalLink>
      </span>
    </MetaRow>
  );
}

/** A namespace's skill as the caller may read it, at `revision` or, with 0, at its latest.
 *  The history is a writer's: the server answers nothing to a read that asks for it from
 *  anyone else. A writer's read answers every file's text with it: what a review checks.
 *  Where that read finds nothing, the read without it answers what a reader of the
 *  namespace is served: the published revision, or by its number one that was. Each read
 *  asks for the evidence of the revision it answers. */
async function readTeamSkill(
  id: { org: string; namespace: string },
  name: string,
  revision: number,
  signal: AbortSignal,
): Promise<SkillDetail> {
  const named = { name, kind: "team" as const };
  const full = revision
    ? await getSkill(id, named, { revision, history: true, includeFiles: true, includeEvidence: true, signal })
    : await getLatestSkill(id, name, { includeFiles: true, includeEvidence: true, signal });
  return full.found ? full : getSkill(id, named, { revision, includeEvidence: true, signal });
}

/** Why a skill read at a record time takes no edit, delete or decision. */
const PAST_READ_ONLY = "This is the skill as recorded at a past time. Choose Today to edit it.";

/** What happened since to the revision that was published at the time asked. */
const SKILL_SINCE: Record<string, { text: string; state: BadgeState }> = {
  ...SINCE,
  deleted: { text: "removed since", state: "danger" },
};

/** The revision of a namespace's skill that was published at `knownAsOf`. An answer with
 *  no coverage is today's skill from a server that did not read the time: it is an error,
 *  never shown as the skill of then. */
async function readSkillAt(
  id: { org: string; namespace: string },
  name: string,
  knownAsOf: string,
  signal: AbortSignal,
): Promise<SkillDetail> {
  const answer = await getSkill(id, { name, kind: "team" }, { knownAsOf, signal });
  if (!answer.coverage) throw new Error(NOT_ANSWERED);
  return answer;
}

/** The revision the address names (`?revision=`): a whole number from 1, else 0. */
function revisionParam(): number {
  const n = Number(urlParam("revision"));
  return Number.isInteger(n) && n > 0 ? n : 0;
}

/** One file's read: its text, or the failure. */
interface FileRead {
  path: string;
  text: string | null;
  error: unknown;
}

/** A skill's files beside `SKILL.md`: each one's path and size. Picking one reads that file
 *  alone, at the revision shown, and shows its text; one file is open at a time. */
function SkillFiles({
  namespace,
  name,
  kind,
  revision,
  files,
}: {
  namespace: string;
  name: string;
  kind: SkillKind;
  revision: number;
  files: SkillFileEntry[];
}) {
  const { org } = useIdentity();
  const [picked, setPicked] = useState<string | null>(null);
  const [retry, setRetry] = useState(0);
  const [read, setRead] = useState<FileRead | null>(null);

  useAbortableEffect(
    async (signal, live) => {
      if (picked === null) return;
      try {
        const answer = await getSkill({ org, namespace }, { name, kind }, { path: picked, revision, signal });
        if (!live()) return;
        // The read answers the one file asked for; a path the skill no longer holds has none.
        const file = answer.found ? revisionText(answer).files.find((f) => f.path === picked) : undefined;
        setRead({ path: picked, text: file ? file.text : null, error: null });
      } catch (e) {
        if (live()) setRead({ path: picked, text: null, error: e });
      }
    },
    [org, namespace, name, kind, revision, picked, retry],
  );
  const now = read?.path === picked ? read : null;

  if (files.length === 0) return <p className="m-0 text-sm text-text-muted">This skill has no other files.</p>;
  return (
    <ul aria-label="Files" className="space-y-2">
      {files.map((f, i) => {
        const open = picked === f.path;
        const panel = `skill-file-${i}`;
        return (
          <li key={f.path}>
            <div className="flex flex-wrap items-center gap-x-3">
              <button
                type="button"
                aria-expanded={open}
                aria-controls={open ? panel : undefined}
                onClick={() => setPicked(open ? null : f.path)}
                className="flex min-w-0 cursor-pointer items-center gap-1 text-left font-mono text-sm text-text underline-offset-2 hover:underline pointer-coarse:min-h-11"
              >
                <Icon
                  name={open ? "chevron-down" : "chevron-right"}
                  size="xs"
                  aria-hidden="true"
                  className="shrink-0"
                />
                <span className="min-w-0 break-all">{f.path}</span>
              </button>
              <span className="text-xs tabular-nums text-text-muted">{formatBytesShort(f.bytes)}</span>
              <DownloadFile namespace={namespace} name={name} kind={kind} revision={revision} path={f.path} />
            </div>
            {open && (
              <div id={panel} className="mt-1">
                {now === null && <Loading label="Loading file" layout="inline" />}
                {now?.error != null &&
                  (isOpAbsent(now.error) ? (
                    <NotServed />
                  ) : (
                    <ListState
                      kind="error"
                      things="this file"
                      error={now.error}
                      onRetry={() => {
                        // The failed read is dropped, so the read in flight shows in its place.
                        setRead(null);
                        setRetry((n) => n + 1);
                      }}
                    />
                  ))}
                {now && now.error === null && now.text === null && (
                  <p className="m-0 text-sm text-text-muted">The skill no longer holds this file.</p>
                )}
                {now && now.error === null && now.text !== null && <CodeBlock>{now.text}</CodeBlock>}
              </div>
            )}
          </li>
        );
      })}
    </ul>
  );
}
