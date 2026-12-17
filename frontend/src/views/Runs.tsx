import {
  lazy,
  Suspense,
  useEffect,
  useLayoutEffect,
  useMemo,
  useReducer,
  useRef,
  useState,
  type MouseEvent,
  type ReactNode,
} from "react";
import { Alert } from "../components/ui/Alert";
import { Badge, type BadgeState } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { ButtonGroup } from "@clickhouse/click-ui/ButtonGroup";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { Dropdown } from "@clickhouse/click-ui/Dropdown";
import { Link } from "@clickhouse/click-ui/Link";
import { Select } from "@clickhouse/click-ui/Select";
import { Table, type TableColumnConfigProps, type TableRowType } from "@clickhouse/click-ui/Table";
import { Tabs } from "@clickhouse/click-ui/Tabs";
import {
  ApiError,
  getRun,
  isPassRun,
  listRunsPage,
  REQUEST_ID_MAX,
  RUN_LIST_MAX_OFFSET,
  type Coverage,
  type RevisionRunsKind,
  type RunGetResponse,
  type RunGradeFilter,
  type RunOrder,
  type RunRow,
  type RunStatus,
} from "../api";
import { setViewParam, urlParam, useStore, useIdentity } from "../lib/state";
import { useUrlParam } from "../lib/useUrlParam";
import { prNumberOf } from "../lib/codeWords";
import { NOT_ANSWERED } from "../lib/pastTimeWords";
import { oneOf } from "../lib/oneOf";
import * as words from "../lib/runsWords";
import {
  Chip,
  ListRow,
  ListTime,
  Loading,
  LoadingSkeleton,
  PageHeader,
  SectionHeading,
  Tip,
  TipTarget,
  useClamped,
} from "../components/ui";
import { CopyButton } from "../components/CopyButton";
import { toastError } from "../components/Toast";
import { IconButton } from "../components/IconButton";
import { MenuChoice, MenuChoiceGroup } from "../components/MenuChoice";
import { MenuTrigger } from "../components/ui/Menu";
import { RowSkeleton, TableSkeleton } from "../components/Skeleton";
import { ScopeBadge } from "../components/ScopeBadge";
import { StoreWritesSection, WroteCell } from "../components/StoreWrites";
import { displayAgent, hoursSince, listTime, relativeTime, truncate } from "../lib/format";
import { isSessionId } from "../lib/sessionId";
import { parseChTime } from "../lib/chTime";
import { fmtDuration } from "../lib/duration";
import { usd } from "../lib/usd";
import { errorLine } from "../lib/errorWords";
import { useRowNav } from "../lib/useRowNav";
import { PageContainer } from "../layout/PageContainer";
import { Modal } from "../components/ui/Modal";
import { ListPager, usePageSize } from "../components/ui/ListPager";
import { focusInMain, ListState } from "../components/ui/ListState";
import { ListToolbar, ListToolbarSearch } from "../components/ui/ListToolbar";
import { DraftSearch } from "../components/ui/DraftSearch";
import { PHONE_QUERY, useMedia } from "../lib/useMedia";
import { RunGrade } from "../flows/RunGrade";
import { CoverageLine, REQUEST_HEADING_ID, RunReliance } from "../flows/RunReliance";
import { DETAILS_LOADING, goalText, NO_RUN_HERE } from "../lib/runWords";
import { RunDetailHead, RunDetailSections, Section } from "./runs/RunDetail";
import { ActiveBoard, BOARD_LIST_ID } from "./runs/ActiveBoard";
import { TabTrigger } from "../components/ui/TabTrigger";
import { canWrite, roleOnNamespace, useNamespaceRoleRead } from "../lib/namespaceRole";
import { callReason } from "../lib/callReason";
import { focusViewHeading } from "../lib/place";

// A PR's review brief loads on the first PR opened, so the Runs page does not carry it.
const ReviewBriefDrawer = lazy(() =>
  import("./code/ReviewBriefDrawer").then((m) => ({ default: m.ReviewBriefDrawer })),
);

// The eleven fields a run row reads of those a run carries; the replay reads the rest
// (the request, the expected outcome, the response, the confidence) from run.get.
export const RUNS_FIELDS = [
  "run_id",
  "agent",
  "session_id",
  "goal",
  "status",
  "grade",
  "started_at",
  "duration_ms",
  "memories_used",
  "memories_written",
  "metadata",
];

/**
 * Runs — the ledger of agent executions.
 *
 * The page opens on the Active tab, the board of runs in progress in every namespace the
 * viewer reads (`runs/ActiveBoard.tsx`); `?runs_tab=history` opens the History tab, the list
 * described below, as does a link to one agent's runs, to the runs that read an item or to
 * a request. The run detail dialog opens over either.
 *
 * History has one row per run: what the agent set out to do, how it ended, which
 * memories it RELIED on (its own report), what it wrote (the memories under its run_id,
 * as its close counted them), and — in the replay — what it recalled, observed and cost,
 * which run.get derives at read time with what the run wrote so far.
 *
 * run.list pages, sorts and searches on the server: the page asks for one page (offset,
 * limit, order_by, q and the filters) and shows the server's total. A server a release
 * behind ignores offset, order_by and q and sends no total: the page then reads its newest
 * 200 runs once and pages, searches and sorts those here (`local`), and when it holds more
 * it says the list is the newest 200 instead of counting 200 as every run. Only another
 * namespace reads a page at a time again.
 *
 * The run is the primary object; a SESSION is not a separate tab but a
 * grouping of the runs that shared one connection (1 session → N runs).
 * "Group by session" puts the page's runs under a heading per session. Runs loom
 * only inferred from a connection that did no memory work (implicit MCP
 * runs, idle-closed, nothing recalled or written) are "connection-only": hidden by
 * default so empty shells don't masquerade as real agent work, revealable with one
 * toggle.
 *
 * Each row's goal is a `<button>` that opens the replay — reachable by
 * Tab, activated by Enter or Space, with the focus ring. Clicking anywhere else on
 * the row still opens it, as a mouse convenience; the row itself is not a control. Under
 * 769 px the runs are list rows (one tab stop, arrow keys between them) instead of Click
 * UI's stacked table cards. On a phone the sort, the grade, the grouping and the hidden runs fold into
 * one View menu beside the filters, so the first run starts within the chrome budget.
 *
 * The open run is the page's address (`?run=<id>`, in `?run_namespace=` when a board row
 * opened a run of another namespace), so a link, a reload and Back open it. A run the
 * address names is read by its id, on the list's page or not, and nothing of the address is
 * drawn before the server answers with the run.
 */

type Filter = "" | RunStatus;

const RUN_FILTERS: readonly Filter[] = ["", "completed", "failed", "cancelled"];

// Every agent filter, every grade, and every status on a phone; "" is not a value the
// Select can hold.
const ALL_AGENTS = "*";
const ALL_STATUSES = "*";
const ALL_GRADES = "*";

const GRADE_FILTERS: readonly { value: Exclude<RunGradeFilter, "">; label: string }[] = [
  { value: "ungraded", label: "Ungraded" },
  { value: "graded", label: "Graded" },
  { value: "pass", label: "Pass" },
  { value: "fail", label: "Fail" },
];

// The search reaches the server once typing pauses this long.
const SEARCH_DEBOUNCE_MS = 250;

// A completed run is one its client closed as done, which says nothing of whether the task
// succeeded: a coding plugin closes every session's run so, with no outcome. It reads as
// a neutral "Ended"; only a pass grade draws it green.
const STATUS_META: Record<RunStatus, { label: string; state: BadgeState }> = {
  active: { label: "Active", state: "neutral" },
  completed: { label: "Ended", state: "neutral" },
  failed: { label: "Failed", state: "danger" },
  cancelled: { label: "Cancelled", state: "warning" },
};

// The closes Loom made itself (`metadata.closed_by`), which report no outcome.
const CLOSED_BY: Record<string, { text: string; tip: string }> = {
  idle: {
    text: "Idle-closed",
    tip: "No request named this run for the idle window, so Loom closed it. The agent reported no outcome.",
  },
  mcp_idle: {
    text: "Idle-closed",
    tip: "Loom inferred this run from an MCP session and closed it when the session went idle. The agent reported no outcome.",
  },
  mcp_session_end: {
    text: "Session ended",
    tip: "Loom inferred this run from an MCP session and closed it when the session ended. The agent reported no outcome.",
  },
};

function StatusBadge({ run }: { run: Pick<RunRow, "status" | "metadata" | "grade"> }) {
  const closer = run.status === "completed" ? CLOSED_BY[closedBy(run.metadata)] : undefined;
  if (closer) return <TipBadge text={closer.text} tip={closer.tip} />;
  if (run.status === "completed" && run.grade === "pass") return <Badge text="Completed" state="success" size="sm" />;
  const meta = STATUS_META[run.status] || STATUS_META.active;
  return <Badge text={meta.label} state={meta.state} size="sm" />;
}

/** Who closed the run when Loom did (`metadata.closed_by`: `idle`, `mcp_idle`,
 *  `mcp_session_end`); "" for a close its client sent, which the Python SDK's ambient run
 *  marks `sdk_close`. */
function closedBy(m: Record<string, unknown> | undefined): string {
  const by = m?.closed_by;
  return typeof by === "string" && Object.hasOwn(CLOSED_BY, by) ? by : "";
}

/** How an inferred run was closed, in the words of its replay. */
const INFERRED_CLOSE: Record<string, string> = {
  idle: "Loom closed it when the session went idle",
  mcp_idle: "Loom closed it when the session went idle",
  mcp_session_end: "Loom closed it when its session ended",
  "": "its client closed it",
};

/** A run's grade: whether its result held up, once someone said so. A curator pass takes
 *  none, so it draws nothing. */
function GradeBadge({ run }: { run: RunRow }) {
  const grade = run.grade ?? "";
  if (isPassRun(run)) return null;
  if (grade === "pass") return <Badge text="Pass" state="success" size="sm" />;
  if (grade === "fail") return <Badge text="Fail" state="danger" size="sm" />;
  return <span className="text-text-muted">Ungraded</span>;
}

/** A neutral badge whose tooltip carries the detail; the wrapper takes focus so keyboard
 *  users reach the tip. */
function TipBadge({ text, tip }: { text: string; tip: string }) {
  return (
    <TipTarget tip={tip}>
      <Badge text={text} state="neutral" size="sm" />
    </TipTarget>
  );
}

/** One replay figure: its label, an (i) with what fills it, and the value. */
function ReplayFigure({ label, help, children }: { label: string; help?: string; children: ReactNode }) {
  return (
    <div>
      <dt className="text-xs text-text-muted flex items-center gap-0.5">
        {label}
        {help && <IconButton icon="info-in-circle" size="sm" label={`About ${label}`} tooltip={help} />}
      </dt>
      <dd className="tabular-nums m-0">{children}</dd>
    </div>
  );
}

function metaBool(m: Record<string, unknown> | undefined, k: string): boolean {
  return Boolean(m && m[k] === true);
}

/** A run a coding plugin marked off the record (`metadata.off_record`): nothing from the
 *  time its session was off reached Loom, so it is never folded or drawn as hollow. */
function offRecord(r: RunRow): boolean {
  return metaBool(r.metadata, "off_record");
}

function OffRecordBadge() {
  return (
    <TipBadge text="Off the record" tip="Nothing from the time this session was off the record was sent to Loom." />
  );
}

/** A run with no memory activity: nothing relied on, nothing written under
 * its run_id. This holds for an implicit MCP run AND for a run a program opened and
 * closed with nothing threaded in between — thousands of such rows a week can read as
 * green "completed" work. Both are folded by default and revealed with one toggle; the
 * implicit ones keep their own "auto" / "idle-closed" wording. */
export function hasNoMemoryActivity(r: RunRow): boolean {
  // A projected row carries only the fields the page asked for; a list field the request
  // forgot reads as [] here, never as a crash.
  return (r.memories_used ?? []).length === 0 && (r.memories_written ?? []).length === 0;
}

/** A run an agent could have threaded memory through and did not. A curator pass is the
 *  server's record that a scheduled pass ran: it uses and writes no memory by design, so it
 *  is drawn as a run with its id, and its replay says nothing of memory it did not report. */
function reportedNoMemory(r: RunRow): boolean {
  return hasNoMemoryActivity(r) && !isPassRun(r) && !offRecord(r);
}

/** What each empty field on the replay would have needed. The reader is usually the
 * person who can fix the caller, so every empty says who fills it and how, instead of a
 * dash. */
export const EMPTY_WHY = {
  used: "none reported — only the agent can say which memories it relied on; it lists them when it completes the run",
  written: "none — a memory write counts here when the agent tags it with the run",
  observations: "observations tagged with this run (the coding-agent plugins tag what they capture)",
  noSession:
    "the run was started without a session (a session given only in the run's metadata is not read), so model turns and cost cannot be matched to it",
  sessionCost:
    "the model turns the run's session made while the run was open, from the usage reported after each prompt (the Claude Code plugin reports it; an agent can post its own)",
  budget: "the budget the agent set when it started the run; a signal for the agent, never a stop",
  unpriced: "turns from a model the price table does not know: they cost 0, so they never count toward the budget",
} as const;

/** Where a run's recalled keys come from: a record apart from the reads What this run read
 *  lists, so the two can differ. */
const RECALLED_KEYS =
  "The keys the searches in the recall history returned under this run, and those the agent listed as recalled when it completed it.";

/** The budget run.begin set and the time used against it, e.g. "$1.00 · 30m 0s · 42s
 * elapsed"; "—" when it set none. Read off run.get: run.list rows are projected and do
 * not carry it. */
function budgetText(detail: RunGetResponse): string {
  const run = detail.run;
  const parts: string[] = [];
  if (run?.budget_usd) parts.push(usd(run.budget_usd));
  if (run?.budget_seconds) {
    parts.push(fmtDuration(run.budget_seconds * 1000));
    const elapsed = detail.elapsed_seconds;
    parts.push(`${elapsed > 0 ? fmtDuration(elapsed * 1000) : "0s"} elapsed`);
  }
  return parts.length > 0 ? parts.join(" · ") : "—";
}

/** The memories of a run, each opening in the run's namespace. */
function KeyChipButtons({ keys, empty, namespace }: { keys: string[]; empty: string; namespace: string }) {
  const inspect = useStore((s) => s.inspect);
  if (!keys.length) return <span className="text-xs text-text-muted">{empty}</span>;
  return (
    <div className="flex flex-wrap gap-1.5">
      {keys.map((k) => (
        <Chip key={k} label={k} mono tip="Open this memory" onClick={() => inspect(k, { agent: "*", namespace })} />
      ))}
    </div>
  );
}

interface SessionGroup {
  session_id: string;
  label: string;
  runs: RunRow[];
  used: number;
  written: number;
  latest: string;
}

function bySession(rows: RunRow[]): SessionGroup[] {
  const map = new Map<string, SessionGroup>();
  for (const r of rows) {
    const sid = r.session_id && r.session_id !== "-" ? r.session_id : "";
    const key = sid || "(no session)";
    let g = map.get(key);
    if (!g) {
      g = { session_id: sid, label: key, runs: [], used: 0, written: 0, latest: r.started_at };
      map.set(key, g);
    }
    g.runs.push(r);
    g.used += (r.memories_used ?? []).length;
    g.written += (r.memories_written ?? []).length;
    if (r.started_at > g.latest) g.latest = r.started_at;
  }
  // In the page's own order (the server's sort): the session of its first run leads.
  return [...map.values()];
}

/** The heading of the replay's figures: Retry, which leaves with the error, hands it the focus. */
const FIGURES_HEADING_ID = "run-figures-heading";

const ABOUT = "One row per agent execution: the goal, how it ended, the memories it relied on and what it wrote.";
const ABOUT_MORE =
  "Open a run to replay what it recalled, observed and cost. A session is one connection's worth of runs: group by it to see a whole working sitting.";

// The most runs a server that does not page answers (its run.list cap).
const LOCAL_LIMIT = 200;

/** A server that does not page: runs whose goal, id or agent holds `q`, any case. */
function searchRuns(runs: RunRow[], q: string): RunRow[] {
  const needle = q.trim().toLowerCase();
  if (!needle) return runs;
  return runs.filter((r) => [r.goal, r.run_id, r.agent].some((v) => (v || "").toLowerCase().includes(needle)));
}

/** A server that does not page: the runs in `order`, ties by start then id, as run.list does. */
function sortRuns(runs: RunRow[], order: RunOrder): RunRow[] {
  const [key, dir] = splitOrder(order);
  const started = (r: RunRow) => parseChTime(r.started_at)?.getTime() ?? 0;
  const value = (r: RunRow) =>
    key === "duration" ? (r.duration_ms ?? 0) : key === "relied_on" ? (r.memories_used ?? []).length : started(r);
  const sign = dir === "asc" ? 1 : -1;
  // run_id compares by code unit, as ClickHouse compares the bytes of an ASCII id.
  const byId = (a: RunRow, b: RunRow) => (a.run_id < b.run_id ? -1 : a.run_id > b.run_id ? 1 : 0);
  return [...runs].sort(
    (a, b) => sign * (value(a) - value(b)) || sign * (started(a) - started(b)) || sign * byId(a, b),
  );
}

// The columns run.list sorts by, and each one's order in each direction.
type SortKey = "started" | "duration" | "relied_on";
type SortDir = "asc" | "desc";

function splitOrder(order: RunOrder): [SortKey, SortDir] {
  const dir: SortDir = order.endsWith("_asc") ? "asc" : "desc";
  return [order.slice(0, order.lastIndexOf("_")) as SortKey, dir];
}

// A phone has no column headers to sort by: there the order is a select.
const ORDER_LABELS: Record<RunOrder, string> = {
  started_desc: "Newest first",
  started_asc: "Oldest first",
  duration_desc: "Longest first",
  duration_asc: "Shortest first",
  relied_on_desc: "Most relied on",
  relied_on_asc: "Least relied on",
};

const NUMERIC = "block w-full text-right tabular-nums";

/**
 * The columns. Relied on, Took and Started sort on the server, one at a time: Click UI
 * draws the arrow, renders a sortable header's label as a button and calls `onSort` from
 * it, and `aria-sort` on the header says which column orders the rows. A header kept only
 * for a screen reader (grouped tables after the first) keeps `aria-sort` but is not
 * sortable, so no button hides in it.
 */
function runHeaders(order: RunOrder, sortable: boolean): TableColumnConfigProps[] {
  const [key, dir] = splitOrder(order);
  const column = (label: string, k: SortKey, width: string, numeric: boolean): TableColumnConfigProps => ({
    label,
    width,
    isSortable: sortable,
    sortDir: key === k ? dir : undefined,
    // The arrow leads a right-aligned header, so the labels line up over their numbers.
    sortPosition: numeric ? "start" : "end",
    className: numeric ? "runs-numeric-header" : undefined,
    "aria-sort": key === k ? (dir === "asc" ? "ascending" : "descending") : "none",
  });
  return [
    { label: "Goal" },
    { label: "Status", width: "140px" },
    { label: "Grade", width: "100px" },
    { label: "Agent", width: "160px" },
    column("Relied on", "relied_on", "104px", true),
    { label: <span className={NUMERIC}>Wrote</span>, width: "140px" },
    column("Took", "duration", "96px", true),
    column("Started", "started", "120px", false),
  ];
}

// Header index → the sort it carries (runHeaders' order).
const SORT_AT: Record<number, SortKey> = { 4: "relied_on", 6: "duration", 7: "started" };

/** The goal, as the button that opens the replay. A goal the row cuts short shows in
 *  full in a tooltip; the button's name already reads all of it, so the tip is no
 *  description. */
function GoalButton({ goal, dim, onClick }: { goal: string; dim: boolean; onClick: (e: MouseEvent) => void }) {
  const [el, setEl] = useState<HTMLButtonElement | null>(null);
  const clamped = useClamped(el, goal);
  return (
    <Tip content={goal} disabled={!clamped} describes={false}>
      <button
        ref={setEl}
        type="button"
        data-row-open=""
        onClick={onClick}
        className={`min-w-0 max-w-full truncate text-left rounded ${dim ? "text-text-muted" : ""}`}
      >
        {goal || <span className="text-text-muted">(no goal)</span>}
      </button>
    </Tip>
  );
}

function runRow(r: RunRow, onOpen: (r: RunRow) => void): TableRowType {
  const inferred = metaBool(r.metadata, "implicit");
  const dim = reportedNoMemory(r);
  return {
    id: r.run_id,
    onClick: () => onOpen(r),
    className: "cursor-pointer",
    items: [
      {
        label: (
          <div className="min-w-0">
            <div className="flex items-center gap-2 min-w-0">
              <GoalButton
                goal={goalText(r.goal)}
                dim={dim}
                onClick={(e) => {
                  e.stopPropagation();
                  onOpen(r);
                }}
              />
              {inferred && (
                <TipBadge
                  text="Auto"
                  tip="Loom inferred this run from a connection; the agent did not start it itself"
                />
              )}
              {offRecord(r) && <OffRecordBadge />}
            </div>
            <div className="text-xs font-mono text-text-muted truncate">
              {dim ? (inferred ? "connection only — no memory activity" : "no memory activity") : r.run_id}
            </div>
          </div>
        ),
      },
      { label: <StatusBadge run={r} /> },
      { label: <GradeBadge run={r} /> },
      { label: displayAgent(r.agent) },
      { label: <span className={NUMERIC}>{(r.memories_used ?? []).length}</span> },
      { label: <WroteCell run={r} className={NUMERIC} /> },
      { label: <span className={NUMERIC}>{fmtDuration(r.duration_ms)}</span> },
      { label: <ListTime time={r.started_at} quiet className="text-text-muted" /> },
    ],
  };
}

interface RunListProps {
  label: string;
  rows: RunRow[];
  onOpen: (r: RunRow) => void;
  order: RunOrder;
  onOrder: (order: RunOrder) => void;
  /** A refresh: the rows stay, marked busy. */
  busy?: boolean;
  /** Grouped by session, only the first table draws its header; the rest keep theirs
   *  out of sight, since a table without one leaves its cells unlabelled for a screen
   *  reader. */
  hideHeader?: boolean;
  /** The first read: the header over a skeleton. */
  loading?: boolean;
}

function RunTable({ label, rows, onOpen, order, onOrder, busy, hideHeader = false, loading = false }: RunListProps) {
  // Click UI's sort arrow is named after its icon, so the header would read "Started
  // arrow-down"; `aria-sort` already says it. Click UI draws a new arrow on every sort.
  const table = useRef<HTMLTableElement>(null);
  useLayoutEffect(() => {
    for (const svg of table.current?.querySelectorAll("thead svg") ?? []) svg.setAttribute("aria-hidden", "true");
  });
  return (
    <Table
      ref={table}
      aria-label={label}
      aria-busy={loading || busy || undefined}
      noDataMessage={loading ? <TableSkeleton label="Loading runs" /> : undefined}
      headers={runHeaders(order, !hideHeader)}
      onSort={(dir, _header, index) => {
        const key = SORT_AT[index];
        if (!key) return;
        // A column not sorted yet starts at its largest (newest, longest, most relied on).
        onOrder(`${key}_${splitOrder(order)[0] === key ? dir : "desc"}` as RunOrder);
      }}
      rows={rows.map((r) => runRow(r, onOpen))}
      size="sm"
      className={hideHeader ? "table-header-sr-only" : undefined}
    />
  );
}

/** Under 769 px: a list row per run. Line 1 the goal and its status; line 2 agent ·
 *  started · took. */
function RunRows({ label, rows, onOpen, busy }: RunListProps) {
  return (
    <ul aria-label={label} aria-busy={busy || undefined} className="space-y-2">
      {rows.map((r) => (
        <li key={r.run_id}>
          <ListRow>
            <div className="flex min-w-0 items-center gap-2">
              <button
                type="button"
                data-row-open=""
                onClick={() => onOpen(r)}
                className={`list-row-open min-w-0 flex-1 truncate text-sm font-medium ${
                  reportedNoMemory(r) ? "text-text-muted" : "text-text"
                }`}
              >
                {goalText(r.goal) || "(no goal)"}
              </button>
              {offRecord(r) && (
                <span className="list-row-control shrink-0">
                  <OffRecordBadge />
                </span>
              )}
              <span className="list-row-control shrink-0">
                <StatusBadge run={r} />
              </span>
              {r.grade && (
                <span className="list-row-control shrink-0">
                  <GradeBadge run={r} />
                </span>
              )}
            </div>
            <div className="mt-0.5 flex min-w-0 items-center gap-1.5 text-xs text-text-muted">
              <span className="min-w-0 truncate">{displayAgent(r.agent)}</span>
              <span aria-hidden="true">·</span>
              <ListTime time={r.started_at} quiet />
              <span aria-hidden="true">·</span>
              <span className="tabular-nums whitespace-nowrap">
                <span className="sr-only">took </span>
                {fmtDuration(r.duration_ms)}
              </span>
            </div>
          </ListRow>
        </li>
      ))}
    </ul>
  );
}

/** The toolbar's count: "1–50 of 1,234", "1–50" without a total, "12
 *  matches" for a search the first page holds whole; nothing for an empty page. */
function countText(page: number, pageSize: number, shown: number, total: number | null, searching: boolean): string {
  if (shown === 0) return "";
  if (searching && total !== null && page === 0 && shown === total) {
    return `${total.toLocaleString()} ${total === 1 ? "match" : "matches"}`;
  }
  const range = `${(page * pageSize + 1).toLocaleString()}–${(page * pageSize + shown).toLocaleString()}`;
  return total !== null ? `${range} of ${total.toLocaleString()}` : range;
}

/** One page of runs, as the server answered it: `page` is the page it is, so the count
 *  keeps saying what is on screen while the next one loads. */
interface Shown {
  runs: RunRow[];
  total: number | null;
  page: number;
  pageSize: number;
  /** What the rows were read for (filters, search, order, page size): the page above means
   *  something only while it is still what the list shows. */
  key: string;
  /** The filters alone: the total holds across a page-size change. */
  filterKey: string;
  /** The key the rows were asked for, and what it names; empty for every run. */
  servedKey: string;
  servedKind: RevisionRunsKind;
  /** What the answer says it covers; null when it says nothing. */
  coverage: Coverage | null;
}

/** The run the replay is asked for, in its namespace: the list's row when a row opened it,
 *  the id alone when the address named it. */
interface Opened {
  id: string;
  namespace: string;
  row: RunRow | null;
}

/** The run the address names (`?run=`, in `?run_namespace=` when that is not the page's
 *  `pageNamespace`), or `current` when it is that run already. */
function linkedRun(pageNamespace: string, current: Opened | null = null): Opened | null {
  const id = urlParam("run");
  if (!id) return null;
  const namespace = urlParam("run_namespace") || pageNamespace;
  return current?.id === id && current.namespace === namespace ? current : { id, namespace, row: null };
}

const SERVED_KINDS = ["memory", "document", "skill"] as const;

/** What the address's key names (`?served_kind=`): a memory when it names no key, no kind
 *  or a kind this build does not know, which is never sent. */
function linkedKind(): RevisionRunsKind {
  return (urlParam("served_key") && oneOf(SERVED_KINDS, urlParam("served_kind"))) || "memory";
}

/** Whether a search that found no run can be a request id: one word within the op's bound. */
function requestLike(q: string): boolean {
  return q !== "" && !/\s/.test(q) && Array.from(q).length <= REQUEST_ID_MAX;
}

/** run.get refused the read: the page says of a run the caller may not read only what it
 *  says of one that is not there. */
function refused(e: unknown): boolean {
  return e instanceof ApiError && e.status === 403;
}

/** The time a run completed, or started while it is open: the instant a search as of the
 *  run reads. It is read from run.get's row: a list row carries no completion time, and
 *  would send a finished run's search to the instant the run started. */
function ranAt(run: RunRow): string {
  const done = parseChTime(run.completed_at);
  return done && done.getTime() > 0 ? run.completed_at : run.started_at;
}

interface RunHistoryProps {
  /** Opens a row's run over the page. */
  onOpen: (r: RunRow) => void;
  /** A run is open over the list: the keys are the dialog's. */
  dialogOpen: boolean;
}

/** The History tab: the runs of the namespace picked, paged, searched and filtered. */
function RunHistory({ onOpen: openRun, dialogOpen }: RunHistoryProps) {
  const identity = useIdentity();
  const roleHere = useNamespaceRoleRead(identity.namespace).role;
  // Below Tailwind's sm breakpoint the toolbar holds the search alone; below Click UI's
  // table breakpoint the runs are list rows.
  const phone = useMedia(PHONE_QUERY);
  const narrow = useMedia("(max-width: 768px)");
  const [shown, setShown] = useState<Shown | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<unknown>(null);
  const [retry, setRetry] = useState(0);
  const [filter, setFilter] = useState<Filter>("");
  const [grade, setGrade] = useState<RunGradeFilter>("");
  // Filter by agent; the options are every agent the pages read so far showed, so the
  // select does not collapse to its own choice. The filter starts from the address
  // (`?agent=`), so a link opens the page on one agent's runs.
  const [agent, setAgent] = useState(() => urlParam("agent") ?? "");
  const [agents, setAgents] = useState<string[]>([]);
  // A key the address names (`?served_key=`, a memory's unless `?served_kind=` says a
  // document's or a skill's): the list keeps the runs that were served it, as a memory's
  // "Runs that read this" opens the page.
  const [servedKey, setServedKey] = useState(() => urlParam("served_key") ?? "");
  const [servedKind, setServedKind] = useState(linkedKind);
  const [groupBy, setGroupBy] = useState(false);
  // A link to one agent's runs asks for all of them: the fold would hide the runs of an
  // agent that reports no memory, as a curator pass never does. So does a link to the runs
  // that read a memory: a run can be served one and report none.
  const [hideConn, setHideConn] = useState(() => !urlParam("agent") && !urlParam("served_key"));
  // The search sent (trimmed, once typing pauses); the box keeps what is typed, so a
  // keystroke does not render the table. A Clear filters bumps `searchBox` to empty it.
  const [q, setQ] = useState("");
  const [searchBox, setSearchBox] = useState(0);
  const [order, setOrder] = useState<RunOrder>("started_desc");
  // The server answered without a total: it does not page, search or sort (a release behind).
  const [local, setLocal] = useState(false);
  const [page, setPage] = useState(0);
  const [pageSize, setPageSize] = usePageSize("runs");
  // Every change of what the list holds starts again from its first page.
  const refilter =
    <T,>(set: (v: T) => void) =>
    (v: T) => {
      set(v);
      setPage(0);
    };

  const search = (text: string) => {
    const next = text.trim();
    if (next === q) return;
    setQ(next);
    setPage(0);
  };

  // A pick takes the agent out of the address: the address opens an agent's runs with the
  // fold off, which is not the list a pick shows while the fold is on.
  const pickAgent = (next: string) => {
    setAgent(next);
    setPage(0);
    setViewParam("agent", null);
  };

  const dropServedKey = () => {
    setServedKey("");
    setServedKind("memory");
    setPage(0);
    setViewParam("served_key", null);
    setViewParam("served_kind", null);
  };
  // The address moved to another key while the page is open: a memory's "Runs that read
  // this" chosen on this page, or Back or Forward between two of its entries. The list is
  // the one a link to the address opens: its key and its agent, from the first page, folded
  // only when the address names neither, and the open run is the one the address names, or
  // none. A move that changes the agent alone keeps the list; a move of the kind is a move.
  const linkedKey = useUrlParam("served_key") ?? "";
  const linkedAs = linkedKind();
  if (linkedKey !== servedKey || linkedAs !== servedKind) {
    const linkedAgent = urlParam("agent") ?? "";
    setServedKey(linkedKey);
    setServedKind(linkedAs);
    setAgent(linkedAgent);
    setPage(0);
    setHideConn(!linkedAgent && !linkedKey);
  }

  // The request the address names (`?request=`): what it served is drawn over the list, which
  // it does not filter. Writing the key moves the address without a navigation, so the page
  // is drawn again from it. A value of spaces alone is no request: the op refuses an empty id.
  const [, setRequestMoves] = useState(0);
  const requestId = (useUrlParam("request") ?? "").trim();
  // Set by "Look for a request with this id": the button leaves with the state it stood
  // in, and the focus goes to the panel's heading once it is drawn.
  const [toRequest, setToRequest] = useState(false);
  useEffect(() => {
    if (!toRequest || !requestId) return;
    setToRequest(false);
    document.getElementById(REQUEST_HEADING_ID)?.focus();
  }, [toRequest, requestId]);
  const dropRequest = () => {
    setViewParam("request", null);
    setRequestMoves((n) => n + 1);
    // The chip leaves with the panel: focus goes to the list's search field.
    focusInMain(document.querySelector<HTMLElement>("main search input"));
  };
  const lookForRequest = () => {
    setViewParam("request", q);
    setRequestMoves((n) => n + 1);
    setSearchBox((n) => n + 1);
    setQ("");
    setPage(0);
    setToRequest(true);
  };

  const scope = `${identity.org}\n${identity.namespace}`;
  // Another namespace is another list: its first page, nothing on screen, before its first
  // read or paint. The open run and the agent are the address's. A switch dropped both
  // there, so the run of the namespace left is never asked of this one and its list starts
  // on every agent; the namespace boot settles on keeps what a link named.
  const [shownFor, setShownFor] = useState(scope);
  if (shownFor !== scope) {
    setShownFor(scope);
    setShown(null);
    setAgents([]);
    setPage(0);
    setLocal(false); // the next read may reach a build that pages
    setAgent(urlParam("agent") ?? "");
    setServedKey(urlParam("served_key") ?? "");
    setServedKind(linkedKind());
  }
  // What the list holds (a change starts it again from page 1), and what one read asked for.
  const filterKey = [scope, filter, grade, agent, servedKey, servedKind, hideConn, q, order].join("\n");
  const readKey = `${filterKey}\n${pageSize}\n${local}`;
  // With `local`, the page, the search and the order are applied here: they read nothing.
  const readQ = local ? "" : q;
  const readOrder = local ? "" : order;
  const readPage = local ? 0 : page;
  const readSize = local ? 0 : pageSize;

  // A response that lands after the page, a filter or the namespace moved on is dropped,
  // so A's rows never render under B's filter. Within a namespace the rows on screen stay,
  // marked busy, until the next page answers.
  useEffect(() => {
    let live = true;
    setLoading(true);
    setError(null);
    // The no-memory-activity fold is a run.list filter, not a slice of the fetched page.
    // Folding after the server's LIMIT can leave a chatty consumer's page empty — its
    // newest runs all hollow while hundreds of filled runs sit further back.
    listRunsPage(
      { org: identity.org, namespace: identity.namespace },
      local
        ? {
            status: filter,
            grade,
            agent,
            servedKey,
            servedKind,
            limit: LOCAL_LIMIT,
            fields: RUNS_FIELDS,
            memoryActivity: hideConn ? "with" : "",
          }
        : {
            status: filter,
            grade,
            agent,
            servedKey,
            servedKind,
            q,
            orderBy: order,
            limit: pageSize,
            offset: page * pageSize,
            fields: RUNS_FIELDS,
            memoryActivity: hideConn ? "with" : "",
          },
    )
      .then((p) => {
        if (!live) return;
        // A server that does not page: read its newest runs once and page here, still
        // loading, with nothing from the page that answered on screen. Only another namespace
        // leaves `local`: behind one URL a release and the one before it answer in turn, and
        // flipping back on each answer never settles.
        if (!p.paged && !local) {
          setShown(null);
          setLocal(true);
          return;
        }
        // A full page after the first carries no total: it keeps the one its filters counted.
        setShown((prev) => ({
          runs: p.runs,
          total: p.total ?? (prev?.filterKey === filterKey ? prev.total : null),
          page,
          pageSize,
          key: readKey,
          filterKey,
          servedKey,
          servedKind,
          coverage: p.coverage ?? null,
        }));
        setLoading(false);
        const seen = p.runs.map((r) => r.agent).filter(Boolean);
        setAgents((prev) => (seen.every((a) => prev.includes(a)) ? prev : [...new Set([...prev, ...seen])].sort()));
      })
      .catch((e: unknown) => {
        if (!live) return;
        setError(e);
        setLoading(false);
      });
    return () => {
      live = false;
    };
  }, [
    identity.org,
    identity.namespace,
    filter,
    grade,
    agent,
    servedKey,
    servedKind,
    hideConn,
    readQ,
    readOrder,
    readPage,
    readSize,
    local,
    retry,
  ]);

  // Against a server that does not page: its newest runs, searched, sorted and paged here.
  const localRows = useMemo(
    () => (local && shown ? sortRuns(searchRuns(shown.runs, q), order) : null),
    [local, shown, q, order],
  );
  // It answered as many as it sends: the server holds more than these.
  // The runs that were served a key, asked of a server that did not read the field: a replica
  // a release behind ignores the key and its kind together and answers every run with no
  // coverage, which is not drawn as that list. It stays undrawn whatever search, order or
  // agent is chosen next, until an answer for the key carries a coverage: those rows are
  // every run under each of them.
  const answered = shown !== null && shown.filterKey === filterKey;
  const unanswered =
    servedKey !== "" &&
    error === null &&
    shown !== null &&
    shown.servedKey === servedKey &&
    shown.servedKind === servedKind &&
    !shown.coverage;
  // The item's receipts name more runs than the list keeps: the server's sentence says so.
  const partial = servedKey !== "" && error === null && answered && shown?.coverage?.complete === false;
  const capped = local && shown !== null && !unanswered && shown.runs.length >= LOCAL_LIMIT;
  const rows = unanswered
    ? []
    : localRows
      ? localRows.slice(page * pageSize, (page + 1) * pageSize)
      : (shown?.runs ?? []);
  const busy = loading && shown !== null;
  // The page the rows on screen are: the pager pages from it while they are what the list
  // shows, so a second Next during a read asks for the same page; for another filter or
  // page size it pages from the page asked for.
  const current = localRows !== null || shown?.key === readKey;
  const pagerPage = !localRows && shown?.key === readKey ? shown.page : page;
  const searching = q !== "" || filter !== "" || grade !== "" || agent !== "" || servedKey !== "";
  // The read of what is asked now answered with no rows, on the first page shown.
  const nothingShown =
    error === null &&
    shown !== null &&
    !loading &&
    !unanswered &&
    rows.length === 0 &&
    (localRows ? page : shown.page) === 0;
  // The fold hides runs with no memory activity on the server, so an empty folded first
  // page cannot tell an empty namespace from one whose runs are all hidden: one read of a
  // single run, unfolded, says which. Until it answers the page says nothing more; a failed
  // read leaves the folded state, which claims no runs either way.
  const probeKey = nothingShown && hideConn && !searching ? (shown?.key ?? "") : "";
  const [anyRun, setAnyRun] = useState<{ key: string; exists: boolean } | null>(null);
  useEffect(() => {
    if (!probeKey) return;
    const ctl = new AbortController();
    listRunsPage(
      { org: identity.org, namespace: identity.namespace },
      { limit: 1, fields: ["run_id"], memoryActivity: "", signal: ctl.signal },
    )
      .then((p) => setAnyRun({ key: probeKey, exists: p.runs.length > 0 }))
      .catch(() => {
        if (!ctl.signal.aborted) setAnyRun({ key: probeKey, exists: true });
      });
    return () => ctl.abort();
  }, [probeKey, identity.org, identity.namespace]);
  const runsExist = !probeKey ? null : anyRun?.key === probeKey ? anyRun.exists : undefined;
  // A viewer's agent writes nothing here: no connect, and the words say who can.
  const writes = canWrite(roleHere);
  // Rows read for another search or filter are not counted as this one's matches.
  const count =
    shown && !error && (localRows !== null || shown.filterKey === filterKey)
      ? countText(
          localRows ? page : shown.page,
          localRows ? pageSize : shown.pageSize,
          rows.length,
          localRows ? (capped && q === "" ? null : localRows.length) : shown.total,
          q !== "",
        ) || undefined
      : undefined;
  const groups = groupBy ? bySession(rows) : [];
  // One tab stop for every run on the page, grouped by session or not (lib/useRowNav).
  const nav = useRowNav({ enabled: !dialogOpen && rows.length > 0 });
  const clearFilters = () => {
    setSearchBox((n) => n + 1);
    setQ("");
    setFilter("");
    setGrade("");
    pickAgent("");
    dropServedKey();
  };

  const list = (props: Omit<RunListProps, "order" | "onOrder" | "onOpen">) =>
    narrow ? (
      <RunRows {...props} order={order} onOrder={refilter(setOrder)} onOpen={openRun} />
    ) : (
      <RunTable {...props} order={order} onOrder={refilter(setOrder)} onOpen={openRun} />
    );

  // The statuses are wider than a phone: there the status is a select beside the agent's.
  const filters = (
    <>
      {phone ? (
        <Select
          value={filter || ALL_STATUSES}
          onSelect={(v) => refilter(setFilter)(v === ALL_STATUSES ? "" : (v as Filter))}
          triggerProps={{ "aria-label": "Filter runs by status" }}
          className="min-w-0 flex-1"
        >
          {RUN_FILTERS.map((f) => (
            <Select.Item key={f || ALL_STATUSES} value={f || ALL_STATUSES}>
              {f ? STATUS_META[f].label : "Status"}
            </Select.Item>
          ))}
        </Select>
      ) : (
        <ButtonGroup
          aria-label="Filter runs by status"
          selected={filter}
          onClick={(value) => refilter(setFilter)(value as Filter)}
          options={RUN_FILTERS.map((f) => ({ value: f, label: f ? STATUS_META[f].label : "All" }))}
        />
      )}
      {/* A phone's grade is in the View menu. */}
      {!phone && (
        <Select
          value={grade || ALL_GRADES}
          onSelect={(v) => refilter(setGrade)(v === ALL_GRADES ? "" : (v as RunGradeFilter))}
          triggerProps={{ "aria-label": "Grade" }}
          className="w-36 shrink-0"
        >
          <Select.Item value={ALL_GRADES}>Every grade</Select.Item>
          {GRADE_FILTERS.map((g) => (
            <Select.Item key={g.value} value={g.value}>
              {g.label}
            </Select.Item>
          ))}
        </Select>
      )}
      {(agents.length > 1 || agent) && (
        <Select
          value={agent || ALL_AGENTS}
          onSelect={(v) => pickAgent(v === ALL_AGENTS ? "" : v)}
          triggerProps={{ "aria-label": "Agent" }}
          className={phone ? "min-w-0 flex-1" : "w-44 shrink-0"}
        >
          <Select.Item value={ALL_AGENTS}>{phone ? "Agent" : "Every agent"}</Select.Item>
          {/* The agent the address named is an option before a page shows a run of its. */}
          {(agent && !agents.includes(agent) ? [...agents, agent].sort() : agents).map((a) => (
            <Select.Item key={a} value={a}>
              {displayAgent(a)}
            </Select.Item>
          ))}
        </Select>
      )}
    </>
  );

  // A phone's chrome budget has no room for a row of toggles under the filters (44 px each
  // under a touch pointer): the sort, the grouping and the hidden runs are one View menu.
  const viewMenu = (
    <Dropdown modal={false}>
      <MenuTrigger>
        {/* The compact menu leaves space for the status and agent filters. */}
        <IconButton
          icon="eye"
          label="View"
          tooltip="Sort, grade, group by session, show runs with no memory activity"
          className="shrink-0"
        />
      </MenuTrigger>
      <Dropdown.Content align="end" aria-label="View" aria-labelledby={undefined}>
        <MenuChoiceGroup label="Sort">
          {(Object.keys(ORDER_LABELS) as RunOrder[]).map((o) => (
            <MenuChoice key={o} radio checked={order === o} onSelect={() => refilter(setOrder)(o)}>
              {ORDER_LABELS[o]}
            </MenuChoice>
          ))}
        </MenuChoiceGroup>
        <MenuChoiceGroup label="Grade">
          {[{ value: "" as const, label: "Every grade" }, ...GRADE_FILTERS].map((g) => (
            <MenuChoice key={g.value} radio checked={grade === g.value} onSelect={() => refilter(setGrade)(g.value)}>
              {g.label}
            </MenuChoice>
          ))}
        </MenuChoiceGroup>
        <MenuChoiceGroup label="Show">
          <MenuChoice checked={groupBy} onSelect={() => setGroupBy((v) => !v)}>
            Group by session
          </MenuChoice>
          <MenuChoice checked={!hideConn} onSelect={() => refilter(setHideConn)(!hideConn)}>
            Show runs with no memory activity
          </MenuChoice>
        </MenuChoiceGroup>
      </Dropdown.Content>
    </Dropdown>
  );

  return (
    <>
      <ListToolbar label="Search and filters" count={count}>
        <ListToolbarSearch>
          <DraftSearch
            key={searchBox}
            onSearch={search}
            settle={{ debounceMs: SEARCH_DEBOUNCE_MS }}
            placeholder="Search runs by goal, id or agent"
            aria-label="Search runs"
          />
        </ListToolbarSearch>
        {/* The filters scroll sideways in their own box; its 4 px padding (outside the bar's
            layout, by the negative margin) is the focus ring's room. */}
        {!phone && <div className="-m-1 flex min-w-0 items-center gap-2 overflow-x-auto p-1">{filters}</div>}
      </ListToolbar>
      {/* A phone's toolbar has room for the search only; the filters and the View menu sit
          under it. */}
      {phone && (
        <div className="mb-3 flex items-center gap-2">
          {filters}
          {viewMenu}
        </div>
      )}

      {!phone && (
        <div className="flex items-center gap-2 mb-3 flex-wrap">
          <Checkbox label="Group by session" checked={groupBy} onCheckedChange={(c) => setGroupBy(c === true)} />
          {/* No column headers to sort by: the order is a select. */}
          {narrow && (
            <Select
              value={order}
              onSelect={(v) => refilter(setOrder)(v as RunOrder)}
              triggerProps={{ "aria-label": "Sort runs" }}
              className="ml-auto w-40 shrink-0"
            >
              {(Object.keys(ORDER_LABELS) as RunOrder[]).map((o) => (
                <Select.Item key={o} value={o}>
                  {ORDER_LABELS[o]}
                </Select.Item>
              ))}
            </Select>
          )}
          <Checkbox
            id={UNFOLD_ID}
            label="Show runs with no memory activity"
            checked={!hideConn}
            onCheckedChange={(c) => refilter(setHideConn)(c !== true)}
          />
        </div>
      )}

      {servedKey && (
        <div className="mb-3 flex flex-wrap items-center gap-2 text-sm">
          <Chip
            label={words.servedChip(servedKey)}
            mono
            onRemove={dropServedKey}
            removeLabel={words.stopFiltering(servedKey)}
          />
        </div>
      )}
      {unanswered && <Alert role="alert" state="danger" size="small" text={NOT_ANSWERED} className="mb-3" />}
      {partial && (
        <div className="mb-3">
          <CoverageLine coverage={shown?.coverage} />
        </div>
      )}
      {/* What one request served, over the list: the request filters no run. */}
      {requestId && (
        <div className="mb-3 space-y-2">
          <div className="flex flex-wrap items-center gap-2 text-sm">
            <Chip label={words.requestChip(requestId)} mono onRemove={dropRequest} />
          </div>
          {/* Keyed by the request: a late answer for another lands on an unmounted panel. */}
          <RunReliance
            key={`request:${requestId}`}
            identity={{ org: identity.org, namespace: identity.namespace }}
            requestId={requestId}
          />
        </div>
      )}

      {error !== null && <ListState kind="error" things="runs" error={error} onRetry={() => setRetry((n) => n + 1)} />}
      {error === null &&
        shown === null &&
        (narrow ? (
          <LoadingSkeleton label="Loading runs">
            <div className="space-y-2">
              <RowSkeleton />
              <RowSkeleton />
              <RowSkeleton />
            </div>
          </LoadingSkeleton>
        ) : (
          <RunTable label="Runs" rows={[]} onOpen={openRun} order={order} onOrder={() => {}} loading />
        ))}
      {/* Said only of a read of what is asked now: a new filter's read in flight is not it. */}
      {nothingShown && searching && (
        <ListState
          kind="filtered"
          things={hideConn ? "runs with memory activity" : "runs"}
          // The typed words alone; with a status, grade or agent picked too, "the filters in force".
          filter={(!filter && !grade && !agent && !servedKey && q) || undefined}
          onClear={clearFilters}
          // The word that found no run may be a request's id: a status, an agent or a served
          // key alone has no word to look for.
          action={requestLike(q) ? { label: words.LOOK_FOR_REQUEST, onClick: lookForRequest } : undefined}
        />
      )}
      {/* Folded and not yet known whether any run exists: nothing, rather than a state the
          next answer takes back. */}
      {nothingShown && !searching && runsExist !== undefined && (
        <ListState
          kind="empty"
          icon="list-numbered"
          {...(hideConn && runsExist !== false
            ? {
                title: "No runs with memory activity",
                description:
                  "No run with memory activity yet. Runs without any are hidden. A run has memory activity when its agent saves memories under it, or names the memories it relied on when it finishes.",
                action: {
                  label: "Show runs with no memory activity",
                  // The button leaves with this state: focus goes to the toolbar's toggle, else
                  // (a phone, where it is in the View menu) to the page's heading.
                  onClick: () => {
                    refilter(setHideConn)(false);
                    focusAfterUnfold();
                  },
                },
                ...(writes ? { connect: "secondary" as const } : {}),
              }
            : {
                title: "No runs yet",
                description: writes
                  ? "A run is one session of an agent's work: what it read and what it wrote. Runs appear here when a connected agent starts one; the coding-agent plugins start one on a session's first prompt."
                  : "A run is one session of an agent's work: what it read and what it wrote. Runs appear here when someone with writer access connects an agent that starts one.",
                ...(writes ? { connect: "primary" as const } : {}),
              })}
        />
      )}

      {error === null && capped && (
        <p className="mb-3 text-xs text-text-muted">
          Showing the newest {LOCAL_LIMIT} runs: this server sends no more, so the search and the sort cover these.
        </p>
      )}

      {/* A new page scrolls here and takes focus. */}
      <div id={LIST_ID} ref={nav} tabIndex={-1}>
        {error === null && rows.length > 0 && !groupBy && list({ label: "Runs", rows, busy })}

        {/* Grouped: a heading per session, its runs under it. */}
        {error === null && rows.length > 0 && groupBy && (
          <div className="space-y-5" aria-busy={busy || undefined}>
            {groups.map((g, i) => (
              <section key={g.label} aria-labelledby={`runs-session-${i}`}>
                <SectionHeading
                  level={2}
                  id={`runs-session-${i}`}
                  label={truncate(g.label, 32)}
                  caption={`${g.runs.length} run${g.runs.length === 1 ? "" : "s"} · ${g.used} relied on · ${g.written} written · ${listTime(g.latest)}`}
                />
                {list({ label: `Runs in session ${g.label}`, rows: g.runs, hideHeader: i > 0 })}
              </section>
            ))}
          </div>
        )}
      </div>
      {/* Kept on an empty later page (runs finished or left the filter meanwhile), so it steps
          back to the last page. */}
      {error === null && shown !== null && (rows.length > 0 || pagerPage > 0) && (
        <ListPager
          label="Runs pages"
          page={pagerPage}
          resetKey={filterKey}
          busy={loading}
          pageSize={pageSize}
          // Rows read for another filter or page size are not this list's to count or page.
          // Another filter's total is not either, so the pager waits for the new list's first
          // page; a new page size keeps the total, and with it the size choice just used.
          shown={current ? rows.length : 0}
          total={localRows ? localRows.length : shown.filterKey === filterKey ? (shown.total ?? undefined) : undefined}
          capped={capped}
          maxOffset={RUN_LIST_MAX_OFFSET}
          onPage={setPage}
          onPageSize={refilter(setPageSize)}
          topId={LIST_ID}
        />
      )}
    </>
  );
}

type RunsTab = "active" | "history";
const RUNS_TABS = ["active", "history"] as const;
// Not `tab`: Settings, the Review queue, Repositories and a skill's page own that key, and a
// navigation carries every key its destination owns, so a skill's History tab would open
// this page's History.
const TAB_KEY = "runs_tab";

/** Whether the address names what only the list shows: one agent's runs, the runs that read
 *  an item, or a request. */
function historyLinked(): boolean {
  return Boolean(urlParam("agent") || urlParam("served_key") || urlParam("request"));
}

/** The tab the address opens (`?runs_tab=`): the list for a link to what only it shows, else
 *  the board of active runs. */
function linkedTab(): RunsTab {
  return oneOf(RUNS_TABS, urlParam(TAB_KEY)) ?? (historyLinked() ? "history" : "active");
}

// The 8 px a list toolbar reaches past its column, given back as padding.
const TOOLBAR_ROOM = "-mx-2 px-2";

const ABOUT_ACTIVE =
  "The runs in progress in every namespace you read, yours first: what each is doing, what it waits on and what it touches.";
const ABOUT_ACTIVE_MORE =
  "Open a run to see its detail, or select 2 to 4 runs to compare their files, checks and outcomes.";

/** The Runs page: the board of active runs and the namespace's history, under one header, and
 *  the run detail dialog, which opens over either tab. */
export function Runs() {
  const identity = useIdentity();
  const roleRead = useNamespaceRoleRead(identity.namespace);
  const whoami = useStore((s) => s.whoami);
  const phone = useMedia(PHONE_QUERY);
  const [tab, setTab] = useState<RunsTab>(linkedTab);
  // Each tab's description; a phone hides it under the header, so its tooltip says it first.
  const [about, aboutMore] = tab === "history" ? [ABOUT, ABOUT_MORE] : [ABOUT_ACTIVE, ABOUT_ACTIVE_MORE];
  const openRecallForRun = useStore((s) => s.openRecallForRun);
  const navigate = useStore((s) => s.navigate);
  // The session's code lookups, on the Repositories page from the run's start; Back reopens
  // this run from the address.
  const openCodeSession = (r: RunRow) =>
    navigate("code", {
      query: { session: r.session_id, hours: String(hoursSince(r.started_at)) },
      back: `run ${truncate(goalText(r.goal) || r.run_id, 40)}`,
    });
  const [opened, setOpened] = useState<Opened | null>(() => linkedRun(identity.namespace));
  const [detail, setDetail] = useState<RunGetResponse | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState("");
  const [detailRetry, setDetailRetry] = useState(0);
  // The id the address named that this namespace holds no run for.
  const [missing, setMissing] = useState<string | null>(null);
  // The goal button (or row) that opened the replay — refocused on close,
  // since a triggerless Radix dialog restores nothing on its own.
  const openerRef = useRef<HTMLElement | null>(null);
  // Opening and closing a run writes and drops `?run=` in the entry: not a navigation.
  // A row is a run of the page's namespace.
  const openRun = (r: RunRow) => {
    const el = document.activeElement;
    openerRef.current = el instanceof HTMLElement ? el : null;
    setOpened({ id: r.run_id, namespace: identity.namespace, row: r });
    setViewParam("run", r.run_id);
    setViewParam("run_namespace", null);
  };
  const closeRun = () => {
    setOpened(null);
    setDetail(null);
    setViewParam("run", null);
    setViewParam("run_namespace", null);
  };
  // Back or Forward to an entry of this page: its tab and the run it names, or none (the
  // list's `useUrlParam` draws it again as the entry's `served_key` names it).
  useEffect(() => {
    const sync = () => {
      openerRef.current = null;
      setTab(linkedTab());
      setOpened((current) => linkedRun(useStore.getState().identity?.namespace ?? "", current));
    };
    window.addEventListener("popstate", sync);
    return () => window.removeEventListener("popstate", sync);
  }, []);
  // A board row is a run of its own namespace, opened from the address once run.get answers.
  const openActive = (namespace: string, runId: string) => {
    const el = document.activeElement;
    openerRef.current = el instanceof HTMLElement ? el : null;
    setOpened({ id: runId, namespace, row: null });
    setViewParam("run", runId);
    setViewParam("run_namespace", namespace === identity.namespace ? null : namespace);
  };
  // A PR opened from a run (its detail or its board row) rides the address with its repository
  // (`?pr=`, `?pr_repo=`), so a reload reopens its review brief. The drawer resolves the
  // repository to its code namespace.
  const pr = prNumberOf(useUrlParam("pr") ?? "");
  const prRepo = useUrlParam("pr_repo") ?? "";
  const briefOpen = pr > 0 && prRepo !== "";
  const [, redraw] = useReducer((n: number) => n + 1, 0);
  // Mounted from the first PR opened on, so closing it runs its close as any dialog's.
  const [briefMounted, setBriefMounted] = useState(briefOpen);
  if (briefOpen && !briefMounted) setBriefMounted(true);
  const openPr = (repo: string, n: number) => {
    setViewParam("pr", String(n));
    setViewParam("pr_repo", repo);
    redraw();
  };
  const closePr = () => {
    setViewParam("pr", null);
    setViewParam("pr_repo", null);
    redraw();
  };
  // A tab choice is no navigation: it writes `?runs_tab=` in the entry. Active is the page's
  // default, written only where the address names what only the list shows.
  const selectTab = (v: string) => {
    const next: RunsTab = v === "history" ? "history" : "active";
    setTab(next);
    setViewParam(TAB_KEY, next === "history" ? "history" : historyLinked() ? "active" : null);
  };
  // A navigation to this page (a memory's "Runs that read this" chosen over it) opens what
  // its address names: its tab and its run, or none.
  const navSeq = useStore((s) => s.navSeq);
  const [navFor, setNavFor] = useState(navSeq);
  if (navFor !== navSeq) {
    setNavFor(navSeq);
    setTab(linkedTab());
    setOpened((current) => linkedRun(identity.namespace, current));
  }
  // Another namespace: the open run is the address's, which the switch emptied, so the run
  // of the namespace left is never asked of this one.
  const scope = `${identity.org}\n${identity.namespace}`;
  const [shownFor, setShownFor] = useState(scope);
  if (shownFor !== scope) {
    setShownFor(scope);
    setOpened(linkedRun(identity.namespace));
    setDetail(null);
  }

  // Opening run Y after X drops X's run.get answer instead of showing it in Y's drawer.
  // For a run the address named, the answer is also what opens it: the replay waits for
  // the run, and a run its namespace does not hold, or the viewer may not read, opens a
  // notice instead. The run is read in its own namespace, the page's unless the address
  // names another.
  useEffect(() => {
    if (!opened) return;
    const linked = opened.row === null;
    let live = true;
    setDetail(null);
    setDetailError("");
    setMissing(null);
    setDetailLoading(true);
    getRun({ org: identity.org, namespace: opened.namespace }, opened.id)
      .then((d) => {
        if (!live) return;
        if (linked && !d.run) setMissing(opened.id);
        else setDetail(d);
      })
      .catch((e: unknown) => {
        if (!live) return;
        setDetail(null);
        if (!linked) setDetailError(errorLine(e, { read: true }));
        else if (refused(e)) setMissing(opened.id);
        // The address keeps the run, so a reload asks again.
        else toastError("Couldn't open the run", e, { read: true });
      })
      .finally(() => {
        if (live) setDetailLoading(false);
      });
    return () => {
      live = false;
    };
  }, [opened, identity.org, detailRetry]);

  // The opened run as run.get answers it: the list row carries only RUNS_FIELDS.
  // A run.get answer for the run opened before is not this one's.
  const fetched = detail?.run && detail.run.run_id === opened?.id ? detail.run : null;
  // The run the replay draws: the list's row, or what run.get answered for the address's.
  const open = opened?.row ?? fetched;
  const replayed = fetched ?? open;
  // The memories written under the run: run.get's live read (top-level, or in its run row
  // on a server that sends none there), else the list row's.
  const written = detail?.memories_written || fetched?.memories_written || open?.memories_written || [];
  const notFound = opened?.row === null && missing === opened.id;
  // The namespace that holds the open run: its reads, its grade and its memories are there.
  const runScope = { org: identity.org, namespace: opened?.namespace ?? identity.namespace };
  const elsewhere = runScope.namespace !== identity.namespace;
  // The run as run.get answers it, with what it wrote as `written` reads it.
  const liveRow = replayed && { ...replayed, memories_written: written };
  // Grading stays in view for a role that cannot grade, with the role it needs on the run's
  // namespace.
  const gradeReason = callReason(
    "run.grade",
    elsewhere ? { ...roleRead, role: roleOnNamespace(whoami, roleRead.rows, runScope.namespace) } : roleRead,
    whoami,
    runScope.namespace,
  );

  return (
    <PageContainer>
      <PageHeader
        title="Runs"
        tab={tab === "history" ? "History" : "Active"}
        description={about}
        actions={
          <IconButton
            icon="info-in-circle"
            size="sm"
            label="About runs"
            tooltip={phone ? `${about} ${aboutMore}` : aboutMore}
          />
        }
      >
        {/* The board reads every namespace the viewer reads; History, the one picked. */}
        {tab === "history" && (
          <span className="hidden sm:contents">
            <ScopeBadge kind="namespace" value={identity.namespace} />
          </span>
        )}
      </PageHeader>
      {/* One state for a run that is not there and a run the caller may not read, and
          nothing of the address in it. */}
      {notFound && (
        <Alert
          role="status"
          state="info"
          text={NO_RUN_HERE}
          className="mb-3"
          dismissible
          onDismiss={() => {
            closeRun();
            // The button pressed leaves with the notice.
            focusList();
          }}
        />
      )}
      {/* Each tab's list toolbar reaches 8 px past the column (ListToolbar's -mx-2): the tabs
          and their panels leave it that room, so it overflows no box between it and the page. */}
      <Tabs value={tab} onValueChange={selectTab} className={TOOLBAR_ROOM}>
        <Tabs.TriggersList className="mb-4" aria-label="Runs">
          <TabTrigger value="active">Active</TabTrigger>
          <TabTrigger value="history">History</TabTrigger>
        </Tabs.TriggersList>
        <Tabs.Content value="active" className={TOOLBAR_ROOM}>
          {tab === "active" && (
            <ActiveBoard
              onOpenRun={openActive}
              onShowHistory={() => selectTab("history")}
              dialogOpen={open !== null || briefOpen}
              onOpenPr={openPr}
            />
          )}
        </Tabs.Content>
        <Tabs.Content value="history" className={TOOLBAR_ROOM}>
          {tab === "history" && <RunHistory onOpen={openRun} dialogOpen={open !== null || briefOpen} />}
        </Tabs.Content>
      </Tabs>

      {/* Replay dialog: the stored row plus what run.get derives live. */}
      <Modal
        open={open !== null}
        onOpenChange={(v) => {
          if (!v) closeRun();
        }}
        title={(open && goalText(open.goal)) || "Run"}
        className="max-w-[820px] w-full"
        initialFocus="dialog"
        onCloseAutoFocus={(e) => {
          e.preventDefault();
          // A run the address opened has no row behind it, and a namespace switch takes the
          // row away: the list takes the focus.
          if (openerRef.current?.isConnected) openerRef.current.focus();
          else focusList();
        }}
      >
        {/* The ids show cut to fit; each copy button copies the whole id, the value a
            person pastes into a run lookup or a log search. */}
        <div className="flex items-center gap-2 min-w-0">
          <div className="text-xs text-text-muted font-mono truncate min-w-0">{open?.run_id}</div>
          {open?.run_id && <CopyButton text={open.run_id} label="Copy run id" className="shrink-0" />}
          {/* The header behind names the page's namespace: a run of another, which its grade
              and memories go to, names its own. */}
          {open && elsewhere && <ScopeBadge kind="namespace" value={runScope.namespace} />}
        </div>
        {detail && <RunDetailHead detail={detail} />}
        {open && (
          <div className="text-xs text-text-muted mt-1 mb-4 flex items-center gap-2 flex-wrap">
            {/* An open run's live state above says what it is doing: "Active" would repeat it. */}
            {(replayed?.status !== "active" || !detail?.state) && <StatusBadge run={replayed ?? open} />}
            {offRecord(open) && <OffRecordBadge />}
            <span>{displayAgent(open.agent)}</span>
            {open.session_id && open.session_id !== "-" && (
              <>
                <span>·</span>
                <span className="font-mono">session {truncate(open.session_id, 24)}</span>
                <CopyButton text={open.session_id} label="Copy session id" className="shrink-0" />
                {/* No read before the click: the timeline says when nothing was recorded. A
                    session id the timeline refuses names no code call, so it has no link. */}
                {isSessionId(open.session_id) && (
                  <Link component="button" type="button" size="sm" onClick={() => openCodeSession(open)}>
                    Code lookups in this session
                  </Link>
                )}
              </>
            )}
            <span>·</span>
            <span>started {relativeTime(open.started_at)}</span>
            {open.duration_ms > 0 && (
              <>
                <span>·</span>
                <span>took {fmtDuration(open.duration_ms)}</span>
              </>
            )}
            {(replayed?.confidence ?? 0) > 0 && (
              <>
                <span>·</span>
                <span>confidence {replayed?.confidence.toFixed(2)}</span>
              </>
            )}
          </div>
        )}
        <div className="space-y-3">
          {/* Whether the run wrote anything is run.get's live read, where the list row holds
              what its close counted. */}
          {liveRow &&
            liveRow.status !== "active" &&
            hasNoMemoryActivity(liveRow) &&
            metaBool(liveRow.metadata, "implicit") && (
              <Alert
                state="neutral"
                size="small"
                text={`This run was inferred from a connection: the agent named nothing it relied on and wrote nothing under it, and ${
                  INFERRED_CLOSE[closedBy(liveRow.metadata)]
                } rather than the agent completing it.${
                  closedBy(liveRow.metadata) ? " Its status is not a reported outcome." : ""
                }`}
              />
            )}
          {liveRow &&
            liveRow.status !== "active" &&
            reportedNoMemory(liveRow) &&
            !metaBool(liveRow.metadata, "implicit") && (
              <Alert
                state="neutral"
                size="small"
                text={`This run reported no memory activity: the agent started it and ${
                  closedBy(liveRow.metadata)
                    ? "never completed it"
                    : `completed it${liveRow.duration_ms > 0 ? ` ${fmtDuration(liveRow.duration_ms)} later` : ""}`
                }, naming nothing it relied on, and no write was tagged with this run. The fields below say what each one would have needed.`}
              />
            )}
          {open && detailLoading && <Loading layout="inline" label={DETAILS_LOADING} />}
          {/* The run's story comes first: what it was asked, how it ended and whether that held
              up, the memory it relied on and wrote, and what it cost. What it did on the way
              follows. */}
          {replayed?.user_request && (
            <Section title="User request">
              <div className="text-sm whitespace-pre-wrap">{replayed.user_request}</div>
            </Section>
          )}
          {replayed?.expected_outcome && (
            <Section title="Expected outcome">
              <div className="text-sm whitespace-pre-wrap">{replayed.expected_outcome}</div>
            </Section>
          )}
          {replayed?.final_response && (
            <Section title="Final response">
              <div className="text-sm whitespace-pre-wrap">{replayed.final_response}</div>
            </Section>
          )}
          {/* A pass is owed no grade, and the server refuses one. */}
          {fetched && fetched.status !== "active" && !isPassRun(fetched) && (
            <Section title="Did it hold up?">
              <RunGrade key={fetched.run_id} identity={runScope} run={fetched} unavailable={gradeReason} />
            </Section>
          )}
          <Section title="Memories the agent relied on">
            <KeyChipButtons keys={open?.memories_used || []} empty={EMPTY_WHY.used} namespace={runScope.namespace} />
          </Section>
          <Section title="Memories this run wrote">
            <KeyChipButtons keys={written} empty={EMPTY_WHY.written} namespace={runScope.namespace} />
          </Section>
          {replayed && <StoreWritesSection run={replayed} written={written.length} />}
          <Section title="Observations and cost" headingId={FIGURES_HEADING_ID}>
            {detailLoading && <Loading layout="inline" label="Loading the run's figures" />}
            {!detailLoading &&
              detail &&
              open &&
              (() => {
                // The server's names_session: blank or "-" is no session.
                const session = (open.session_id ?? "").trim();
                const hasSession = session !== "" && session !== "-";
                const over = detail.over_budget;
                return (
                  <dl className="grid grid-cols-2 sm:grid-cols-4 gap-3 text-sm m-0">
                    <ReplayFigure label="Observations" help={EMPTY_WHY.observations}>
                      {detail.observations}
                    </ReplayFigure>
                    <ReplayFigure
                      label="Turns"
                      help={
                        !hasSession
                          ? EMPTY_WHY.noSession
                          : detail.unpriced_turns > 0
                            ? `${EMPTY_WHY.sessionCost}. Unpriced: ${EMPTY_WHY.unpriced}`
                            : EMPTY_WHY.sessionCost
                      }
                    >
                      {hasSession ? (
                        <>
                          {detail.turns}
                          {detail.unpriced_turns > 0 && (
                            <span className="text-text-muted"> ({detail.unpriced_turns} unpriced)</span>
                          )}
                        </>
                      ) : (
                        <span className="text-text-muted">no session</span>
                      )}
                    </ReplayFigure>
                    <ReplayFigure label="Cost" help={hasSession ? EMPTY_WHY.sessionCost : EMPTY_WHY.noSession}>
                      {!hasSession ? (
                        <span className="text-text-muted">no session</span>
                      ) : detail.cost_usd > 0 ? (
                        usd(detail.cost_usd)
                      ) : (
                        "—"
                      )}
                    </ReplayFigure>
                    <ReplayFigure label="Budget" help={EMPTY_WHY.budget}>
                      {budgetText(detail)}
                      {over.length > 0 && <span className="text-danger"> · over {over.join(" and ")}</span>}
                    </ReplayFigure>
                  </dl>
                );
              })()}
            {!detailLoading && !detail && detailError && (
              <div role="alert" className="flex flex-wrap items-center gap-2 text-xs text-text-muted">
                <span>Couldn't load the replay: {detailError}</span>
                <Button
                  type="secondary"
                  htmlType="button"
                  onClick={() => {
                    // Retry leaves with the error: focus goes to the section's heading.
                    document.getElementById(FIGURES_HEADING_ID)?.focus();
                    setDetailRetry((n) => n + 1);
                  }}
                >
                  {words.RETRY}
                </Button>
              </div>
            )}
          </Section>
          {open && detail && (
            <RunDetailSections
              detail={detail}
              namespace={runScope.namespace}
              status={replayed?.status ?? open.status}
              onOpenPr={openPr}
            />
          )}
          {/* What the run read is counted there, from the reads on record: no second count
              from another record stands beside it. */}
          {open && (
            <RunReliance
              key={open.run_id}
              identity={runScope}
              runId={open.run_id}
              metadata={open.metadata}
              ranAt={fetched ? ranAt(fetched) : null}
            />
          )}
          {/* The recall history lists the page's namespace: a run of another has none there. */}
          {!detailLoading &&
            detail &&
            open &&
            (detail.recalled_keys.length > 0 || (detail.recalled >= 0 && !elsewhere)) && (
              <Section title="Recall history">
                {detail.recalled_keys.length > 0 && (
                  <>
                    <p className="m-0 mb-1 text-xs text-text-muted">{RECALLED_KEYS}</p>
                    <KeyChipButtons keys={detail.recalled_keys} empty="" namespace={runScope.namespace} />
                  </>
                )}
                {detail.recalled >= 0 && !elsewhere && (
                  <Button
                    type="empty"
                    htmlType="button"
                    iconRight="arrow-right"
                    onClick={() => openRecallForRun(open.run_id)}
                    className={detail.recalled_keys.length > 0 ? "mt-3" : undefined}
                  >
                    Recall history for this run
                  </Button>
                )}
              </Section>
            )}
          {open && Object.keys(open.metadata || {}).length > 0 && (
            <Section title="Metadata">
              <pre className="text-xs font-mono whitespace-pre-wrap break-all">
                {JSON.stringify(open.metadata, null, 2)}
              </pre>
            </Section>
          )}
        </div>
      </Modal>
      {briefMounted && (
        <Suspense fallback={null}>
          <ReviewBriefDrawer
            open={briefOpen}
            onOpenChange={(v) => {
              if (!v) closePr();
            }}
            target={{ repo: prRepo }}
            prNumber={pr}
            // Raised over the run detail when it opened from there.
            layer={open !== null ? "confirm" : "dialog"}
          />
        </Suspense>
      )}
    </PageContainer>
  );
}

const UNFOLD_ID = "runs-show-unfolded";
const LIST_ID = "runs-list";

/** Where the focus goes when what closes has no row to hand it back to: the list of the tab
 *  drawn. Both lists are this page's own, so a replay that closes because the page was left
 *  moves no focus. */
function focusList(): void {
  (document.getElementById(LIST_ID) ?? document.getElementById(BOARD_LIST_ID))?.focus({ preventScroll: true });
}

/** After the empty state's unfold: the toolbar's toggle, else the page's heading. */
function focusAfterUnfold(): void {
  const toggle = document.getElementById(UNFOLD_ID);
  if (toggle) toggle.focus();
  else focusViewHeading();
}
