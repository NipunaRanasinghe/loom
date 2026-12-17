// The Runs page's Active tab: every active run in the namespaces the viewer reads, their own
// first, with presence of other people's runs in the viewer's repositories. Every filter is
// a field of the one run.active read, so it covers what the server holds; only the grouping
// is done here.
import { type ReactNode, useCallback, useId, useMemo, useRef, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { Select } from "@clickhouse/click-ui/Select";
import { TextField } from "@clickhouse/click-ui/TextField";
import {
  ApiError,
  activeRuns,
  PR_NUMBER_MAX,
  RUN_ACTIVE_MAX_CLOSED_WITHIN,
  type ActiveRun,
  type RunActiveRequest,
  type RunActiveResponse,
  type RunStateName,
} from "../../api";
import { NoReadableRun } from "../../components/RunBits";
import { toast, toastError } from "../../components/Toast";
import { RowSkeleton } from "../../components/Skeleton";
import { LoadingSkeleton, SectionHeading, Unavailable } from "../../components/ui";
import { ListState } from "../../components/ui/ListState";
import { ListToolbar } from "../../components/ui/ListToolbar";
import { FLEET_LIMIT, fleetNamespaces, fleetView } from "../../lib/fleet";
import { actorName } from "../../lib/grantSubject";
import { useAbortableEffect, useVisiblePoll } from "../../lib/hooks";
import { canWrite, needsRole, NO_NAMESPACE_PICKED, useNamespaceRoleRead } from "../../lib/namespaceRole";
import { isOpAbsent } from "../../lib/opAbsent";
import { STATE_LABELS } from "../../lib/runWords";
import { useIdentity, useStore } from "../../lib/state";
import { useRowNav } from "../../lib/useRowNav";
import { useRowSelection } from "../../lib/useRowSelection";
import { groupBoard, NO_REPOSITORY, type RepoGroup } from "./boardGroups";
import { BoardRow, boardKey } from "./BoardRow";
import { Compare } from "./Compare";
import { COMPARE_MAX } from "./compareRows";

/** The id of the board's list, which takes the focus when what it opened has none to give back. */
export const BOARD_LIST_ID = "runs-board";

// The runs one read lists, and how long a closed run stays on the board.
const BOARD_LIMIT = 200;
const CLOSED_SHOWN_SECONDS = 3600;
// A task's runs to compare: the most recently active of at most this many.
const TASK_RUNS_READ = 50;
// The PR number is read once typing pauses this long.
const PR_SETTLE_MS = 250;
const REFRESH_KEY = "loom_runs_refresh_v1";
const REFRESH_CHOICES = [
  { ms: 15_000, label: "Every 15 s" },
  { ms: 60_000, label: "Every 60 s" },
  { ms: 0, label: "Paused" },
] as const;
type RefreshMs = (typeof REFRESH_CHOICES)[number]["ms"];

// "" is not a value a Select can hold: this one stands for every value.
const ANY = "*";
const ME = "me";

export const PICK_REPOSITORY = "Pick a repository first";
export const COMPARE_CAP = `You can compare up to ${COMPARE_MAX} runs`;
export const SELECT_TO_COMPARE = `Select 2 to ${COMPARE_MAX} runs`;
export const PR_NEEDS_NEWER = "Finding runs by PR needs a newer server.";
export const NO_OTHER_TASK_RUN = "This task has no other run you can read";

/** "You have no active runs. 3 runs by others below". */
export function noneOfYours(n: number): string {
  return `You have no active runs. ${n} ${n === 1 ? "run" : "runs"} by others below`;
}

/** The disclosure over other people's runs in one repository. */
export function othersLabel(repo: string, n: number): string {
  return repo === NO_REPOSITORY ? `Other people, no repository (${n})` : `Other people on ${repo} (${n})`;
}

/** The fixed sentence under other people's runs for a repository the viewer reads but does
 *  not maintain: the same whether such runs exist or not. */
export function maintainersSee(repo: string): string {
  return `Runs in namespaces you do not read are shown to maintainers of ${repo}.`;
}

export interface BoardFilters {
  /** "" every person, "me" the viewer, else one principal. */
  person: string;
  client: string;
  state: "" | RunStateName;
  /** A repository reference: its id when known, else its name. */
  repo: string;
  /** The settled PR number as typed, and the repository it was asked in. */
  pr: string;
  prRepo: string;
  namespace: string;
}

const NO_FILTERS: BoardFilters = { person: "", client: "", state: "", repo: "", pr: "", prRepo: "", namespace: "" };

function readRefresh(): RefreshMs {
  try {
    const n = Number(localStorage.getItem(REFRESH_KEY) ?? "15000");
    return REFRESH_CHOICES.find((c) => c.ms === n)?.ms ?? 15_000;
  } catch {
    return 15_000;
  }
}

/** A positive PR number the op takes, else 0. */
function prNumberOf(text: string): number {
  const n = /^[0-9]{1,10}$/.test(text) ? Number(text) : 0;
  return n > 0 && n <= PR_NUMBER_MAX ? n : 0;
}

/** The read the filters ask for over `namespaces`. */
export function boardRequest(namespaces: string[], f: BoardFilters): RunActiveRequest {
  const pr = prNumberOf(f.pr);
  if (pr > 0 && f.prRepo)
    return {
      namespaces,
      repos: [f.prRepo],
      pr_number: pr,
      closed_within_seconds: RUN_ACTIVE_MAX_CLOSED_WITHIN,
      limit: BOARD_LIMIT,
      with_intents: true,
    };
  return {
    namespaces,
    my_repos: true,
    with_intents: true,
    closed_within_seconds: CLOSED_SHOWN_SECONDS,
    limit: BOARD_LIMIT,
    ...(f.repo && { repos: [f.repo] }),
    ...(f.person === ME && { mine: true }),
    ...(f.person && f.person !== ME && { actors: [f.person] }),
    ...(f.client && { clients: [f.client] }),
    ...(f.state && { states: [f.state] }),
  };
}

/** An answer, with how its read asked: for a pull request, and as one list. */
interface Answer {
  key: string;
  out: RunActiveResponse;
  pr: boolean;
  flat: boolean;
}

interface Seen {
  /** Other principals whose runs an answer listed. */
  actors: string[];
  clients: string[];
  /** Repository reference → its name. */
  repos: Record<string, string>;
}

const NOTHING_SEEN: Seen = { actors: [], clients: [], repos: {} };

const sorted = (values: Iterable<string>) => [...new Set(values)].sort();

/** What an answer adds to the filters' options: they keep every value seen so far, so a pick
 *  never takes the others away. */
function see(prev: Seen, out: RunActiveResponse): Seen {
  const repos = { ...prev.repos };
  for (const r of [...out.runs, ...out.repos_read])
    if (r.repo || r.repo_id) repos[r.repo_id || r.repo] = r.repo || r.repo_id;
  return {
    actors: sorted([...prev.actors, ...out.runs.filter((r) => r.own !== true && r.actor).map((r) => r.actor)]),
    clients: sorted([...prev.clients, ...out.runs.map((r) => r.client).filter(Boolean)]),
    repos,
  };
}

/** A group's heading and its runs. */
function Group({ heading, children }: { heading: ReactNode; children: ReactNode }) {
  return (
    <section className="space-y-2">
      {heading}
      {children}
    </section>
  );
}

/** A disclosure over a group of runs: closed by default unless `open` says. */
function Fold({
  label,
  open,
  onToggle,
  children,
}: {
  label: string;
  open: boolean;
  onToggle: () => void;
  children: ReactNode;
}) {
  const id = useId();
  return (
    <section>
      <h2 className="m-0">
        <Button
          type="empty"
          htmlType="button"
          iconLeft={open ? "chevron-down" : "chevron-right"}
          aria-expanded={open}
          aria-controls={id}
          onClick={onToggle}
        >
          {label}
        </Button>
      </h2>
      {open && (
        <div id={id} className="mt-2 space-y-2">
          {children}
        </div>
      )}
    </section>
  );
}

export function ActiveBoard(p: {
  onOpenRun: (namespace: string, runId: string, row: ActiveRun) => void;
  /** Shows the History tab (the op-absent state's action). */
  onShowHistory: () => void;
  /** A dialog over the board owns the keys. */
  dialogOpen?: boolean;
  /** Opens a PR's review brief by its repository. */
  onOpenPr?: (repo: string, pr: number) => void;
}) {
  const identity = useIdentity();
  const myNamespaces = useStore((s) => s.myNamespaces);
  const membershipSettled = useStore((s) => s.membershipSettled);
  const roleRead = useNamespaceRoleRead(identity.namespace);
  const view = fleetView(myNamespaces, membershipSettled, identity.namespace);
  const fleet = view.kind === "ready" ? view.fleet : null;

  const [filters, setFilters] = useState<BoardFilters>(NO_FILTERS);
  const [prDraft, setPrDraft] = useState("");
  const [refresh, setRefreshMs] = useState<RefreshMs>(readRefresh);
  const [retry, setRetry] = useState(0);
  const [tick, setTick] = useState(0);
  const [answer, setAnswer] = useState<Answer | null>(null);
  // The last failed read, with its request. Only an answer clears it, so the state that says
  // why there are no rows stays mounted while a retry or a poll reads again.
  const [failed, setFailed] = useState<{ key: string; error: unknown } | null>(null);
  const [loading, setLoading] = useState(false);
  const [seen, setSeen] = useState<Seen>(NOTHING_SEEN);
  const [othersOpen, setOthersOpen] = useState<Record<string, boolean>>({});
  const [closedOpen, setClosedOpen] = useState(false);
  const [compare, setCompare] = useState<{ runs: { namespace: string; runId: string }[]; taskNote?: string } | null>(
    null,
  );
  // The task whose runs "Compare runs of this task" is reading, if any.
  const [taskReading, setTaskReading] = useState<string | null>(null);
  const prHintId = useId();

  // Another org is another board: nothing of the last one stays on screen.
  const [shownFor, setShownFor] = useState(identity.org);
  if (shownFor !== identity.org) {
    setShownFor(identity.org);
    setAnswer(null);
    setFailed(null);
    setSeen(NOTHING_SEEN);
    setFilters(NO_FILTERS);
    setPrDraft("");
    setTaskReading(null);
  }

  // The fleet in code-point order: the set is what is read, so a namespace switch that keeps
  // it reads nothing again.
  const namespaces = fleet ? (filters.namespace ? [filters.namespace] : [...fleet.namespaces].sort()) : [];
  const req = fleet ? boardRequest(namespaces, filters) : null;
  const reqKey = req ? JSON.stringify(req) : "";
  const prMode = req?.pr_number !== undefined;
  // A person or a pull request lists their runs as one list, with no others' group.
  const flatNow = prMode || filters.person !== "";

  useAbortableEffect(
    async (signal, live) => {
      if (!req) return;
      setLoading(true);
      try {
        const out = await activeRuns(identity.org, req, signal);
        if (!live()) return;
        setAnswer({ key: reqKey, out, pr: prMode, flat: flatNow });
        setFailed(null);
        setSeen((prev) => see(prev, out));
      } catch (e) {
        if (live()) setFailed({ key: reqKey, error: e });
      } finally {
        if (live()) setLoading(false);
      }
    },
    [identity.org, reqKey, retry, tick],
  );
  // The rows come from this request's answer. The last answer stays while this request's read
  // is out (its rows keep their focus), never once it failed: another filter's rows would
  // read as this one's.
  const error = failed?.key === reqKey ? failed.error : null;
  const shown = answer?.key === reqKey || error === null ? answer : null;
  const absent = isOpAbsent(error);
  // A server a release behind refuses a pull request's 30-day window, which needs a task there.
  const prRefused = prMode && error instanceof ApiError && error.status === 422;
  // Either answers the same on every tick, so with nothing else on screen polling stops: Retry
  // or another filter reads again. Over this request's rows it goes on, since one poll that
  // reached a replica a release behind says nothing of the next, whose answer clears it.
  const stopped = (absent || prRefused) && shown === null;
  const polls = refresh > 0 && req !== null && !stopped;
  useVisiblePoll(() => setTick((n) => n + 1), refresh || 60_000, polls);

  // The repositories in view: those of the answers so far, by reference.
  const repoRefs = Object.keys(seen.repos);
  const onlyRepo = repoRefs.length === 1 ? repoRefs[0] : "";
  const prRepo = filters.repo || onlyRepo;
  const prBlocked = prRepo === "";

  // The typed PR number settles before it is read, with the repository it is asked in.
  const settleRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const typePr = (text: string) => {
    const digits = text.replace(/[^0-9]/g, "").slice(0, 10);
    setPrDraft(digits);
    if (settleRef.current) clearTimeout(settleRef.current);
    settleRef.current = setTimeout(
      () => setFilters((f) => ({ ...f, pr: digits, prRepo: f.repo || onlyRepo })),
      PR_SETTLE_MS,
    );
  };

  // A pull request is asked in the repository picked; with none left to ask it in, it goes.
  const pickRepo = (repo: string) => {
    const at = repo || onlyRepo;
    if (!at) setPrDraft("");
    setFilters((f) => ({ ...f, repo, prRepo: at, ...(!at && { pr: "" }) }));
  };
  const setFilter = <K extends keyof BoardFilters>(k: K, v: BoardFilters[K]) => setFilters((f) => ({ ...f, [k]: v }));
  const clearFilters = () => {
    if (settleRef.current) clearTimeout(settleRef.current);
    setPrDraft("");
    setFilters(NO_FILTERS);
  };
  // The repository a PR number would be asked in is no filter of its own.
  const filtered = Boolean(
    filters.person || filters.client || filters.state || filters.repo || filters.pr || filters.namespace,
  );
  const chooseRefresh = (ms: RefreshMs) => {
    try {
      localStorage.setItem(REFRESH_KEY, String(ms));
    } catch {
      /* storage refused: the choice holds for this visit */
    }
    setRefreshMs(ms);
  };

  const out = shown?.out ?? null;
  // A server that does not filter by pull request lists every run: none is the PR's.
  const prIgnored = shown !== null && shown.pr && shown.out.ignored_args.includes("pr_number");
  const runs = useMemo(() => (out && !prIgnored ? out.runs : []), [out, prIgnored]);
  // An answer is grouped as its read asked, so the last one reads as before while the next is out.
  const flat = shown?.flat ?? flatNow;
  const board = useMemo(() => groupBoard(runs, flat), [runs, flat]);

  // Only a run the viewer reads in full can be compared: run.get refuses the others.
  const selectable = useMemo(() => runs.filter((r) => !r.presence_only).map(boardKey), [runs]);
  const selection = useRowSelection(selectable, { enabled: !p.dialogOpen && compare === null });
  const selectedRef = useRef(selection.selected);
  selectedRef.current = selection.selected;
  const { toggle } = selection;
  const toggleRun = useCallback(
    (key: string) => {
      const held = selectedRef.current;
      if (!held.has(key) && held.size >= COMPARE_MAX) return;
      toggle(key);
    },
    [toggle],
  );
  const full = selection.selected.size >= COMPARE_MAX;
  const onOpenRef = useRef(p.onOpenRun);
  onOpenRef.current = p.onOpenRun;
  const openRun = useCallback((r: ActiveRun) => onOpenRef.current(r.namespace, r.run_id, r), []);
  const onOpenPrRef = useRef(p.onOpenPr);
  onOpenPrRef.current = p.onOpenPr;
  const hasOpenPr = p.onOpenPr !== undefined;
  const openPr = useCallback((repo: string, pr: number) => onOpenPrRef.current?.(repo, pr), []);

  const fleetRef = useRef(fleet);
  fleetRef.current = fleet;
  const orgNow = useRef(identity.org);
  orgNow.current = identity.org;
  // The task read out: a click waits for it, and its answer opens Compare only while it is the
  // newest and the board still shows the org it was asked in.
  const taskRead = useRef<{ org: string } | null>(null);
  const compareTask = useCallback((taskId: string) => {
    const names = fleetRef.current?.namespaces ?? [];
    const org = orgNow.current;
    if (names.length === 0 || taskRead.current?.org === org) return;
    const mine = { org };
    taskRead.current = mine;
    setTaskReading(taskId);
    const current = () => taskRead.current === mine && orgNow.current === org;
    activeRuns(org, {
      namespaces: names,
      task_id: taskId,
      closed_within_seconds: RUN_ACTIVE_MAX_CLOSED_WITHIN,
      limit: TASK_RUNS_READ,
    })
      .then((task) => {
        if (!current()) return;
        const readable = task.runs
          .filter((r) => !r.presence_only)
          .sort((a, b) => (b.last_activity_at ?? "").localeCompare(a.last_activity_at ?? ""));
        // Compare takes two runs or more, as the toolbar's action does.
        if (readable.length < 2) {
          toast(NO_OTHER_TASK_RUN, "info");
          return;
        }
        const picked = readable.slice(0, COMPARE_MAX);
        setCompare({
          runs: picked.map((r) => ({ namespace: r.namespace, runId: r.run_id })),
          ...(readable.length > picked.length && {
            taskNote: `Showing ${picked.length} of ${readable.length} runs of this task`,
          }),
        });
      })
      .catch((e: unknown) => {
        if (current()) toastError("Couldn't read the runs of this task", e, { read: true });
      })
      .finally(() => {
        if (taskRead.current !== mine) return;
        taskRead.current = null;
        setTaskReading(null);
      });
  }, []);
  const compareSelected = () =>
    setCompare({
      runs: runs
        .filter((r) => selection.selected.has(boardKey(r)))
        .map((r) => ({ namespace: r.namespace, runId: r.run_id })),
    });

  const nav = useRowNav({ enabled: !p.dialogOpen && compare === null && runs.length > 0 });
  const showNamespace = namespaces.length > 1;
  const row = (r: ActiveRun) => (
    <BoardRow
      key={boardKey(r)}
      run={r}
      checked={selection.selected.has(boardKey(r))}
      full={full}
      showNamespace={showNamespace}
      onToggle={toggleRun}
      onOpen={openRun}
      onCompareTask={compareTask}
      taskReading={taskReading !== null && r.task_id === taskReading}
      onOpenPr={hasOpenPr ? openPr : undefined}
    />
  );
  const rowsOf = (g: RepoGroup) => <div className="space-y-2">{g.runs.map(row)}</div>;

  // Every namespace the rule keeps, for the filter shown past the fleet's limit.
  const allNamespaces = useMemo(
    () =>
      fleet && fleet.total > FLEET_LIMIT ? fleetNamespaces(myNamespaces ?? [], identity.namespace, Infinity) : null,
    [fleet, myNamespaces, identity.namespace],
  );

  const toolbar = (
    <>
      <ListToolbar
        label="Board filters"
        search={false}
        count={out && !prIgnored ? `${runs.length} ${runs.length === 1 ? "run" : "runs"}` : undefined}
        selection={
          selection.selected.size > 0
            ? {
                count: selection.selected.size,
                onClear: selection.clear,
                actions: [
                  {
                    label: "Compare",
                    icon: "resize-arrows-horizontal",
                    reason: selection.selected.size < 2 ? SELECT_TO_COMPARE : null,
                    onClick: compareSelected,
                  },
                ],
              }
            : null
        }
      >
        {/* The filters scroll sideways in their own box; its padding is the focus ring's room. */}
        <div className="-m-1 flex min-w-0 items-center gap-2 overflow-x-auto p-1">
          <Select
            value={filters.person || ANY}
            onSelect={(v) => setFilter("person", v === ANY ? "" : v)}
            triggerProps={{ "aria-label": "Person" }}
            className="w-40 shrink-0"
          >
            <Select.Item value={ANY}>Everyone</Select.Item>
            <Select.Item value={ME}>You</Select.Item>
            {seen.actors.map((a) => (
              <Select.Item key={a} value={a}>
                {actorName(a)}
              </Select.Item>
            ))}
          </Select>
          <Select
            value={filters.client || ANY}
            onSelect={(v) => setFilter("client", v === ANY ? "" : v)}
            triggerProps={{ "aria-label": "Client" }}
            className="w-36 shrink-0"
          >
            <Select.Item value={ANY}>Every client</Select.Item>
            {seen.clients.map((c) => (
              <Select.Item key={c} value={c}>
                {c}
              </Select.Item>
            ))}
          </Select>
          <Select
            value={filters.state || ANY}
            onSelect={(v) => setFilter("state", v === ANY ? "" : (v as RunStateName))}
            triggerProps={{ "aria-label": "State" }}
            className="w-44 shrink-0"
          >
            <Select.Item value={ANY}>Every state</Select.Item>
            {(Object.keys(STATE_LABELS) as RunStateName[]).map((s) => (
              <Select.Item key={s} value={s}>
                {STATE_LABELS[s]}
              </Select.Item>
            ))}
          </Select>
          <Select
            value={filters.repo || ANY}
            onSelect={(v) => pickRepo(v === ANY ? "" : v)}
            triggerProps={{ "aria-label": "Repository" }}
            className="w-44 shrink-0"
          >
            <Select.Item value={ANY}>Every repository</Select.Item>
            {repoRefs.map((ref) => (
              <Select.Item key={ref} value={ref}>
                {seen.repos[ref]}
              </Select.Item>
            ))}
          </Select>
          <div className="flex shrink-0 items-center gap-2">
            <div className="w-28">
              <TextField
                aria-label="Pull request"
                placeholder="PR number"
                inputMode="numeric"
                value={prDraft}
                onChange={(v) => {
                  if (!prBlocked) typePr(v);
                }}
                readOnly={prBlocked}
                aria-disabled={prBlocked || undefined}
                aria-describedby={prBlocked ? prHintId : undefined}
              />
            </div>
            {prBlocked && (
              <span id={prHintId} className="whitespace-nowrap text-xs text-text-muted">
                {PICK_REPOSITORY}
              </span>
            )}
          </div>
          {allNamespaces && (
            <Select
              value={filters.namespace || ANY}
              onSelect={(v) => setFilter("namespace", v === ANY ? "" : v)}
              triggerProps={{ "aria-label": "Namespace" }}
              className="w-44 shrink-0"
            >
              <Select.Item value={ANY}>First {FLEET_LIMIT} namespaces</Select.Item>
              {allNamespaces.namespaces.map((ns) => (
                <Select.Item key={ns} value={ns}>
                  {ns}
                </Select.Item>
              ))}
            </Select>
          )}
          <Select
            value={String(refresh)}
            onSelect={(v) => chooseRefresh(Number(v) as RefreshMs)}
            triggerProps={{ "aria-label": "Refresh" }}
            className="w-32 shrink-0"
          >
            {REFRESH_CHOICES.map((c) => (
              <Select.Item key={c.ms} value={String(c.ms)}>
                {c.label}
              </Select.Item>
            ))}
          </Select>
        </div>
      </ListToolbar>
      {/* Mounted with the toolbar, so the cap is said when it is reached. */}
      <p role="status" className={full ? "mb-2 text-xs text-text-muted" : "sr-only"}>
        {full ? COMPARE_CAP : ""}
      </p>
      {fleet && fleet.total > FLEET_LIMIT && (
        <p className="mb-2 text-xs text-text-muted">{`Showing ${FLEET_LIMIT} of ${fleet.total} namespaces`}</p>
      )}
    </>
  );

  const compareDialog = compare && (
    <Compare
      onOpenChange={(v) => {
        if (!v) setCompare(null);
      }}
      runs={compare.runs}
      taskNote={compare.taskNote}
    />
  );

  const skeleton = (
    <LoadingSkeleton label="Loading active runs">
      <div className="space-y-2">
        <RowSkeleton />
        <RowSkeleton />
        <RowSkeleton />
      </div>
    </LoadingSkeleton>
  );

  if (view.kind === "empty")
    return (
      <>
        {toolbar}
        <ListState
          kind="empty"
          icon="list-numbered"
          title="No namespace you read holds runs"
          description="Runs appear here once you can read a namespace where agents work. Ask an admin for a role."
          actions={
            <Unavailable reason={identity.namespace ? needsRole("viewer", identity.namespace) : NO_NAMESPACE_PICKED}>
              <Button type="primary" htmlType="button">
                Connect an agent
              </Button>
            </Unavailable>
          }
        />
      </>
    );

  // A repository the viewer reads but does not maintain withholds the runs in namespaces they
  // do not read. One fixed sentence says so, under other people's runs or in their place, and
  // whether such runs exist or not, so the board never reads as nobody else working there.
  const readers =
    out && !flat && out.presence_scope === "maintainers"
      ? out.repos_read.filter((r) => r.audience === "reader" && r.repo)
      : [];
  const maintainersNote = readers.length > 0 && (
    <div className="space-y-1 text-xs text-text-muted">
      {readers.map((r) => (
        <p key={r.repo_id || r.repo}>{maintainersSee(r.repo)}</p>
      ))}
    </div>
  );

  const writer = canWrite(roleRead.role);
  let body: ReactNode;
  if (out === null && absent) {
    body = (
      <ListState
        kind="empty"
        icon="list-numbered"
        title="Active runs need a newer server"
        description="Try again after the upgrade. History lists this namespace's runs."
        action={{ label: "Show history", onClick: p.onShowHistory }}
      />
    );
  } else if ((out === null && prRefused) || prIgnored) {
    body = <p className="py-2 text-sm text-text-muted">{PR_NEEDS_NEWER}</p>;
  } else if (out === null && error !== null) {
    body = <ListState kind="error" things="active runs" error={error} onRetry={() => setRetry((n) => n + 1)} />;
  } else if (out === null) {
    body = skeleton;
  } else if (runs.length === 0 && shown?.pr) {
    body = <NoReadableRun />;
  } else if (runs.length === 0 && filtered) {
    body = <ListState kind="filtered" things="runs" onClear={clearFilters} />;
  } else if (runs.length === 0) {
    body = (
      <ListState
        kind="empty"
        icon="list-numbered"
        title="No active runs"
        description="Runs appear here while an agent works. The coding plugins start one on a session's first prompt."
        {...(writer
          ? { connect: "primary" as const }
          : {
              actions: (
                <Unavailable reason={needsRole("writer", identity.namespace)}>
                  <Button type="primary" htmlType="button">
                    Connect an agent
                  </Button>
                </Unavailable>
              ),
            })}
      />
    );
  } else {
    const othersByDefault = board.mine.length === 0;
    body = (
      <div className="space-y-5">
        {board.mine.length === 0 && board.othersCount > 0 && (
          <p className="text-sm text-text-muted">{noneOfYours(board.othersCount)}</p>
        )}
        {board.mine.map((g) => (
          <Group key={`mine:${g.repo}`} heading={<SectionHeading level={2} label={g.repo} />}>
            {rowsOf(g)}
          </Group>
        ))}
        {board.others.map((g) => (
          <Fold
            key={`others:${g.repo}`}
            label={othersLabel(g.repo, g.runs.length)}
            open={othersOpen[g.repo] ?? othersByDefault}
            onToggle={() => setOthersOpen((o) => ({ ...o, [g.repo]: !(o[g.repo] ?? othersByDefault) }))}
          >
            {rowsOf(g)}
          </Fold>
        ))}
        {maintainersNote}
        {board.closed.length > 0 && (
          <Fold label={`Closed (${board.closed.length})`} open={closedOpen} onToggle={() => setClosedOpen((v) => !v)}>
            <div className="space-y-2">{board.closed.map(row)}</div>
          </Fold>
        )}
        {out.truncated && <p className="text-xs text-text-muted">{`Showing the first ${BOARD_LIMIT} runs.`}</p>}
      </div>
    );
  }

  return (
    <>
      {toolbar}
      {/* The rows, or the state that says why there are none, stay while a refresh or a retry
          reads, marked busy, so what has the focus keeps it. */}
      <div
        id={BOARD_LIST_ID}
        ref={nav}
        tabIndex={-1}
        aria-busy={(loading && (out !== null || error !== null)) || undefined}
      >
        {body}
        {runs.length === 0 && maintainersNote && <div className="mt-4">{maintainersNote}</div>}
      </div>
      {compareDialog}
    </>
  );
}
