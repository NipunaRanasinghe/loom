import { useEffect, useRef, useState, type ReactNode } from "react";
import { Badge, type BadgeState } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { ButtonGroup } from "@clickhouse/click-ui/ButtonGroup";
import { Link } from "@clickhouse/click-ui/Link";
import { Table } from "@clickhouse/click-ui/Table";
import { Tabs } from "@clickhouse/click-ui/Tabs";
import { setViewParam, urlParam, useStore, useIdentity } from "../../lib/state";
import { oneOf } from "../../lib/oneOf";
import { hasOrgAdminClaim, hasPlatformAdminClaim } from "../../lib/role";
import {
  CONSOLIDATION_RUNS_LIMIT,
  getJson,
  getMemoryById,
  listConsolidations,
  type ConsolidationRunRow,
  getExtractionQuality,
  type ExtractionQualityRow,
  getOpsHealth,
  type OpsHealthCheck,
  type OpMixData,
} from "../../api";
import { useAbortableEffect } from "../../lib/hooks";
import { isRecord } from "../../lib/guards";
import { Skeleton, TableSkeleton } from "../../components/Skeleton";
import { EmptyState } from "../../components/EmptyState";
import { ListState } from "../../components/ui/ListState";
import { ApiError } from "../../lib/errors";
import { errorLine } from "../../lib/errorWords";
import * as words from "../../lib/maintenanceWords";
import * as workerWords from "../../lib/backgroundWorkerWords";
import { ListTime } from "../../components/ui/ListTime";
import { TipTarget } from "../../components/ui/TipTarget";
import { ListToolbar } from "../../components/ui/ListToolbar";
import { BusyButton } from "../../components/ui/BusyButton";
import { ScopeBadge } from "../../components/ScopeBadge";
import { PageContainer } from "../../layout/PageContainer";
import {
  Alert,
  LoadingSkeleton,
  MetaList,
  MetaRow,
  PageHeader,
  SectionHeading,
  Stat,
  TabTrigger,
  TextClamp,
} from "../../components/ui";
import { NO_NAMESPACE_PICKED, useNamespaceRoleRead } from "../../lib/namespaceRole";
import { callReason } from "../../lib/callReason";
import { isCollectionName } from "../../lib/namespace";
import { NamespaceHealthPanel } from "./NamespaceHealth";
import { ProjectionFailuresPanel } from "./ProjectionFailures";
import { RepairsPanel } from "./Repairs";
import { AssistantHealthRow } from "./AssistantHealthRow";

// The worker whose counts are drawn in its row (`counts`, `counts_28d`).
const RETIRE_WORKER = "knowledge_source_retire";

// What `/v1/admin/workers.status` answers as a worker's `state`.
const KNOWN_STATES: ReadonlySet<string> = new Set(["healthy", "degraded", "stalled", "disabled", "waiting"]);

interface WorkerRow {
  name: string;
  // False for a worker the process that answers does not run: the row is off.
  effective: boolean;
  // The server's verdict on the row; absent when it sent none.
  state?: string;
  // The server's sentence on what the worker does.
  description?: string;
  disabled_reason?: string;
  // The server's sentence on why the worker is off.
  disabled_detail?: string;
  // The mode the worker runs under, when the process that answers is not in it.
  outside_mode?: string;
  interval_seconds?: number;
  // last_run_at: latest tick regardless of outcome (success iff
  // consecutive_failures==0); last_error: set only on a failed tick.
  last_run_at?: string;
  last_duration_ms?: number;
  consecutive_failures?: number;
  total_runs?: number;
  last_error?: string;
  // The class of the last failure. The server sends it to every caller, and the text only
  // to one every org admits.
  last_error_kind?: string;
  // The store's contribution. Under blue/green this process (the web tier) runs no
  // worker; the backend merges the freshest loom.worker_status row per worker in, and
  // says where it came from.
  last_pass_status?: PassStatus;
  reporting_from?: string;
  rows_written?: number;
  // The last namespace the pass reached ('' for workers with no notion of one) and why it
  // ran ("manual" = an operator ran it).
  namespace?: string;
  trigger?: string;
  // Where the row's last pass was read: "store" for a stored pass, "registry" for one the
  // process that answers ran.
  source?: string;
  // A stored pass's counts, and its outcome as JSON text.
  items_planned?: number;
  items_done?: number;
  llm_calls?: number;
  spent_usd?: number;
  partial_failures?: number;
  detail?: string;
  // The outcome of the last pass the process that answers ran to its end.
  last_outcome?: Record<string, unknown>;
  // What the newest stored pass counted, and the reading of the passes of 28 days; each
  // absent when the server sent none.
  counts?: Record<string, number>;
  counts_28d?: Record<string, number>;
  // When the oldest pass of that reading started.
  first_pass_at?: string;
}

type PassStatus = "ok" | "failed" | "timeout" | "partial" | "cancelled" | "idle";

interface WorkersStore {
  table?: string;
  rows?: number;
  reporters: string[];
}

// Server bodies are narrowed, never cast: a field of the wrong type reads as absent and an
// entry that is not an object is dropped, so a malformed body renders empty, never throws.
const num = (v: unknown): number | undefined => (typeof v === "number" && Number.isFinite(v) ? v : undefined);
const str = (v: unknown): string | undefined => (typeof v === "string" ? v : undefined);
// A string with something in it: an empty one reads as absent.
const text = (v: unknown): string | undefined => str(v) || undefined;
const isPassStatus = (v: unknown): v is PassStatus => typeof v === "string" && Object.hasOwn(PASS_PILL, v);
// The numbers of an object; undefined for anything that is not an object.
const numbers = (v: unknown): Record<string, number> | undefined =>
  isRecord(v)
    ? Object.fromEntries(Object.entries(v).filter((e): e is [string, number] => num(e[1]) !== undefined))
    : undefined;

function parseWorkerRow(name: string | undefined, b: unknown): WorkerRow | null {
  if (name === undefined || !isRecord(b)) return null;
  return {
    name,
    effective: b.effective === true,
    state: text(b.state),
    description: text(b.description),
    disabled_reason: str(b.disabled_reason),
    disabled_detail: text(b.disabled_detail),
    outside_mode: text(b.outside_mode),
    interval_seconds: num(b.interval_seconds),
    last_run_at: str(b.last_run_at),
    last_duration_ms: num(b.last_duration_ms),
    consecutive_failures: num(b.consecutive_failures),
    total_runs: num(b.total_runs),
    last_error: str(b.last_error),
    last_error_kind: text(b.last_error_kind),
    last_pass_status: isPassStatus(b.last_pass_status) ? b.last_pass_status : undefined,
    reporting_from: str(b.reporting_from),
    rows_written: num(b.rows_written),
    namespace: str(b.namespace),
    trigger: str(b.trigger),
    source: text(b.source),
    items_planned: num(b.items_planned),
    items_done: num(b.items_done),
    llm_calls: num(b.llm_calls),
    spent_usd: num(b.spent_usd),
    partial_failures: num(b.partial_failures),
    detail: text(b.detail),
    last_outcome: isRecord(b.last_outcome) ? b.last_outcome : undefined,
    counts: numbers(b.counts),
    counts_28d: numbers(b.counts_28d),
    first_pass_at: isRecord(b.counts_28d) ? str(b.counts_28d.first_pass_at) : undefined,
  };
}

/** What the retirement of source copies counted, as `loom workers status` words it: the
 *  newest stored pass and the passes of 28 days, or that no count is recorded. */
function RetirementCounts({ w }: { w: WorkerRow }) {
  const last = w.counts;
  const reading = w.counts_28d;
  if (!last && !reading) return <span className="block mt-0.5">No counts recorded</span>;
  return (
    <>
      {last && (
        <span className="block mt-0.5">
          Last pass: {last.expired_silent ?? 0} expired (worker stopped), {last.expired_waiting ?? 0} expired (waiting
          for a person), {last.silent_over_day ?? 0} not verified for over a day
        </span>
      )}
      {reading && (
        <span className="block mt-0.5">
          Last {reading.days ?? 28} days: at most {reading.silent_over_day_max ?? 0} not verified for over a day in one
          pass; {reading.expired_silent ?? 0} and {reading.expired_waiting ?? 0} expired;{" "}
          {(reading.passes ?? 0).toLocaleString()} passes
          {w.first_pass_at && (
            <>
              {" "}
              since <ListTime time={w.first_pass_at} quiet />
            </>
          )}
        </span>
      )}
    </>
  );
}

/** A `/v1/admin/workers.status` body: `workers` keyed by name (or a list of named rows),
 *  plus what `loom.worker_status` contributed. */
function parseWorkersStatus(d: unknown): { rows: WorkerRow[]; store: WorkersStore | null } {
  if (!isRecord(d)) return { rows: [], store: null };
  const w = d.workers;
  const parsed = Array.isArray(w)
    ? w.map((b) => parseWorkerRow(isRecord(b) ? str(b.name) : undefined, b))
    : isRecord(w)
      ? Object.entries(w).map(([name, b]) => parseWorkerRow(name, b))
      : [];
  const s = d.store;
  const store = isRecord(s)
    ? {
        table: str(s.table),
        rows: num(s.rows),
        reporters: Array.isArray(s.reporters) ? s.reporters.filter((r): r is string => typeof r === "string") : [],
      }
    : null;
  return { rows: parsed.filter((r): r is WorkerRow => r !== null), store };
}

// Health answers two questions, one tab each: is Loom working right now, and is what it
// stores any good. One name per tab, for its trigger and the document title.
const HEALTH_TABS = { working: "Is it working", good: "Is it good" } as const;
type HealthTab = keyof typeof HEALTH_TABS;
const TAB_IDS = Object.keys(HEALTH_TABS) as HealthTab[];

// The tab each section is on: the problems an admin acts on, then the quality of what is
// stored. `?tab=<section>` opens that tab scrolled to the section.
const SECTION_TAB = {
  workers: "working",
  projections: "working",
  repairs: "working",
  extraction: "good",
  opmix: "good",
  namespace: "good",
  consolidations: "good",
} as const satisfies Record<string, HealthTab>;
type SectionId = keyof typeof SECTION_TAB;
const SECTION_IDS = Object.keys(SECTION_TAB) as SectionId[];

/** What the address's `tab` asks for: a tab, or a section and the tab it is on; neither for
 *  any other value (another page's tab rides a navigation here). */
function asked(value: string | null): { tab: HealthTab | null; section: SectionId | null } {
  const section = oneOf(SECTION_IDS, value);
  return section ? { tab: SECTION_TAB[section], section } : { tab: oneOf(TAB_IDS, value), section: null };
}

export function Health() {
  const identity = useIdentity();
  // Each operator section follows the gate of the endpoint it reads: the workers are
  // /v1/admin/workers.status (PLATFORM_ADMIN); the operation mix (ops.health) and the
  // projection failures are ORG_ADMIN. A section for the org or the platform is hidden from
  // a role that cannot read it.
  const whoami = useStore((s) => s.whoami);
  const seesWorkers = hasPlatformAdminClaim(whoami);
  const seesOrg = hasOrgAdminClaim(whoami);
  // The namespace's section reads memory.health (VIEWER); every repair is ADMIN, as
  // memory.sweep_expired is, and none reads on open. Both are this namespace's, so they stay
  // for every role: a role that cannot read or repair sees the section with what it needs,
  // and nothing is read for it.
  const roleRead = useNamespaceRoleRead(identity.namespace);
  // With no namespace picked neither has a namespace to read or repair.
  const noNamespace = identity.namespace ? null : NO_NAMESPACE_PICKED;
  const namespaceReason = noNamespace ?? callReason("memory.health", roleRead, whoami, identity.namespace);
  const repairsReason = noNamespace ?? callReason("memory.sweep_expired", roleRead, whoami, identity.namespace);
  // A reader who sees neither the workers nor the projection failures opens on what the
  // namespace stores: their "Is it working" holds the repairs alone.
  const home: HealthTab = seesWorkers || seesOrg ? "working" : "good";
  // The address is read once, as the page opens; a tab picked after it drops the section.
  const [at, setAt] = useState(() => asked(urlParam("tab")));
  const open = at.tab ?? home;
  const selectTab = (tab: HealthTab) => {
    setAt({ tab, section: null });
    setViewParam("tab", tab === home ? null : tab);
  };
  const arrived = (id: SectionId) => at.section === id;

  return (
    <PageContainer>
      <div className="mb-6">
        <PageHeader
          title="Health"
          tab={HEALTH_TABS[open]}
          description="Whether Loom is working right now, and whether what it stores is any good."
        />
      </div>
      <AssistantHealthRow />
      <Tabs value={open} onValueChange={(v) => selectTab(oneOf(TAB_IDS, v) ?? home)}>
        <Tabs.TriggersList className="mb-5" aria-label="Health">
          <TabTrigger value="working" icon="activity">
            {HEALTH_TABS.working}
          </TabTrigger>
          <TabTrigger value="good" icon="check-in-circle">
            {HEALTH_TABS.good}
          </TabTrigger>
        </Tabs.TriggersList>
        <Tabs.Content value="working">
          <div className="space-y-8">
            {seesWorkers && (
              <Section
                id="workers"
                title="Background workers"
                about="The jobs Loom runs in the background for every org on this deployment. A worker with failures, or stalled, needs the cause in its error fixed; Details shows its last pass."
                arrived={arrived("workers")}
              >
                <WorkersPanel />
              </Section>
            )}
            {seesOrg && (
              <Section
                id="projections"
                title="Writes not fully indexed"
                about="Projection failures: writes whose embedding, graph link or summary could not be built, so search can miss what they saved. Retry them once the cause in the error is fixed, or dismiss one that no longer matters."
                arrived={arrived("projections")}
              >
                <ProjectionFailuresPanel />
              </Section>
            )}
            <RepairsSection unavailable={repairsReason} arrived={arrived("repairs")} />
          </div>
        </Tabs.Content>
        <Tabs.Content value="good">
          <div className="space-y-8">
            <Section
              id="extraction"
              title="Extraction quality"
              about="How many memories proposed from conversations reviewers approved or rejected, by namespace. A low approve ratio means extraction saves noise and its rules need tuning."
              arrived={arrived("extraction")}
            >
              <ExtractionQualityPanel />
            </Section>
            {seesOrg && (
              <Section
                id="opmix"
                title="How agents use memory"
                about="What agents' recent calls did: read, create, revise or delete. Memory that only grows and is never revised goes stale; many reads per write can mean an agent is polling."
                arrived={arrived("opmix")}
              >
                <OpMixPanel />
              </Section>
            )}
            <Section
              id="namespace"
              title="This namespace's memory"
              about="How much of what this namespace stores is recalled, how often people correct their agents, the gates its searches use and its recent extractions. Many silent memories or a rising correction rate mean what it stores needs review."
              arrived={arrived("namespace")}
            >
              {namespaceReason ? (
                <p className="m-0 text-sm text-text-muted">{namespaceReason}</p>
              ) : (
                <NamespaceHealthPanel />
              )}
            </Section>
            <ConsolidationsSection arrived={arrived("consolidations")} />
          </div>
        </Tabs.Content>
      </Tabs>
    </PageContainer>
  );
}

/**
 * One part of a Health tab: a plain heading, a sentence or two on what it shows and what to
 * do about it, then the part itself. `arrived`: the address named this section, so it scrolls
 * into view as it mounts. `fold` makes the heading fold the part (Repairs).
 */
function Section({
  id,
  title,
  about,
  arrived,
  fold,
  children,
}: {
  id: SectionId;
  title: string;
  about: string;
  arrived: boolean;
  fold?: { open: boolean; onToggle: () => void; controls: string };
  children: ReactNode;
}) {
  const ref = useRef<HTMLElement>(null);
  useEffect(() => {
    if (arrived) ref.current?.scrollIntoView({ block: "start" });
  }, [arrived]);
  return (
    <section ref={ref} aria-labelledby={`health-${id}`}>
      <SectionHeading id={`health-${id}`} level={2} label={title} fold={fold} />
      <p className="m-0 mb-3 text-sm text-text-muted">{about}</p>
      {children}
    </section>
  );
}

/** The repairs, folded until a person opens them or the address names them: they are tools,
 *  not a state, and a healthy page stays short. The fold stays as it is across a namespace
 *  switch; the panel is mounted per org and namespace (its key), so the switch starts its
 *  inputs over. It reads nothing until a repair is pressed. */
function RepairsSection({ unavailable, arrived }: { unavailable: string | null; arrived: boolean }) {
  const identity = useIdentity();
  const [open, setOpen] = useState(arrived);
  return (
    <Section
      id="repairs"
      title="Repairs"
      about="Fixes run by hand by an admin of this namespace: apply expiries, re-embed, remove an extractor's facts, roll back, and snapshot or restore. Each asks before it changes anything."
      arrived={arrived}
      fold={{ open, onToggle: () => setOpen((v) => !v), controls: "health-repairs-body" }}
    >
      <div id="health-repairs-body" hidden={!open}>
        <RepairsPanel key={`${identity.org}/${identity.namespace}`} unavailable={unavailable} />
      </div>
    </Section>
  );
}

/** Merged memories, once the namespace has a consolidation run: a read of one run decides
 *  whether the section shows, and with no namespace there is none. */
function ConsolidationsSection({ arrived }: { arrived: boolean }) {
  const identity = useIdentity();
  const [has, setHas] = useState(false);
  useAbortableEffect(
    (signal, live) => {
      if (!identity.namespace) {
        setHas(false);
        return;
      }
      listConsolidations({ org: identity.org, namespace: identity.namespace }, { limit: 1, signal })
        .then((r) => {
          if (live()) setHas((r.rows || []).length > 0);
        })
        .catch(() => {
          if (live()) setHas(false);
        });
    },
    [identity.org, identity.namespace],
  );
  if (!has) return null;
  return (
    <Section
      id="consolidations"
      title="Merged memories"
      about="Consolidation runs that merged similar memories into one summary. A failed or skipped run says why, and Details lists what it merged."
      arrived={arrived}
    >
      <ConsolidationsPanel />
    </Section>
  );
}

function fmtInterval(seconds: number): string {
  if (seconds <= 0) return "—";
  if (seconds < 60) return `${seconds}s`;
  if (seconds < 3600) return `${Math.round(seconds / 60)} min`;
  if (seconds < 86400) return `${Math.round(seconds / 3600)} hr`;
  return `${Math.round(seconds / 86400)} d`;
}

// Pill per pass verdict. `ok` needs no pill — the dot says it.
const PASS_PILL: Record<PassStatus, { label: string; state: BadgeState } | null> = {
  ok: null,
  idle: { label: "Idle — ran, nothing to do", state: "neutral" },
  partial: { label: "Partial — a leg failed", state: "warning" },
  timeout: { label: "Timed out at its deadline", state: "danger" },
  failed: { label: "Last pass failed", state: "danger" },
  cancelled: { label: "Cancelled — process stopped mid-pass", state: "warning" },
};

// `deploy:workers:green` → "green"; `iso:w6v3:7864` and other labels as-is.
export function colourOf(label: string | undefined | null): string {
  if (!label) return "";
  const m = /^deploy:(?:web|workers|dev)(?::([a-z0-9-]+))?$/i.exec(label);
  if (m) return m[1] || label;
  return label;
}

function fmtDuration(ms: number): string {
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 60000) return `${(ms / 1000).toFixed(1)} s`;
  return `${Math.round(ms / 60000)} min`;
}

/** What the Workers panel says to a token short of platform admin, in place of the workers. */
const NEEDS_PLATFORM_ADMIN =
  "Needs platform admin: the workers serve every org on this Loom. An operator of it can grant that.";

// A worker's interval is in its own column ("Every"), so the pass line keeps to the pass.
const WORKER_HEADERS = [
  { label: "Worker" },
  { label: "Status", width: "300px" },
  { label: "Last pass" },
  { label: "Every", width: "80px" },
];

/** What a row's last pass answered as its outcome: the JSON object a stored pass keeps in
 *  `detail`, or the outcome of a pass the answering process ran. A stored row also carries
 *  the `last_outcome` of an older pass of that process, which is not its last pass.
 *  `asSent` is a stored detail that is no JSON object. */
function passOutcome(w: WorkerRow): { outcome?: Record<string, unknown>; asSent?: string } {
  // After a failed pass the registry's outcome is an older pass's, or on a private source the
  // code the row's error line says. A failed pass sent without its text still names its kind.
  if (w.source === "registry") return w.last_error || w.last_error_kind ? {} : { outcome: w.last_outcome };
  if (w.source !== "store" || !w.detail) return {};
  try {
    const parsed: unknown = JSON.parse(w.detail);
    if (isRecord(parsed)) return { outcome: parsed };
  } catch {
    // The server cuts a long detail, which leaves text that is no JSON.
  }
  return { asSent: w.detail };
}

/** The badge of a worker that is off, with the server's sentence on why as its tooltip.
 *  Neutral: the text of Click UI's `disabled` badge is under 4.5:1 against its fill. */
function OffBadge({ w }: { w: WorkerRow }) {
  const badge = (
    <Badge
      size="sm"
      state="neutral"
      text={
        w.outside_mode
          ? workerWords.NOT_RUN_IN_THIS_MODE
          : w.disabled_reason === "disabled_by_setting"
            ? "Off in config"
            : w.disabled_reason || "Disabled"
      }
    />
  );
  return w.disabled_detail ? <TipTarget tip={w.disabled_detail}>{badge}</TipTarget> : badge;
}

/**
 * Behind "Details", what the row's last pass counted: why the worker is off, for one that
 * is; the pass's counts and its outcome; the counts the server answers for the worker,
 * named as the newest stored pass's on a row not read from the store. It draws nothing for a
 * row with no pass and for a pass with nothing to list.
 */
function WorkerDetails({ w }: { w: WorkerRow }) {
  const [open, setOpen] = useState(false);
  if (!w.last_run_at) return null;
  const why = w.effective ? undefined : w.disabled_detail;
  const { outcome, asSent } = passOutcome(w);
  // `counts` are the newest stored pass's: the row's pass on a stored row; on a row whose pass
  // the answering process ran, that pass once its row is stored, else the one before it.
  const stored = w.source === "store";
  // A count the list, a sentence or the row says of the same pass is not an outcome row as
  // well.
  const skip = new Set(stored ? Object.keys(w.counts ?? {}) : []);
  for (const key of ["items_planned", "items_done", "rows_written"] as const) {
    if (w[key] !== undefined) skip.add(key);
  }
  const outcomes = outcome ? workerWords.outcomeRows(w.name, outcome, skip) : [];
  // The retirement worker's counts are in its row.
  const counts = workerWords.countLines(w.name, w.name === RETIRE_WORKER ? {} : (w.counts ?? {}));
  const counted = counts.sentences.length > 0 || counts.pairs.length > 0;
  const calls = w.llm_calls ?? 0;
  const spent = w.spent_usd ?? 0;
  const failures = w.partial_failures ?? 0;
  const listed =
    w.items_done !== undefined ||
    w.rows_written !== undefined ||
    calls > 0 ||
    spent > 0 ||
    failures > 0 ||
    outcomes.length > 0 ||
    asSent !== undefined;
  if (!why && !listed && !counted) return null;

  return (
    <div className="mt-0.5">
      <Button
        type="empty"
        htmlType="button"
        iconLeft={open ? "chevron-down" : "chevron-right"}
        onClick={() => setOpen((v) => !v)}
        aria-expanded={open}
      >
        {workerWords.DETAILS}
      </Button>
      {open && (
        <div className="mt-2 max-w-full p-2 text-xs text-text-muted bg-surface-2 rounded overflow-x-auto leading-relaxed">
          {why && <div>{why}</div>}
          {listed && (
            <MetaList aria-label={workerWords.LAST_PASS} className={why ? "mt-1" : ""}>
              {w.items_done !== undefined && (
                <MetaRow label={workerWords.ITEMS}>{workerWords.itemsWords(w.items_done, w.items_planned)}</MetaRow>
              )}
              {w.rows_written !== undefined && (
                <MetaRow label={workerWords.ROWS_WRITTEN}>{w.rows_written.toLocaleString()}</MetaRow>
              )}
              {calls > 0 && <MetaRow label={workerWords.MODEL_CALLS}>{calls.toLocaleString()}</MetaRow>}
              {spent > 0 && <MetaRow label={workerWords.SPEND}>{workerWords.spendWords(spent)}</MetaRow>}
              {failures > 0 && (
                <MetaRow label={workerWords.PARTIAL_FAILURES} tone="warn">
                  {failures.toLocaleString()}
                </MetaRow>
              )}
              {outcomes.map((row) => (
                // A key this build has no words for is drawn as the key.
                <MetaRow key={row.key} label={row.label ?? <span className="font-mono">{row.key}</span>}>
                  {row.text}
                </MetaRow>
              ))}
              {asSent !== undefined && (
                <MetaRow label={workerWords.DETAIL} mono className="whitespace-pre-wrap">
                  {asSent}
                </MetaRow>
              )}
            </MetaList>
          )}
          {counted && !stored && <div className="mt-1">{workerWords.NEWEST_STORED_PASS}</div>}
          {counts.sentences.map((sentence) => (
            <div key={sentence} className="mt-1">
              {sentence}
            </div>
          ))}
          {counts.pairs.map(([key, value]) => (
            <div key={key} className="mt-1">
              <span className="font-mono">{key}</span>: {value.toLocaleString()}
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

export function WorkersPanel() {
  const [rows, setRows] = useState<WorkerRow[] | null>(null);
  const [store, setStore] = useState<WorkersStore | null>(null);
  const [refreshKey, setRefreshKey] = useState(0);
  const [showAll, setShowAll] = useState(false);
  // With every worker healthy the toolbar's "All systems running" is the section's answer,
  // and the table opens on request.
  const [listed, setListed] = useState(false);
  const [error, setError] = useState<unknown>(null);
  // workers.status is on `admin_router`, which admits a platform admin alone
  // (`server/insights/app/admin_routes.py::require_admin`). Without that claim the panel
  // says what it needs and reads nothing (the dashboard never issues a request the token
  // cannot make).
  const whoami = useStore((s) => s.whoami);
  const canReadWorkers = hasPlatformAdminClaim(whoami);
  // Refresh keeps the workers on screen, marked busy, until the read answers.
  const [refreshing, setRefreshing] = useState(false);

  useAbortableEffect(
    (signal, live) => {
      if (!canReadWorkers) return;
      setRefreshing(true);
      setError(null);
      getJson<unknown>("/v1/admin/workers.status", { signal })
        .then((d) => {
          if (!live()) return;
          const parsed = parseWorkersStatus(d);
          setStore(parsed.store);
          setRows(parsed.rows);
        })
        .catch((e) => {
          if (live()) setError(e);
        })
        .finally(() => {
          if (live()) setRefreshing(false);
        });
    },
    [refreshKey, canReadWorkers],
  );

  if (!canReadWorkers) return <p className="m-0 text-sm text-text-muted">{NEEDS_PLATFORM_ADMIN}</p>;

  // The state is the server's: the page judges no worker by its times or its counts.
  const issues = (rows || []).filter((w) => w.state === "degraded" || w.state === "stalled");
  const effective = (rows || []).filter((w) => w.effective);
  // On, with no state this build knows: the page cannot say they are running.
  const unknown = effective.filter((w) => !w.state || !KNOWN_STATES.has(w.state));
  // "all systems running" needs a report from somewhere — this process's registry or the
  // store — not merely a configured worker list.
  const reporting = effective.filter((w) => !!w.last_run_at);
  const allHealthy = rows !== null && issues.length === 0 && unknown.length === 0 && reporting.length > 0;
  const folded = allHealthy && !listed;
  const colours = Array.from(new Set((store?.reporters ?? []).filter(Boolean).map(colourOf)));

  // Hide the rows off by a setting or by the mode unless "Show all" is on.
  const visible = (rows || []).filter(
    (w) => showAll || w.effective || (w.disabled_reason && w.disabled_reason !== "disabled_by_setting"),
  );
  const hiddenByConfig = (rows || []).length - visible.length;

  return (
    <div>
      {/* Above the bar, as the projection failures' org badge is: beside the verdict and
          Refresh it leaves a 375 px bar no room. */}
      <div className="mb-3">
        <ScopeBadge kind="loom-wide" />
      </div>
      <ListToolbar
        label="Workers status"
        search={false}
        count={
          !error && rows !== null && visible.length > 0
            ? `${visible.length} ${visible.length === 1 ? "worker" : "workers"}`
            : undefined
        }
      >
        {/* With no rows at all the empty state below says it. */}
        {!error &&
          rows !== null &&
          rows.length > 0 &&
          (allHealthy ? (
            <Badge text="All systems running" state="success" />
          ) : issues.length > 0 || unknown.length > 0 ? (
            <>
              {issues.length > 0 && (
                <Badge text={`${issues.length} ${issues.length === 1 ? "issue" : "issues"}`} state="danger" />
              )}
              {unknown.length > 0 && (
                <span className="truncate text-sm text-text-muted">{workerWords.stateUnknownFor(unknown.length)}</span>
              )}
            </>
          ) : (
            <span className="truncate text-sm text-text-muted">No workers reporting</span>
          ))}
        <BusyButton
          type="secondary"
          htmlType="button"
          iconLeft="refresh"
          onClick={() => setRefreshKey((k) => k + 1)}
          busy={refreshing}
          className="ml-auto shrink-0"
        >
          Refresh
        </BusyButton>
      </ListToolbar>
      {!error && allHealthy && (
        <Button
          type="empty"
          htmlType="button"
          iconLeft={listed ? "chevron-down" : "chevron-right"}
          onClick={() => setListed((v) => !v)}
          aria-expanded={listed}
          className="mb-3"
        >
          {`Workers (${visible.length})`}
        </Button>
      )}
      {!error && rows !== null && colours.length > 0 && !folded && (
        <p className="mb-3 text-xs text-text-muted" data-testid="reporting-colours">
          Reporting from {colours.join(", ")}
          {store?.rows ? (
            <>
              {" "}
              · {store.rows} {store.rows === 1 ? "row" : "rows"} in {store.table || "loom.worker_status"}
            </>
          ) : null}
        </p>
      )}
      {!!error && <ListState kind="error" things="workers" error={error} onRetry={() => setRefreshKey((k) => k + 1)} />}
      {!error && rows === null && (
        <Table
          aria-label="Workers"
          aria-busy
          size="sm"
          headers={WORKER_HEADERS}
          rows={[]}
          noDataMessage={<TableSkeleton label="Loading workers" />}
        />
      )}
      {!error && rows !== null && (rows.length === 0 || visible.length === 0) && (
        <ListState
          kind="empty"
          icon="settings"
          title={rows.length === 0 ? "No workers reporting" : "Nothing to show"}
          description={
            rows.length === 0 ? "No worker status came back for this page." : workerWords.EVERY_WORKER_DISABLED
          }
          action={rows.length > 0 ? { label: "Show all", onClick: () => setShowAll(true) } : undefined}
        />
      )}
      {!error && rows !== null && rows.length > 0 && reporting.length === 0 && effective.length > 0 && (
        <Alert
          role="status"
          className="mb-3"
          state="neutral"
          size="small"
          text={
            <>
              <strong>No pass reported yet.</strong> This page found no finished pass in this process or in
              loom.worker_status for the last 7 days.
            </>
          }
        />
      )}
      {!error && rows !== null && visible.length > 0 && !folded && (
        <div className="space-y-1.5" data-testid="workers-list" aria-busy={refreshing || undefined}>
          <Table
            aria-label="Workers"
            size="sm"
            headers={WORKER_HEADERS}
            rows={visible.map((w) => {
              const off = !w.effective;
              const pill = !off && w.last_pass_status ? PASS_PILL[w.last_pass_status] : null;
              const streak = w.consecutive_failures ?? 0;
              const from = colourOf(w.reporting_from);
              const written = w.rows_written ?? 0;
              return {
                id: w.name,
                items: [
                  {
                    overflowMode: "wrap",
                    label: (
                      <div className="min-w-0">
                        <div className="text-sm font-medium text-text font-mono">{w.name}</div>
                        {/* As the server sent it: no Markdown is rendered. */}
                        {w.description && <div className="text-xs text-text-muted mt-0.5">{w.description}</div>}
                      </div>
                    ),
                  },
                  {
                    overflowMode: "wrap",
                    label: (
                      <div className="flex items-center gap-1.5 flex-wrap">
                        {w.state === "healthy" && !pill && <Badge size="sm" state="success" text="Healthy" />}
                        {streak > 0 && (
                          <Badge
                            size="sm"
                            state="danger"
                            text={`${streak} consecutive failure${streak === 1 ? "" : "s"}`}
                          />
                        )}
                        {pill && <Badge size="sm" state={pill.state} text={pill.label} />}
                        {w.state === "degraded" && streak === 0 && !pill && (
                          <Badge size="sm" state="danger" text={workerWords.DEGRADED} />
                        )}
                        {w.state === "stalled" && (
                          <Badge size="sm" state="warning" text="Stalled — overdue for a tick" />
                        )}
                        {!w.state && !off && (
                          <TipTarget tip={workerWords.STATE_UNKNOWN_TIP}>
                            <Badge size="sm" state="neutral" text={workerWords.STATE_UNKNOWN} />
                          </TipTarget>
                        )}
                        {/* A state this build has no badge for, as sent. */}
                        {w.state && !KNOWN_STATES.has(w.state) && <Badge size="sm" state="neutral" text={w.state} />}
                        {off && <OffBadge w={w} />}
                      </div>
                    ),
                  },
                  {
                    overflowMode: "wrap",
                    label:
                      off && !w.last_run_at ? (
                        <span className="text-xs text-text-muted">—</span>
                      ) : (
                        <div className="text-xs text-text-muted tabular">
                          {w.last_run_at ? (
                            <>
                              Last ran <ListTime time={w.last_run_at} quiet />
                              {w.last_duration_ms != null && <> · took {fmtDuration(w.last_duration_ms)}</>}
                              {written > 0 && <> · {written.toLocaleString()} rows written</>}
                              {w.total_runs != null && <> · {w.total_runs.toLocaleString()} runs total</>}
                              {from && (
                                <>
                                  {" "}
                                  · reporting from{" "}
                                  <span className="font-mono">
                                    {from}
                                    {from !== w.reporting_from && (
                                      <span className="sr-only"> ({w.reporting_from})</span>
                                    )}
                                  </span>
                                </>
                              )}
                              {/* A collection by its address, the name an operator looks for. */}
                              {w.namespace && (
                                <>
                                  {" "}
                                  ·{" "}
                                  {isCollectionName(w.namespace) ? "last collection reached" : "last namespace reached"}
                                  : <span className="font-mono">{w.namespace}</span>
                                </>
                              )}
                              {w.trigger === "manual" && <> · manual run</>}
                            </>
                          ) : (
                            <>No pass reported yet</>
                          )}
                          {/* The kind stands in for a text the server did not send, and a
                              note in words says where that text is. */}
                          {(w.last_error || w.last_error_kind) && w.state !== "healthy" && (
                            <span className="block text-danger mt-0.5">
                              Error: {(w.last_error || w.last_error_kind || "").slice(0, 200)}
                              {!w.last_error && (
                                <span className="text-text-muted"> · {workerWords.ERROR_TEXT_IN_LOG}</span>
                              )}
                            </span>
                          )}
                          {w.name === RETIRE_WORKER && <RetirementCounts w={w} />}
                          <WorkerDetails w={w} />
                        </div>
                      ),
                  },
                  {
                    label: (
                      <span className="text-xs text-text-muted tabular">
                        {w.interval_seconds === 0
                          ? "back to back"
                          : w.interval_seconds
                            ? fmtInterval(w.interval_seconds)
                            : "—"}
                      </span>
                    ),
                  },
                ],
              };
            })}
          />
          {hiddenByConfig > 0 && !showAll && (
            <Button type="empty" htmlType="button" fillWidth iconLeft="eye" onClick={() => setShowAll(true)}>
              {workerWords.showDisabled(hiddenByConfig)}
            </Button>
          )}
          {showAll && hiddenByConfig === 0 && (
            <Button type="empty" htmlType="button" fillWidth iconLeft="eye-closed" onClick={() => setShowAll(false)}>
              {workerWords.HIDE_DISABLED}
            </Button>
          )}
        </div>
      )}
    </div>
  );
}

// How agents in this namespace spend their calls. A healthy memory policy reads less and
// revises more; an append-only bank or a polling read load shows up here before it shows
// up as stale answers.
const CLASS_INFO: Record<string, { label: string; blurb: string }> = {
  create: { label: "Create", blurb: "New memories, one at a time, from messages or in bulk, and new records" },
  read: { label: "Read", blurb: "Gets, searches, questions, lists, session context and facts" },
  update: { label: "Update", blurb: "Revisions of an existing memory" },
  annotate: { label: "Annotate", blurb: "Links, evidence, verification and pins on existing memories" },
  delete: { label: "Delete", blurb: "Deletes, clears, demotions and redactions" },
  scratchpad: { label: "Scratchpad", blurb: "A run's working notes" },
  maintain: { label: "Maintain", blurb: "Consolidation, deduplication, reindexing and sweeps" },
  other: { label: "Other", blurb: "Anything not classified above" },
};

/** The `op_mix` check's data block, or null when it is not one (a failed check carries none,
 *  or a proxy rewrote it): the panel then reads "check failed" instead of throwing mid-render. */
export function parseOpMix(d: unknown): OpMixData | null {
  if (!isRecord(d)) return null;
  const window_days = num(d.window_days);
  const writes = num(d.writes);
  const agents = num(d.agents);
  if (window_days === undefined || writes === undefined || agents === undefined) return null;
  const counts: Record<string, number> = {};
  if (isRecord(d.counts)) {
    for (const [k, v] of Object.entries(d.counts)) {
      const n = num(v);
      if (n !== undefined) counts[k] = n;
    }
  }
  const top: OpMixData["top"] = [];
  if (Array.isArray(d.top)) {
    for (const t of d.top) {
      if (!isRecord(t)) continue;
      const operation = str(t.operation);
      const cls = str(t.class);
      const count = num(t.count);
      if (operation !== undefined && cls !== undefined && count !== undefined)
        top.push({ operation, class: cls, count });
    }
  }
  return {
    window_days,
    counts,
    writes,
    reads_per_write: num(d.reads_per_write) ?? null,
    update_share: num(d.update_share) ?? null,
    agents,
    top,
  };
}

/** ops.health's op_mix answer, with the scope it was read for: a report ({check, data}), a
 *  check the server ran but could not compute (data: null — status "fail", detail says
 *  why), or null when the request was refused (an answer always carries the op_mix
 *  check). Any other failed read is said as one. */
export function OpMixPanel() {
  const identity = useIdentity();
  const [pickedScope, setPickedScope] = useState<"namespace" | "org">("namespace");
  // With no namespace picked the org is the only scope there is.
  const scope = identity.namespace ? pickedScope : "org";
  const [op, setOp] = useState<
    { check: OpsHealthCheck; data: OpMixData | null; scope: typeof scope } | null | undefined
  >(undefined);
  const [error, setError] = useState<unknown>(null);
  // Retry reads again through the effect.
  const [reads, setReads] = useState(0);
  // A scope toggle keeps the mix (and the toggle) on screen, marked busy, until it answers;
  // another namespace starts over, during render, so its figures never draw under the new
  // namespace's badge.
  const [refreshing, setRefreshing] = useState(false);
  const opKey = `${identity.org}/${identity.namespace}`;
  const [opFor, setOpFor] = useState(opKey);
  if (opFor !== opKey) {
    setOpFor(opKey);
    setOp(undefined);
    setError(null);
  }

  useAbortableEffect(
    (signal, live) => {
      setRefreshing(true);
      setError(null);
      const asked = scope;
      getOpsHealth(
        { org: identity.org, namespace: identity.namespace },
        { namespace: scope === "namespace" ? identity.namespace : null, signal },
      )
        .then((r) => {
          if (!live()) return;
          const check = r.checks.find((c) => c.name === "op_mix");
          // Every answer carries the op_mix check: one without it is a failed read.
          if (check) setOp({ check, data: parseOpMix(check.data), scope: asked });
          else setError(new Error("The health check answered without the operation mix"));
        })
        .catch((e) => {
          if (!live()) return;
          // A refusal is the role, said as such; any other failure is a failed read.
          if (e instanceof ApiError && e.status === 403) setOp(null);
          else setError(e);
        })
        .finally(() => {
          if (live()) setRefreshing(false);
        });
    },
    [identity.org, identity.namespace, scope, reads],
  );

  if (op === undefined && !error)
    return (
      <LoadingSkeleton label="Loading the operation mix">
        <Skeleton className="h-40 w-full" />
      </LoadingSkeleton>
    );
  // The scope row stays above every state: a scope whose read failed is left with it. Its
  // badge names the scope of what is shown: the read's scope over a report or a failed
  // check (a toggle's read has not yet replaced it), the asked one over a failed read.
  const scopeRow = (shown: typeof scope, summary?: ReactNode) => (
    <div className="flex flex-wrap items-center gap-3">
      {shown === "namespace" ? (
        <ScopeBadge kind="namespace" value={identity.namespace} />
      ) : (
        <Badge size="sm" state="neutral" text={`org · ${identity.org}`} />
      )}
      {identity.namespace && (
        <ButtonGroup
          aria-label="Operation mix scope"
          options={[
            { value: "namespace", label: "This namespace" },
            { value: "org", label: "Whole org" },
          ]}
          selected={scope}
          onClick={(value) => setPickedScope(value === "org" ? "org" : "namespace")}
        />
      )}
      {summary}
    </div>
  );
  const withScope = (shown: typeof scope, body: ReactNode) => (
    <div className="space-y-4" aria-busy={refreshing || undefined}>
      {scopeRow(shown)}
      {body}
    </div>
  );
  if (error)
    return withScope(
      scope,
      <ListState kind="error" things="the operation mix" error={error} onRetry={() => setReads((n) => n + 1)} />,
    );
  if (!op) {
    return withScope(
      scope,
      <EmptyState
        icon="pie-chart"
        title="Operation mix unavailable"
        description="Only an org admin can see the operation mix."
      />,
    );
  }
  const { check, data } = op;
  if (data === null) {
    // The check's detail is the read for op.scope, which the badge names.
    return withScope(
      op.scope,
      <EmptyState
        icon="pie-chart"
        title="Operation mix check failed"
        description={check.repair ? `${check.detail} — ${check.repair}` : check.detail}
      />,
    );
  }
  const total = Object.values(data.counts).reduce((a, b) => a + b, 0);
  const classes = ["create", "read", "update", "annotate", "delete", "scratchpad", "maintain", "other"].filter(
    (k) => (data.counts[k] ?? 0) > 0,
  );
  const tone = check.status === "ok" ? "bg-success" : check.status === "warn" ? "bg-warn" : "bg-danger";
  const fmt = (n: number) => n.toLocaleString();
  return (
    <div className="space-y-4" aria-busy={refreshing || undefined}>
      {scopeRow(
        op.scope,
        <span className="text-xs text-text-muted">
          last {data.window_days} d · {fmt(total)} calls · {data.agents} agent{data.agents === 1 ? "" : "s"}
        </span>,
      )}

      <div className="rounded-xl border border-border bg-surface p-4">
        <div className="flex items-start gap-2">
          <span className={`mt-1.5 inline-block h-2 w-2 rounded-full ${tone}`} />
          <div className="text-sm">
            <div className="font-medium">{check.detail}</div>
            {check.repair && <div className="text-text-muted mt-0.5">{check.repair}</div>}
          </div>
        </div>
        <div className="mt-4 grid grid-cols-2 sm:grid-cols-3 gap-3 text-sm">
          <Stat
            label="Reads per write"
            value={data.reads_per_write === null ? "—" : data.reads_per_write.toFixed(1)}
            hint="a well-tuned agent reads less per write over time"
          />
          <Stat
            label="Update share"
            value={data.update_share === null ? "—" : `${(data.update_share * 100).toFixed(2)}%`}
            hint="revisions ÷ (creates + revisions); a bank that never revises only grows"
          />
          <Stat label="Deletes" value={fmt(data.counts.delete ?? 0)} hint="deletes are normally a small share" />
        </div>
      </div>

      {total > 0 && (
        <div className="rounded-xl border border-border bg-surface p-4">
          <div className="flex h-3 w-full overflow-hidden rounded-full bg-surface-2">
            {classes.map((k) => (
              <div
                key={k}
                className={`${CLASS_BAR[k]} h-full`}
                style={{ width: `${(100 * data.counts[k]) / total}%` }}
              />
            ))}
          </div>
          <div className="mt-3 grid grid-cols-2 sm:grid-cols-4 gap-x-4 gap-y-2 text-xs">
            {classes.map((k) => (
              <div key={k} className="flex items-start gap-2">
                <span className={`mt-1 inline-block h-2 w-2 rounded-sm ${CLASS_BAR[k]}`} />
                <div>
                  <div className="font-medium">
                    {CLASS_INFO[k].label} <span className="text-text-muted tabular-nums">{fmt(data.counts[k])}</span>
                  </div>
                  <div className="text-text-muted">{CLASS_INFO[k].blurb}</div>
                </div>
              </div>
            ))}
          </div>
        </div>
      )}

      {data.top.length > 0 && (
        <Table
          size="sm"
          headers={[{ label: "Operation" }, { label: "Class" }, { label: "Calls", width: "120px" }]}
          rows={data.top.map((t) => ({
            id: t.operation,
            items: [
              { label: <span className="font-mono text-xs">{t.operation}</span> },
              { label: CLASS_INFO[t.class]?.label ?? t.class },
              { label: <span className="tabular-nums">{fmt(t.count)}</span> },
            ],
          }))}
        />
      )}
    </div>
  );
}

const CLASS_BAR: Record<string, string> = {
  create: "bg-cat-4",
  read: "bg-text-muted",
  update: "bg-cat-6",
  annotate: "bg-cat-5",
  delete: "bg-cat-7",
  scratchpad: "bg-cat-3",
  maintain: "bg-text-muted",
  other: "bg-text-muted",
};

export function ConsolidationsPanel() {
  const identity = useIdentity();
  const [rows, setRows] = useState<ConsolidationRunRow[] | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [reload, setReload] = useState(0);

  useAbortableEffect(
    (signal, live) => {
      setRows(null);
      setError(null);
      listConsolidations(
        { org: identity.org, namespace: identity.namespace },
        { limit: CONSOLIDATION_RUNS_LIMIT, signal },
      )
        .then((r) => {
          if (live()) setRows(r.rows || []);
        })
        .catch((e) => {
          if (live()) setError(e);
        });
    },
    [identity.org, identity.namespace, reload],
  );

  if (error) {
    return <ListState kind="error" things="consolidations" error={error} onRetry={() => setReload((n) => n + 1)} />;
  }
  if (rows === null)
    return (
      <LoadingSkeleton label="Loading consolidations">
        <Skeleton className="h-40 w-full" />
      </LoadingSkeleton>
    );
  return (
    <div>
      <div className="mb-3">
        <ScopeBadge kind="namespace" value={identity.namespace} />
      </div>
      <ConsolidationsTable rows={rows} />
    </div>
  );
}

/** A summary's link that did not open the drawer, with why. It holds the run as the read
 *  answered it, so the line shows under that run alone. */
interface Unopened {
  run: ConsolidationRunRow;
  text: string;
}

function ConsolidationsTable({ rows }: { rows: ConsolidationRunRow[] }) {
  const identity = useIdentity();
  const inspect = useStore((s) => s.inspect);
  // The summary link pressed last, until its read answered. A later press, in the same row
  // or another, replaces it: the answer of the one before is dropped, so the drawer opens
  // on the summary pressed last.
  const [asked, setAsked] = useState<{ run: ConsolidationRunRow } | null>(null);
  const [unopened, setUnopened] = useState<Unopened | null>(null);

  useAbortableEffect(
    (_signal, live) => {
      if (!asked) return;
      const { run } = asked;
      const say = (text: string) => live() && setUnopened({ run, text });
      // The row is only named here, so a high-sensitivity value is not read. The read takes
      // no signal: the client then bounds it, so a read that stalls ends as a failure the
      // line says, and `live` drops the answer of a press that a later one replaced.
      getMemoryById(identity.org, run.output_memory_id, { omit_high_value: true })
        .then((row) => {
          if (!live()) return;
          // The drawer reads by key in the header's namespace: a row the read does not find
          // there is not opened.
          if (!row.found || row.namespace !== identity.namespace) say(words.UNOPENED);
          else inspect(row.memory_key, { agent: row.agent, userId: row.user_id, sessionId: row.session_id });
        })
        .catch((e: unknown) => say(words.couldNotOpen(errorLine(e, { read: true }))));
    },
    [asked],
  );

  if (rows.length === 0) {
    return <ListState kind="empty" icon="cards" title={words.NO_RUNS_TITLE} description={words.NO_RUNS_DESCRIPTION} />;
  }
  const openMemory = (run: ConsolidationRunRow) => {
    setUnopened(null);
    setAsked({ run });
  };
  return (
    <>
      <Table
        aria-label={words.RUNS_TABLE}
        size="sm"
        headers={[
          { label: "Status", width: "110px" },
          { label: "Output key" },
          { label: "Sources", width: "90px" },
          { label: "Tokens", width: "90px" },
          { label: "Duration", width: "100px" },
          { label: "When", width: "120px" },
        ]}
        rows={rows.map((r) => ({
          id: r.run_id,
          items: [
            {
              label: (
                <Badge size="sm" text={words.runStatusLabel(r.status)} state={RUN_STATE.get(r.status) ?? "neutral"} />
              ),
            },
            {
              label: (
                <RunDetails run={r} unopened={unopened?.run === r ? unopened.text : null} onOpenMemory={openMemory} />
              ),
              overflowMode: "wrap",
            },
            { label: <span className="tabular">{r.cluster_size}</span> },
            { label: <span className="tabular">{(r.tokens_in ?? 0) + (r.tokens_out ?? 0)}</span> },
            { label: <span className="tabular">{r.duration_ms}ms</span> },
            { label: <ListTime time={r.ran_at} quiet className="text-text-muted" /> },
          ],
        }))}
      />
      {/* The op has no cursor: a full read may leave older runs out, and nothing reaches them. */}
      {rows.length >= CONSOLIDATION_RUNS_LIMIT && (
        <p className="mt-2 text-xs text-text-muted">{words.newestRuns(CONSOLIDATION_RUNS_LIMIT)}</p>
      )}
    </>
  );
}

// A map, so a status that happens to name an object member has no state.
const RUN_STATE = new Map<string, BadgeState>([
  ["written", "success"],
  ["failed", "danger"],
  ["skipped", "warning"],
]);

/** What the server answers as the id of a run that wrote no summary. */
const NO_MEMORY_ID = "00000000-0000-0000-0000-000000000000";

/** How many merged keys a run's details list before they say how many more there are. */
const KEYS_SHOWN = 10;

/**
 * A run's output key, why it failed or was skipped on one line and, behind "Details", what
 * the list answered about it: the whole reason, the memories it merged or left, the memory
 * it wrote and the model that merged. The reason sits in this cell, the table's one
 * column without a fixed width: beside the docked assistant the fixed columns leave no
 * width to give the Status column. The read of a pressed "Open memory" and its line are
 * the table's, so one read is in flight for all rows; this holds only whether it is open.
 */
function RunDetails({
  run,
  unopened,
  onOpenMemory,
}: {
  run: ConsolidationRunRow;
  /** Why this run's summary did not open, when it was the one pressed last. */
  unopened: string | null;
  onOpenMemory: (run: ConsolidationRunRow) => void;
}) {
  const [open, setOpen] = useState(false);
  // A field a malformed body lacks reads as empty.
  const reason = str(run.failure_reason) ?? "";
  const keys = Array.isArray(run.source_memory_keys) ? run.source_memory_keys : [];
  const wrote = str(run.output_memory_id) ?? "";
  const wroteId = wrote === NO_MEMORY_ID ? "" : wrote;
  const model = str(run.llm_model) ?? "";
  const hasDetails = !!reason || keys.length > 0 || !!wroteId || !!model;
  const rest = keys.length - KEYS_SHOWN;

  return (
    <div className="min-w-0">
      <div className="break-all font-mono text-xs">{run.output_memory_key || "—"}</div>
      {/* A cut line is a tab stop whose tooltip holds the whole reason. `w-0 min-w-full`
          takes the width the cell has and asks for none of its own. */}
      {reason && (
        <TextClamp
          text={reason}
          lines={1}
          max={200}
          reach="tooltip"
          className={`mt-1 w-0 min-w-full text-xs ${run.status === "failed" ? "text-danger" : "text-text-muted"}`}
        />
      )}
      {hasDetails && (
        <Button
          type="empty"
          htmlType="button"
          iconLeft={open ? "chevron-down" : "chevron-right"}
          onClick={() => setOpen((v) => !v)}
          aria-expanded={open}
        >
          {words.DETAILS}
        </Button>
      )}
      {hasDetails && open && (
        <div className="mt-2 max-w-full p-2 text-xs text-text-muted bg-surface-2 rounded overflow-x-auto leading-relaxed">
          <MetaList>
            {reason && (
              <MetaRow label={words.WHY} className="whitespace-pre-wrap">
                {reason}
              </MetaRow>
            )}
            {keys.length > 0 && (
              // Only a run that wrote its summary merged them.
              <MetaRow label={run.status === "written" ? words.MERGED_MEMORIES : words.NOT_MERGED}>
                <ul className="m-0 list-none p-0">
                  {keys.slice(0, KEYS_SHOWN).map((key, i) => (
                    // Keyed by position: one key merged from two sessions is listed twice.
                    <li key={i} className="break-all font-mono">
                      {key}
                    </li>
                  ))}
                </ul>
                {rest > 0 && <div>{words.andMore(rest)}</div>}
              </MetaRow>
            )}
            {wroteId && (
              <MetaRow label={words.WROTE}>
                <span className="mr-2 break-all font-mono">{wroteId}</span>
                <Link
                  component="button"
                  type="button"
                  size="sm"
                  aria-label={words.openMemoryNamed(run.output_memory_key)}
                  onClick={() => onOpenMemory(run)}
                >
                  {words.OPEN_MEMORY}
                </Link>
              </MetaRow>
            )}
            {model && (
              <MetaRow label={words.MODEL} mono>
                {model}
              </MetaRow>
            )}
          </MetaList>
          {unopened !== null && (
            <div role="status" className="mt-1">
              {unopened}
            </div>
          )}
        </div>
      )}
    </div>
  );
}

// Per-namespace approve/reject ratio for the learnings queue.
function ExtractionQualityPanel() {
  const identity = useStore((s) => s.identity);
  const [rows, setRows] = useState<ExtractionQualityRow[] | null>(null);
  const [error, setError] = useState<unknown>(null);
  // Refresh re-runs the effect, so a refresh superseded by an org switch is aborted and its
  // answer dropped like any other stale read.
  const [refreshKey, setRefreshKey] = useState(0);
  // Refresh keeps the figures on screen, marked busy, until the read answers.
  const [refreshing, setRefreshing] = useState(false);

  useAbortableEffect(
    (signal, live) => {
      if (!identity) return;
      setError(null);
      setRefreshing(true);
      getExtractionQuality({ org: identity.org }, { signal })
        .then((r) => {
          if (live()) setRows(r.rows || []);
        })
        .catch((e: unknown) => {
          if (live()) setError(e);
        })
        .finally(() => {
          if (live()) setRefreshing(false);
        });
    },
    [identity?.org, refreshKey],
  );

  if (!identity) return null;
  if (error) {
    return (
      <ListState kind="error" things="extraction quality" error={error} onRetry={() => setRefreshKey((k) => k + 1)} />
    );
  }
  if (rows === null) {
    return (
      <LoadingSkeleton label="Loading extraction quality">
        <div className="space-y-2">
          <Skeleton className="h-10" />
          <Skeleton className="h-10" />
        </div>
      </LoadingSkeleton>
    );
  }
  if (rows.length === 0) {
    return (
      <ListState
        kind="empty"
        icon="sparkle"
        title="No extraction activity yet"
        description="Nothing has been extracted from saved conversations yet. Once it starts, this panel shows how many candidates were proposed, approved and rejected, so you can tune extraction for signal."
        details={<>Candidates land in the review queue and the approve / reject counts are tracked here.</>}
      />
    );
  }

  const totalPending = rows.reduce((a, r) => a + r.pending, 0);
  const totalPromoted = rows.reduce((a, r) => a + r.promoted, 0);
  const totalRejected = rows.reduce((a, r) => a + r.rejected, 0);
  const totalDecided = totalPromoted + totalRejected;
  const orgRatio = totalDecided > 0 ? totalPromoted / totalDecided : 0;

  return (
    <div className="space-y-4" aria-busy={refreshing || undefined}>
      <div className="grid grid-cols-4 gap-3">
        <Stat label="Pending" value={totalPending} hint="awaiting review" />
        <Stat label="Promoted" value={totalPromoted} hint="approved → memory" />
        <Stat label="Rejected" value={totalRejected} hint="dropped on review" />
        <Stat
          label="Approve ratio"
          value={totalDecided > 0 ? (orgRatio * 100).toFixed(0) + "%" : "—"}
          hint={totalDecided < 10 ? `${totalDecided}/10 decisions for signal` : orgRatio < 0.3 ? "low" : "healthy"}
          error={totalDecided >= 10 && orgRatio < 0.3}
        />
      </div>
      <div className="flex items-center justify-between">
        <div className="text-xs text-text-muted">By namespace, org={identity.org}</div>
        <BusyButton
          type="secondary"
          htmlType="button"
          iconLeft="refresh"
          onClick={() => setRefreshKey((k) => k + 1)}
          busy={refreshing}
        >
          Refresh
        </BusyButton>
      </div>
      <Table
        size="sm"
        headers={[
          { label: "Namespace" },
          { label: "Pending", width: "100px" },
          { label: "Promoted", width: "100px" },
          { label: "Rejected", width: "100px" },
          { label: "Approve", width: "100px" },
        ]}
        rows={rows.map((r) => {
          const decided = r.promoted + r.rejected;
          const low = decided >= 10 && r.approve_ratio < 0.3;
          return {
            id: r.namespace,
            items: [
              { label: <span className="font-mono text-xs">{r.namespace}</span> },
              { label: <span className="tabular">{r.pending}</span> },
              { label: <span className="tabular">{r.promoted}</span> },
              { label: <span className="tabular">{r.rejected}</span> },
              {
                label: (
                  <span className={`tabular ${low ? "text-warn" : ""}`}>
                    {decided > 0 ? (r.approve_ratio * 100).toFixed(0) + "%" : "—"}
                  </span>
                ),
              },
            ],
          };
        })}
      />
    </div>
  );
}
