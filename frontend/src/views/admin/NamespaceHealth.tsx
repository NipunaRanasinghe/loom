import { useState } from "react";
import { Badge, type BadgeState } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { Select } from "@clickhouse/click-ui/Select";
import { Table } from "@clickhouse/click-ui/Table";
import {
  EXTRACTION_LIMIT,
  dismissUserCorrection,
  getCalibration,
  getExtractionBatches,
  getMemoryHealth,
  listUserCorrections,
  type Calibration,
  type ExtractionBatches,
  type MemoryHealth,
  type UserCorrectionEvent,
  type UserCorrectionRate,
} from "../../api/maintenance";
import { useIdentity, useStore } from "../../lib/state";
import { useAbortableEffect } from "../../lib/hooks";
import { callReason } from "../../lib/callReason";
import { useNamespaceRoleRead } from "../../lib/namespaceRole";
import { toast, toastError } from "../../components/Toast";
import { Unavailable } from "../../components/ui/Unavailable";
import { AgentBadge } from "../../components/AgentBadge";
import { ListState } from "../../components/ui/ListState";
import { batchStatus } from "../../lib/maintenanceWords";
import { Loading, MetaList, MetaRow, Panel, SectionHeading, Stat, TextClamp } from "../../components/ui";
import { ListTime } from "../../components/ui/ListTime";

// What each calibration tier is, for the caption over the gates.
const CALIBRATION_FROM: Record<string, string> = {
  namespace: "this namespace's calibration",
  cluster: "the cluster's calibration",
  scalar: "the default settings",
};

// The windows the memory report is read over, in days.
const WINDOW_DAYS = [7, 30, 90, 365];

type Read<T> = { value: T } | { error: unknown } | null;

/** One read per section, so a failed one leaves the others on screen. */
function useRead<T>(read: (signal: AbortSignal) => Promise<T>, deps: unknown[]): [Read<T>, () => void] {
  const [state, setState] = useState<Read<T>>(null);
  const [reload, setReload] = useState(0);
  useAbortableEffect(
    (signal, live) => {
      setState(null);
      read(signal)
        .then((value) => live() && setState({ value }))
        .catch((error) => live() && setState({ error }));
    },
    [...deps, reload],
  );
  return [state, () => setReload((n) => n + 1)];
}

/**
 * One namespace's own health: how much of what it stores is recalled within the window
 * picked above the report (memory.health), its weekly user-correction rate (from the same
 * read) and the caller's own corrections (memory.user_corrections.list), the similarity
 * gates its searches run under (calibration.get), and its newest extraction batches
 * (memory.extraction_status).
 */
export function NamespaceHealthPanel() {
  const identity = useIdentity();
  const deps = [identity.org, identity.namespace];
  const [windowDays, setWindowDays] = useState(30);
  const [health, rereadHealth] = useRead(
    (signal) => getMemoryHealth(identity, { silentAfterDays: windowDays, signal }),
    [...deps, windowDays],
  );
  const [calibration, rereadCalibration] = useRead((signal) => getCalibration(identity, { signal }), deps);
  const [batches, rereadBatches] = useRead((signal) => getExtractionBatches(identity, { signal }), deps);
  const [corrections, rereadCorrections] = useRead((signal) => listUserCorrections(identity, { signal }), deps);

  return (
    <div className="space-y-6">
      {/* The select sits outside the report's states: it stays usable while a read runs
          and after one failed. */}
      <div className="space-y-3">
        <Select
          label="Window"
          orientation="horizontal"
          value={String(windowDays)}
          onSelect={(value) => setWindowDays(Number(value))}
          className="w-56"
        >
          {WINDOW_DAYS.map((days) => (
            <Select.Item key={days} value={String(days)}>
              {days} days
            </Select.Item>
          ))}
        </Select>
        {section(health, "memory report", rereadHealth, (h) => (
          <MemoryReport health={h} />
        ))}
      </div>
      {health && "value" in health && <CorrectionRate rate={health.value.user_corrections ?? null} />}
      {section(corrections, "user corrections", rereadCorrections, (c) => (
        <YourCorrections events={c.events} reread={rereadCorrections} />
      ))}
      {section(calibration, "search gates", rereadCalibration, (c) => (
        <SearchGates calibration={c} />
      ))}
      {section(batches, "extraction batches", rereadBatches, (b) => (
        <Extractions batches={b} />
      ))}
    </div>
  );
}

function section<T>(read: Read<T>, things: string, retry: () => void, show: (value: T) => React.ReactNode) {
  if (read === null) return <Loading label={`Loading ${things}`} />;
  if ("error" in read) return <ListState kind="error" things={things} error={read.error} onRetry={retry} />;
  return show(read.value);
}

function MemoryReport({ health }: { health: MemoryHealth }) {
  // A share of the live rows, not of the silent ones; an empty namespace has none to divide by.
  const olderShare = health.live > 0 ? Math.round((health.silent_older / health.live) * 100) : 0;
  return (
    <div className="grid grid-cols-2 md:grid-cols-3 xl:grid-cols-5 gap-3">
      <Stat label="Live memories" value={health.live.toLocaleString()} />
      <Stat label="Ever recalled" value={health.recalled_ever.toLocaleString()} />
      <Stat
        label="Silent"
        value={`${Math.round(health.silent_share * 100)}%`}
        hint={`not recalled in ${health.silent_after_days} days`}
      />
      <Stat
        label="Silent the whole window"
        value={health.silent_older.toLocaleString()}
        hint={`${olderShare}% of live · older than ${health.silent_after_days} days and not recalled in them`}
      />
      <Stat label="Expiring in 7 days" value={health.staleness.expiring_7d.toLocaleString()} />
      <NativeShare health={health} />
    </div>
  );
}

/** The share of the coding agents' saves that went to the client's native memory rather
 *  than to Loom, over the sessions that counted both. */
function NativeShare({ health }: { health: MemoryHealth }) {
  const counted = health.store_writes;
  const share = counted?.native_share;
  return (
    <Stat
      label="Share of agent saves to Claude Code auto memory or Codex memories"
      value={share == null ? "no data" : `${Math.round(share * 100)}%`}
      hint={
        counted
          ? `${counted.sessions.toLocaleString()} coding ${counted.sessions === 1 ? "session" : "sessions"}`
          : undefined
      }
    />
  );
}

const NO_DATA = "no data";

/** The namespace's corrections per user turn and per captured session, newest week first;
 *  "no data" for a week with no turn examined, and in place of the table when the series
 *  was not read. */
function CorrectionRate({ rate }: { rate: UserCorrectionRate | null }) {
  return (
    <section>
      <SectionHeading
        label="User corrections"
        level={3}
        caption="Per 100 user turns and per captured session, by ISO week; totals only."
      />
      {rate === null ? (
        <p className="text-sm text-text-muted">{NO_DATA}</p>
      ) : (
        <Table
          aria-label={`User corrections by ISO week (last ${rate.weeks.length})`}
          size="sm"
          headers={[
            { label: "Week" },
            { label: "Corrections" },
            { label: "User turns" },
            { label: "Sessions" },
            { label: "Per 100 turns" },
            { label: "Per session" },
          ]}
          rows={[...rate.weeks].reverse().map((w) => ({
            id: w.week,
            items: [
              { label: w.week },
              { label: <span className="tabular">{w.corrections}</span> },
              { label: <span className="tabular">{w.turns}</span> },
              { label: <span className="tabular">{w.sessions}</span> },
              { label: w.per_100_turns === null ? NO_DATA : <span className="tabular">{w.per_100_turns}</span> },
              { label: w.per_session === null ? NO_DATA : <span className="tabular">{w.per_session}</span> },
            ],
          }))}
        />
      )}
    </section>
  );
}

/** The caller's own corrections, newest first, each with Dismiss for a writer: a dismissed
 *  one no longer marks its memory, counts toward an offer or counts in the rate. */
function YourCorrections({ events, reread }: { events: UserCorrectionEvent[]; reread: () => void }) {
  const identity = useIdentity();
  const whoami = useStore((s) => s.whoami);
  const roleRead = useNamespaceRoleRead(identity.namespace);
  const reason = callReason("memory.user_corrections.dismiss", roleRead, whoami, identity.namespace);
  const [busy, setBusy] = useState<string | null>(null);
  const dismiss = async (event: UserCorrectionEvent) => {
    setBusy(event.event_id);
    try {
      const answer = await dismissUserCorrection(identity, event.event_id);
      toast(answer.dismissed ? "Dismissed." : "Already gone: nothing was dismissed.");
      reread();
    } catch (e) {
      toastError("Could not dismiss the correction", e);
    } finally {
      setBusy(null);
    }
  };
  return (
    <section>
      <SectionHeading
        label="Your corrections"
        level={3}
        caption="The turns where you corrected your coding agent, as session captures recorded them."
      />
      {events.length === 0 ? (
        <p className="text-sm text-text-muted">No correction of yours was recorded here.</p>
      ) : (
        <Table
          aria-label="Your corrections"
          size="sm"
          headers={[
            { label: "Day", width: "110px" },
            { label: "What was wrong" },
            { label: "What to do instead" },
            { label: "Memory" },
            { label: <span className="sr-only">Actions</span>, width: "110px" },
          ]}
          rows={events.map((e) => ({
            id: e.event_id,
            items: [
              { label: e.observed_at.slice(0, 10) },
              { label: e.claim },
              { label: e.instruction },
              { label: e.memory_key ? <span className="font-mono text-xs">{e.memory_key}</span> : "—" },
              {
                label: e.dismissed ? (
                  "Dismissed"
                ) : (
                  <Unavailable reason={reason}>
                    <Button type="secondary" htmlType="button" disabled={busy !== null} onClick={() => void dismiss(e)}>
                      Dismiss
                    </Button>
                  </Unavailable>
                ),
              },
            ],
          }))}
        />
      )}
    </section>
  );
}

function SearchGates({ calibration }: { calibration: Calibration }) {
  const from = CALIBRATION_FROM[calibration.source] ?? `the ${calibration.source} calibration`;
  return (
    <Panel>
      <SectionHeading label="Search gates" level={3} caption={`From ${from}.`} />
      <MetaList className="mt-2">
        <MetaRow label="Embedder" mono>
          {calibration.embedder_model || "—"}
        </MetaRow>
        <MetaRow label="Noise floor">{calibration.noise_floor.toFixed(3)}</MetaRow>
        <MetaRow label="Abstain below">{calibration.abstain_threshold.toFixed(3)}</MetaRow>
        <MetaRow label="Conflict above">{calibration.conflict_threshold.toFixed(3)}</MetaRow>
        <MetaRow label="Duplicate above">{calibration.duplicate_threshold.toFixed(3)}</MetaRow>
      </MetaList>
    </Panel>
  );
}

function Extractions({ batches }: { batches: ExtractionBatches }) {
  return (
    <section>
      <SectionHeading
        label="Recent extractions"
        level={3}
        caption={`${batchCount(batches.batches.length)}: ${batches.pending} waiting, ${batches.failed} failed`}
      />
      {batches.batches.length === 0 ? (
        <p className="text-sm text-text-muted">No transcript was queued for extraction.</p>
      ) : (
        <Table
          aria-label="Recent extractions"
          size="sm"
          headers={[
            { label: "Agent" },
            { label: "Status", width: BATCH_STATUS_WIDTH },
            { label: "Messages", width: "100px" },
            { label: "Written", width: "90px" },
            { label: "Queued", width: "110px" },
          ]}
          rows={batches.batches.map((b) => ({
            id: b.queue_id,
            items: [
              { label: <AgentBadge agent={b.agent} /> },
              {
                label: (
                  <div className="min-w-0">
                    <Badge
                      text={batchStatus(b.status, b.attempts)}
                      state={BATCH_STATE.get(b.status) ?? "neutral"}
                      size="sm"
                    />
                    {/* Why the last attempt did not finish, or what holds the batch. A cut line
                        is a tab stop whose tooltip holds all of it; `w-0 min-w-full` takes the
                        width the cell has and asks for none of its own. */}
                    {b.last_error && (
                      <TextClamp
                        text={b.last_error}
                        lines={1}
                        max={200}
                        reach="tooltip"
                        className={`mt-1 w-0 min-w-full text-xs ${b.status === "failed" ? "text-danger" : "text-text-muted"}`}
                      />
                    )}
                  </div>
                ),
                overflowMode: "wrap",
              },
              { label: <span className="tabular">{b.message_count}</span> },
              { label: <span className="tabular">{b.written}</span> },
              { label: b.enqueued_at ? <ListTime time={b.enqueued_at} quiet /> : "—" },
            ],
          }))}
        />
      )}
    </section>
  );
}

// A map, so a status that happens to name an object member has no state.
const BATCH_STATE = new Map<string, BadgeState>([
  ["failed", "danger"],
  ["done", "success"],
  ["held", "warning"],
]);

// The Status column: the widest that leaves the Agent column room for an agent's badge
// where the page is narrowest, beside the docked assistant. The other three fixed columns
// take 300 px of the 564 px the table has there.
const BATCH_STATUS_WIDTH = "150px";

function batchCount(n: number): string {
  if (n === EXTRACTION_LIMIT) return `The newest ${n}`;
  return n === 1 ? "1 batch" : `${n} batches`;
}
