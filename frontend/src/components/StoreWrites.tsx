import type { RunRow } from "../api";
import { Panel, SectionHeading, TipTarget } from "./ui";

/**
 * Which store a coding session saved to, as its run carries it (`metadata.store_writes`,
 * written by the Claude Code and Codex plugins at the session's end): the agent's saves to
 * Loom, its saves to the client's native memory, and the native files new or changed during
 * the session that no edit of its agent names. A count is null where the plugin could not
 * know it. The server shows them to the session's person and the namespace's admins only;
 * anyone else's run carries none.
 */
export interface StoreWrites {
  client: "claude-code" | "codex";
  loom: number | null;
  native: number | null;
  harness: number | null;
}

// The client's native memory: as a table cell names it, and in full.
const NATIVE: Record<StoreWrites["client"], { short: string; full: string }> = {
  "claude-code": { short: "auto memory", full: "Claude Code auto memory" },
  codex: { short: "Codex memories", full: "Codex memories" },
};

const count = (value: unknown): number | null =>
  typeof value === "number" && Number.isInteger(value) && value >= 0 ? value : null;

/** The run's counts; null when it carries none. */
export function storeWrites(run: Pick<RunRow, "metadata">): StoreWrites | null {
  const raw = run.metadata?.store_writes;
  if (!raw || typeof raw !== "object") return null;
  const sent = raw as Record<string, unknown>;
  if (sent.client !== "claude-code" && sent.client !== "codex") return null;
  return {
    client: sent.client,
    loom: count(sent.loom),
    native: count(sent.native),
    harness: count(sent.harness),
  };
}

/** The Wrote cell: the memories written under the run, then the agent's saves to native
 *  memory where it made any ("3 · auto memory 1"). */
export function WroteCell({ run, className }: { run: RunRow; className?: string }) {
  // run.list's list is the one the run's close stores: an active run's would read 0.
  if (run.status === "active")
    return (
      <span className={className}>
        <TipTarget tip="Counted when the run closes">—</TipTarget>
      </span>
    );
  const native = storeWrites(run);
  return (
    <span className={className}>
      {(run.memories_written ?? []).length}
      {native?.native ? (
        <span className="text-text-muted">
          {" · "}
          {NATIVE[native.client].short} {native.native}
        </span>
      ) : null}
    </span>
  );
}

/** The run's breakdown by store, for its replay; nothing for a run with no counts.
 *  `written` is the memories written under the run as the replay lists them (run.get
 *  reads them live, so a row written after the close is among them). */
export function StoreWritesSection({ run, written }: { run: RunRow; written: number }) {
  const counts = storeWrites(run);
  if (!counts) return null;
  const native = NATIVE[counts.client].full;
  const figures: [string, number | null][] = [
    ["Agent saves to Loom", counts.loom],
    [`Agent saves to ${native}`, counts.native],
    [`Written by the harness to ${native}`, counts.harness],
    ["Hook captures", written],
  ];
  return (
    <Panel tone="surface-2" header={<SectionHeading label="Where this run saved" />}>
      <dl className="grid grid-cols-2 sm:grid-cols-4 gap-3 text-sm m-0">
        {figures.map(([label, value]) => (
          <div key={label}>
            <dt className="text-xs text-text-muted">{label}</dt>
            <dd className="tabular-nums m-0">{value ?? <span className="text-text-muted">no data</span>}</dd>
          </div>
        ))}
      </dl>
    </Panel>
  );
}
