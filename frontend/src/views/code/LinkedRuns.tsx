// The runs linked to a pull request or to lines of code, as the review brief drawer, a Catch
// up row and the Why panel list them. A run in a namespace the viewer reads shows what it
// set out to do and what it did; a presence-only run shows its presence fields alone, and
// whom to ask, whatever else its answer happens to carry.
import { Badge, type BadgeState } from "@clickhouse/click-ui/Badge";
import { Link } from "@clickhouse/click-ui/Link";
import type { LinkedRun } from "../../api";
import { ChecksLine, DetailsHidden, NoReadableRun, RequirementList } from "../../components/RunBits";
import { ListTime } from "../../components/ui";
import { openRun } from "../../lib/runLinks";
import { goalText, linkSourceWords, OPEN_DECISION, whoName, whoOf } from "../../lib/runWords";
import { useStore } from "../../lib/state";

const OUTCOME: Record<string, { text: string; tone: BadgeState }> = {
  active: { text: "Active", tone: "info" },
  // A run its client closed as done, which says nothing of whether it succeeded.
  completed: { text: "Ended", tone: "neutral" },
  failed: { text: "Failed", tone: "danger" },
  cancelled: { text: "Cancelled", tone: "neutral" },
};

export const OPEN_RUN = "Open run";

function Outcome({ outcome }: { outcome: string }) {
  const o = OUTCOME[outcome];
  if (!o) return outcome ? <Badge size="sm" text={outcome} state="neutral" /> : null;
  return <Badge size="sm" text={o.text} state={o.tone} />;
}

/** Who started the run, its client and how it ended: the line every run opens with. */
function Head({ run }: { run: LinkedRun }) {
  const how = run.presence_only ? "" : linkSourceWords(run.link_source);
  return (
    <>
      <span>{whoName(whoOf(run.started_by, false))}</span>
      {run.client && <Badge size="sm" text={run.client} state="neutral" />}
      <Outcome outcome={run.outcome} />
      <ListTime time={run.started_at} />
      {how && <span className="text-text-muted">{how}</span>}
    </>
  );
}

function OpenRunLink({ run, className }: { run: LinkedRun; className?: string }) {
  return (
    <Link
      component="button"
      type="button"
      size="sm"
      className={className}
      onClick={() => openRun(run.namespace, run.run_id)}
    >
      {OPEN_RUN}
    </Link>
  );
}

/** One run in full: what it set out to do, what it did, what it decided and how its checks
 *  and requirements stand. */
function FullRun({ run }: { run: LinkedRun }) {
  const inspect = useStore((s) => s.inspect);
  const goal = goalText(run.goal);
  const done = run.summary?.done ?? "";
  return (
    <li className="space-y-1 text-sm">
      <div className="flex flex-wrap items-center gap-x-2 gap-y-1 text-xs">
        <Head run={run} />
        <OpenRunLink run={run} />
      </div>
      {goal && <p className="m-0 break-words">{goal}</p>}
      {done && <p className="m-0 whitespace-pre-wrap break-words text-text-muted">{done}</p>}
      {(run.decisions ?? []).length > 0 && (
        <ul className="m-0 list-none space-y-0.5 p-0 text-xs">
          {(run.decisions ?? []).map((d) => (
            <li key={d.memory_key} className="flex flex-wrap items-center gap-2">
              <span className="break-words">{d.outcome}</span>
              <Link
                component="button"
                type="button"
                size="sm"
                onClick={() => inspect(d.memory_key, { agent: "*", namespace: d.namespace || run.namespace })}
              >
                {OPEN_DECISION}
              </Link>
            </li>
          ))}
        </ul>
      )}
      {run.checks && run.checks.length > 0 && (
        <div className="text-xs">
          <ChecksLine checks={run.checks} />
        </div>
      )}
      {run.requirements && <RequirementList requirements={run.requirements} showText />}
    </li>
  );
}

/** A run the viewer sees the presence of only: its presence fields, then whom to ask. No
 *  other field is read, so nothing but presence can show. */
function PresenceRun({ run }: { run: LinkedRun }) {
  return (
    <li className="space-y-1 text-sm">
      <div className="flex flex-wrap items-center gap-x-2 gap-y-1 text-xs">
        <Head run={run} />
      </div>
      {run.checks && run.checks.length > 0 && (
        <div className="text-xs">
          <ChecksLine checks={run.checks} />
        </div>
      )}
      {run.requirements && <RequirementList requirements={run.requirements} showText={false} />}
      <DetailsHidden actor={run.started_by} namespace={run.namespace} />
    </li>
  );
}

/** One line a run, under a Catch up row: its controls sit above the row's open button. */
function CompactRun({ run }: { run: LinkedRun }) {
  const goal = run.presence_only ? "" : goalText(run.goal);
  return (
    <li className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1 text-xs">
      <Head run={run} />
      {goal && <span className="min-w-0 truncate">{goal}</span>}
      {run.presence_only ? (
        // Its link to the Sharing page takes its own clicks, above the row's open button.
        <div className="list-row-control">
          <DetailsHidden actor={run.started_by} namespace={run.namespace} />
        </div>
      ) : (
        <OpenRunLink run={run} className="list-row-control" />
      )}
    </li>
  );
}

/** The runs linked to a pull request or to lines. No list (`undefined`, a server a release
 *  behind) draws nothing; an empty list says no run the viewer can read is linked, the same
 *  words whether none exists or none is visible. */
export function LinkedRuns({ runs, compact = false }: { runs: readonly LinkedRun[] | undefined; compact?: boolean }) {
  if (runs === undefined) return null;
  if (runs.length === 0) {
    // Under a Catch up row, its link to the Sharing page takes its own clicks.
    return compact ? (
      <div className="list-row-control">
        <NoReadableRun />
      </div>
    ) : (
      <NoReadableRun />
    );
  }
  return (
    <ul className={`m-0 list-none p-0 ${compact ? "space-y-0.5" : "space-y-3"}`}>
      {runs.map((run) => {
        const key = `${run.namespace}\n${run.run_id}\n${run.pr_number ?? 0}`;
        if (compact) return <CompactRun key={key} run={run} />;
        return run.presence_only ? <PresenceRun key={key} run={run} /> : <FullRun key={key} run={run} />;
      })}
    </ul>
  );
}
