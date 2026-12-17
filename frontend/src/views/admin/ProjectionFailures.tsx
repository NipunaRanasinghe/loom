import { useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { Icon } from "@clickhouse/click-ui/Icon";
import { Table } from "@clickhouse/click-ui/Table";
import {
  FAILURE_LIST_LIMIT,
  listProjectionFailures,
  resolveProjectionFailures,
  retryProjectionFailures,
  type ProjectionFailure,
  type ProjectionRetry,
} from "../../api/maintenance";
import { useIdentity } from "../../lib/state";
import { useAbortableEffect } from "../../lib/hooks";
import { toast, toastError } from "../../components/Toast";
import { ListState } from "../../components/ui/ListState";
import { ListTime } from "../../components/ui/ListTime";
import { ListToolbar } from "../../components/ui/ListToolbar";
import { TableSkeleton } from "../../components/Skeleton";
import { ScopeBadge } from "../../components/ScopeBadge";

/**
 * Projection failures: derived rows (an embedding, a graph edge, a summary) a write
 * could not produce, in this namespace or, with none picked, in every namespace of the org
 * the token reads (the scope is badged, and each row names its namespace). Retry runs the
 * newest of them again (`RETRY_LIMIT` a call); Dismiss marks one resolved without retrying
 * it. With none open it is one line that says so. The ops are ORG_ADMIN.
 */
export function ProjectionFailuresPanel() {
  const identity = useIdentity();
  const [rows, setRows] = useState<ProjectionFailure[] | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [reload, setReload] = useState(0);
  const [busy, setBusy] = useState(false);
  const refresh = () => setReload((n) => n + 1);
  const orgWide = !identity.namespace;

  useAbortableEffect(
    (signal, live) => {
      setError(null);
      setRows(null);
      listProjectionFailures(identity, { signal })
        .then((r) => live() && setRows(r.rows))
        .catch((e) => live() && setError(e));
    },
    [identity.org, identity.namespace, reload],
  );

  const act = async (work: () => Promise<void>) => {
    setBusy(true);
    try {
      await work();
      refresh();
    } catch (e) {
      toastError("Projection failures", e);
    } finally {
      setBusy(false);
    }
  };
  const retry = () =>
    act(async () => {
      const r = await retryProjectionFailures(identity);
      const count = (keep: (x: ProjectionRetry) => boolean) => r.results.filter(keep).length;
      const fixed = count((x) => x.resolved);
      const failedAgain = count((x) => x.retried && !x.resolved && !x.abandoned);
      const outcomes: [number, string][] = [
        [fixed, "fixed"],
        [failedAgain, "failed again"],
        [count((x) => x.abandoned), "given up"],
        [count((x) => x.reason === "pending" || x.reason === "model_calls_held"), "waiting for a later pass"],
        [count((x) => x.reason === "unsupported_projection"), "with no retry"],
      ];
      const parts = outcomes.filter(([n]) => n > 0).map(([n, label]) => `${n} ${label}`);
      const tone = fixed ? "ok" : failedAgain ? "error" : "info";
      toast(`Tried ${r.results.length}: ${parts.join(", ") || "nothing changed"}`, tone);
    });
  const dismiss = (id: string) =>
    act(async () => {
      await resolveProjectionFailures(identity.org, [id]);
      toast("Dismissed", "ok");
    });

  const scope = orgWide && <ScopeBadge kind="org" value={identity.org} />;
  if (!error && rows?.length === 0)
    return (
      <div className="flex flex-wrap items-center gap-2 text-sm text-text-muted">
        {scope}
        <Icon name="check-in-circle" size="sm" color="var(--color-success)" aria-hidden="true" />
        <span>{`No write ${orgWide ? "in the org" : "here"} is waiting on a projection.`}</span>
      </div>
    );

  return (
    <>
      {scope && <div className="mb-3">{scope}</div>}
      <ListToolbar
        label="Projection failures"
        search={false}
        count={rows ? `${rows.length === FAILURE_LIST_LIMIT ? `${rows.length}+` : rows.length} open` : undefined}
      >
        <Button
          type="secondary"
          htmlType="button"
          iconLeft="refresh"
          disabled={busy || !rows?.length}
          onClick={() => void retry()}
        >
          {orgWide ? "Retry failures across the org" : "Retry failures"}
        </Button>
      </ListToolbar>
      {error ? (
        <ListState kind="error" things="projection failures" error={error} onRetry={refresh} />
      ) : (
        <Table
          aria-label="Projection failures"
          aria-busy={rows === null || undefined}
          noDataMessage={rows === null ? <TableSkeleton label="Loading projection failures" /> : undefined}
          size="sm"
          headers={[
            { label: "Projection", width: "140px" },
            ...(orgWide ? [{ label: "Namespace" }] : []),
            { label: "Memories" },
            { label: "Error" },
            { label: "When", width: "110px" },
            { label: <span className="sr-only">Actions</span>, width: "100px" },
          ]}
          rows={(rows ?? []).map((f) => ({
            id: f.failure_id,
            items: [
              { label: <span className="font-mono text-xs">{f.projection}</span> },
              ...(orgWide ? [{ label: <span className="font-mono text-xs">{f.namespace}</span> }] : []),
              {
                label: <span className="font-mono text-xs">{f.memory_keys.join(", ") || "—"}</span>,
                overflowMode: "wrap",
              },
              { label: <span className="text-xs">{f.error_message || f.error_type}</span>, overflowMode: "wrap" },
              { label: f.created_at ? <ListTime time={f.created_at} quiet /> : "—" },
              {
                label: (
                  <Button
                    type="empty"
                    htmlType="button"
                    disabled={busy}
                    aria-label={dismissLabel(f)}
                    onClick={() => void dismiss(f.failure_id)}
                  >
                    Dismiss
                  </Button>
                ),
              },
            ],
          }))}
        />
      )}
    </>
  );
}

/** Names the failure's first memory, else the write that made it; the short id tells two apart. */
function dismissLabel(f: ProjectionFailure): string {
  const subject = f.memory_keys[0] || f.source_operation || "a write";
  return `Dismiss the ${f.projection} failure of ${subject} (${f.failure_id.slice(0, 8)})`;
}
