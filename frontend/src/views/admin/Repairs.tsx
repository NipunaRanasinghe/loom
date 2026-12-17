import { useRef, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { TextField } from "@clickhouse/click-ui/TextField";
import {
  type ChecksHeld,
  REEMBED_LIMIT,
  SWEEP_LIMIT,
  expireAdapterFacts,
  reembedMemories,
  restoreNamespace,
  rollbackNamespace,
  snapshotNamespace,
  sweepExpired,
} from "../../api/maintenance";
import { useIdentity } from "../../lib/state";
import { docsUrl } from "../../lib/docsLinks";
import { saveJson } from "../../lib/download";
import { listTimeTitle } from "../../lib/format";
import { confirmAction } from "../../components/ConfirmDialog";
import { countRestingOn, rollbackAdds } from "../../lib/upstream";
import { toast, toastError } from "../../components/Toast";
import { Alert, ExternalLink, Panel, SectionHeading, Unavailable } from "../../components/ui";
import { DateTimeField } from "../../flows/TaskDialogFrame";

/**
 * A namespace admin's repairs. Each one that can count first (the expiry sweep, a
 * rollback) shows what it would do and asks before it writes; the others ask first.
 * `unavailable` is why the caller's role cannot repair: every repair stays in view,
 * unavailable, with it.
 */
export function RepairsPanel({ unavailable = null }: { unavailable?: string | null }) {
  const identity = useIdentity();
  const [busy, setBusy] = useState(false);
  // Where the last re-embed run stopped, so the next one goes on below it, past any memory
  // the provider refused. The panel is mounted per org and namespace (its key in Health).
  const reembedFrom = useRef<string | null>(null);
  const [adapter, setAdapter] = useState("");
  const [asOf, setAsOf] = useState("");
  // What the last rollback preview said a required regression suite holds; null when none.
  const [held, setHeld] = useState<{ entries: ChecksHeld[]; total: number } | null>(null);
  const restoreInput = useRef<HTMLInputElement>(null);

  const run = async (work: () => Promise<void>) => {
    setBusy(true);
    try {
      await work();
    } catch (e) {
      toastError("Repair failed", e);
    } finally {
      setBusy(false);
    }
  };

  const sweep = () =>
    run(async () => {
      const preview = await sweepExpired(identity, true);
      const due = preview.tombstoned + preview.demoted + preview.anonymized;
      if (due === 0) {
        const locked = preview.locked_skipped;
        const atLeast = preview.scanned === SWEEP_LIMIT ? " or more" : "";
        return toast(
          locked ? `${locked}${atLeast} memories are past their expiry but locked.` : "No memory is past its expiry.",
          "info",
        );
      }
      if (
        !(await confirmAction({
          title: `Apply the expiry of ${due} memories in ${identity.namespace} now?`,
          confirmLabel: "Apply",
        }))
      )
        return;
      const r = await sweepExpired(identity, false);
      const done = r.tombstoned + r.demoted + r.anonymized;
      // The pass counts before it writes: a scan or insert failure wrote nothing; a mirror
      // failure means the memories expired but their search rows were not updated.
      if (r.failures.some((f) => !f.startsWith("mirror")))
        return toast(`The expiry did not land: ${r.failures.join("; ")}`, "error");
      if (r.failures.length)
        return toast(`Expired ${done}; the search index did not follow (${mirrorError(r.failures)})`, "error");
      // A full pass may have left more; one that expired nothing only met locked rows.
      const rest = r.scanned === SWEEP_LIMIT && done > 0 ? "; run it again for the rest" : "";
      toast(`Expired ${done}; ${r.locked_skipped} locked kept${rest}`, "ok");
    });

  const reembed = () =>
    run(async () => {
      const ok = await confirmAction({
        title: `Re-embed the memories in ${identity.namespace} with no vector of the current embedding model?`,
        message: `Up to ${REEMBED_LIMIT} memories a run.`,
        confirmLabel: "Re-embed",
      });
      if (!ok) return;
      const from = reembedFrom.current ?? undefined;
      reembedFrom.current = null; // a failed run, a refused cursor among them, starts over at the newest
      const r = await reembedMemories(identity, from);
      reembedFrom.current = r.next_cursor;
      if (!r.processed && !r.left_out && !r.next_cursor)
        return toast(
          from
            ? "This run reached the oldest memory; the next one starts again at the newest."
            : `No memory here needs re-embedding with ${r.target_model}.`,
          "info",
        );
      const refused = r.left_out ? `; left out ${r.left_out} that ${r.target_model} does not take` : "";
      const rest = r.next_cursor ? "; run it again for the rest" : "";
      toast(`Re-embedded ${r.processed} with ${r.target_model}${refused}${rest}`, r.left_out ? "info" : "ok");
    });

  const expire = () =>
    run(async () => {
      const name = adapter.trim();
      const ok = await confirmAction({
        title: `Remove the graph facts the ${name} extractor wrote in ${identity.namespace}?`,
        message: "The memories they came from stay.",
        confirmLabel: "Remove facts",
        danger: true,
      });
      if (!ok) return;
      const r = await expireAdapterFacts(identity, name);
      toast(`Removed ${r.expired_triples} facts and ${r.expired_triple_memories} memory links`, "ok");
      setAdapter("");
    });

  const rollback = () =>
    run(async () => {
      const at = new Date(asOf).toISOString();
      setHeld(null);
      const preview = await rollbackNamespace(identity, at, true);
      if (preview.reinstate + preview.remove === 0) return toast("Every memory already stands as it did then.", "info");
      // The apply would be refused whole: the panel says which memories, and asks nothing.
      const total = preview.held_total ?? 0;
      if (total > 0) return setHeld({ entries: preview.held ?? [], total });
      const more = preview.truncated ? " (the first 5,000 keys)" : "";
      // What rests on the rows it changes, counted over the preview's sample of them.
      const keys = (preview.sample ?? []).map((m) => m.memory_key);
      const resting = keys.length > 0 ? await countRestingOn(identity, keys) : null;
      const changed = preview.reinstate + preview.remove;
      const ok = await confirmAction({
        title: `Roll ${identity.namespace} back to ${asOf.replace("T", " ")}?`,
        message: `${preview.reinstate} memories go back to their version then and ${preview.remove} created since are deleted${more}.${
          resting ? ` ${rollbackAdds(resting.n, resting.atLeast || changed > keys.length)}` : ""
        }`,
        confirmLabel: "Roll back",
        danger: true,
      });
      if (!ok) return;
      const r = await rollbackNamespace(identity, at, false);
      const rest = r.truncated ? "; run it again for the rest" : "";
      toast(`Rolled back: ${r.reinstate} reinstated, ${r.remove} removed${rest}`, "ok");
    });

  const download = () =>
    run(async () => {
      saveJson(await snapshotNamespace(identity), `${identity.namespace}-snapshot.json`);
    });

  const restore = (file: File) =>
    run(async () => {
      const payload: unknown = JSON.parse(await file.text());
      const ok = await confirmAction({
        title: `Restore ${file.name} into ${identity.namespace}?`,
        message: restoreWarning(payload, identity),
        confirmLabel: "Restore",
        danger: true,
      });
      if (!ok) return;
      const r = await restoreNamespace(identity.org, identity.namespace, payload);
      if (!r.restored) return toast("This snapshot was already restored here", "info");
      const erased = r.counts.erased_skipped ? `, ${r.counts.erased_skipped} skipped as erased` : "";
      // `memories` is the file's count; the erased ones in it were not written.
      toast(`Restored ${r.counts.memories - r.counts.erased_skipped} memories${erased}`, "ok");
    });

  return (
    <div className="space-y-4">
      {unavailable && <p className="m-0 text-sm text-text-muted">{unavailable}</p>}
      <Panel>
        <SectionHeading label="Expiry and embeddings" level={3} />
        <div className="mt-2 flex flex-wrap gap-2">
          <Unavailable reason={unavailable}>
            <Button type="secondary" htmlType="button" disabled={busy} onClick={() => void sweep()}>
              Apply expiries now
            </Button>
          </Unavailable>
          <Unavailable reason={unavailable}>
            <Button type="secondary" htmlType="button" disabled={busy} onClick={() => void reembed()}>
              Re-embed stale vectors
            </Button>
          </Unavailable>
        </div>
      </Panel>
      <Panel>
        <SectionHeading
          label="Remove an extractor's facts"
          level={3}
          caption="For an extractor that wrote wrong graph facts; the memories stay."
        />
        <div className="mt-2 flex flex-wrap items-end gap-2">
          <TextField
            id="repair-adapter"
            label="Extractor"
            value={adapter}
            onChange={setAdapter}
            disabled={!!unavailable}
          />
          <Unavailable reason={unavailable}>
            <Button
              type="danger"
              htmlType="button"
              disabled={!unavailable && (busy || !adapter.trim())}
              onClick={() => void expire()}
            >
              Remove facts
            </Button>
          </Unavailable>
        </div>
      </Panel>
      <Panel>
        <SectionHeading label="Roll back" level={3} caption="Every memory back to how it stood at a time." />
        <div className="mt-2 flex flex-wrap items-end gap-2">
          <DateTimeField
            id="repair-as-of"
            label="As of"
            value={asOf}
            onChange={(v) => {
              setAsOf(v);
              setHeld(null);
            }}
            disabled={!!unavailable}
          />
          <Unavailable reason={unavailable}>
            <Button
              type="danger"
              htmlType="button"
              disabled={!unavailable && (busy || !asOf)}
              onClick={() => void rollback()}
            >
              Roll back
            </Button>
          </Unavailable>
        </div>
        {held && (
          <Alert
            role="alert"
            state="danger"
            className="mt-3"
            text={
              <div className="space-y-1">
                <p className="m-0">
                  Not rolled back: a required regression suite holds {held.total} of these memories. Have the suite's
                  runner record passing results for each content hash, or turn the requirement off on the suite's page,
                  then roll back again.
                </p>
                <div>
                  <ExternalLink href={docsUrl("features/regression-suites.md", "record-results-from-a-runner")}>
                    How a runner records results
                  </ExternalLink>
                </div>
                <ul className="m-0 list-none space-y-0.5 p-0">
                  {held.entries.map((h, i) => (
                    // Keyed by position: two entries can be alike, and the list is replaced whole.
                    <li key={i} className="break-all">
                      {heldLine(h)}
                    </li>
                  ))}
                  {held.total > held.entries.length && <li>and {held.total - held.entries.length} more</li>}
                </ul>
              </div>
            }
          />
        )}
      </Panel>
      <Panel>
        <SectionHeading label="Snapshot" level={3} caption="The namespace's memories, types and grants as one file." />
        <div className="mt-2 flex flex-wrap gap-2">
          <Unavailable reason={unavailable}>
            <Button
              type="secondary"
              htmlType="button"
              iconLeft="download"
              disabled={busy}
              onClick={() => void download()}
            >
              Download snapshot
            </Button>
          </Unavailable>
          <Unavailable reason={unavailable}>
            <Button
              type="secondary"
              htmlType="button"
              iconLeft="upload"
              disabled={busy}
              onClick={() => restoreInput.current?.click()}
            >
              Restore a snapshot
            </Button>
          </Unavailable>
          <input
            ref={restoreInput}
            type="file"
            accept="application/json,.json"
            className="hidden"
            aria-label="Snapshot file"
            onChange={(e) => {
              const file = e.target.files?.[0];
              e.target.value = "";
              if (file) void restore(file);
            }}
          />
        </div>
      </Panel>
    </div>
  );
}

/** What a restore of `payload` does here: a snapshot of another namespace (or another
 *  org's) adds its memories and its members' grants; one of this namespace puts it back as
 *  it was. */
function restoreWarning(payload: unknown, here: { org: string; namespace: string }): string {
  const p = (typeof payload === "object" && payload !== null ? payload : {}) as {
    org?: string;
    source_namespace?: string;
    created_at?: string;
    memory_count?: number;
  };
  const when = listTimeTitle(p.created_at) || "at an unknown time";
  const taken = `It holds ${p.memory_count ?? "an unknown number of"} memories, taken ${when}.`;
  const otherOrg = !!p.org && p.org !== here.org;
  if (otherOrg || (p.source_namespace && p.source_namespace !== here.namespace)) {
    const name = [otherOrg ? p.org : "", p.source_namespace ?? ""].filter(Boolean).join("/");
    return `${taken} It is a snapshot of ${name}: its memories are written here, and its members get the grants they had there.`;
  }
  return `${taken} Its memories replace their current versions here, deleted ones come back, and its grants are active again, including any revoked since.`;
}

/** One held memory: its key, the suite and revision that hold it, the state of its checks
 *  when the caller may read it, and the hash to record results under when it is served. */
function heldLine(h: ChecksHeld): string {
  const state = h.state ? `, ${h.state}` : "";
  const hash = h.content_sha256 ? `, content hash ${h.content_sha256}` : "";
  return `${h.memory_key}: suite ${h.suite}, revision ${h.revision}${state}${hash}`;
}

/** A mirror failure reads `mirror:<n> keys: <ErrorType>`; the toast shows the type. */
function mirrorError(failures: string[]): string {
  return failures.join(", ").replace(/^mirror:\d+ keys: /, "");
}
