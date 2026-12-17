/**
 * The Library's living-documents pieces: the Possibly stale and Assigned to me filters, what
 * was checked above the stale list with the group confirm of the sections whose code came
 * back, the filters' empty views, and each listed document's stewardship state.
 */
import { lazy, Suspense, useCallback, useEffect, useRef, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { Link } from "@clickhouse/click-ui/Link";
import type { CheckStateOut, KnowledgeEntry } from "../api";
import { listStewardship } from "../api/stewardship";
import { CheckStateLine } from "../components/docs/CheckStateLine";
import { type GroupItem, GroupConfirmDialog, writableItems } from "../components/docs/GroupConfirmDialog";
import { useEnableDocuments } from "../components/docs/turnOnDocuments";
import { Chip, Unavailable } from "../components/ui";
import { inTurn } from "../lib/inTurn";
import { docsText, shortCommit } from "../lib/docsText";
import { PLACES_AT_ONCE } from "../lib/libraryAcross";
import { notSupportedLine } from "../lib/notApplied";
import { trustOf } from "../lib/trust";
import { type PropertyFilter, propertyOptions, propertySent } from "./LibraryPropertyFilters";

const StewardshipDialog = lazy(() =>
  import("../flows/StewardshipDialog").then((m) => ({ default: m.StewardshipDialog })),
);

/** The filters in force, with the property filters and Hide replaced. */
export interface LivingFilter extends PropertyFilter {
  stale: boolean;
  mine: boolean;
}

export const NO_FILTER: LivingFilter = { stale: false, mine: false, properties: {}, hideReplaced: false };

/** What `knowledge.list` is sent for the filters: the stale list in its own order. */
export const livingOptions = (f: LivingFilter) => ({
  ...(f.stale ? { stale: true, order: "stale_since" as const } : {}),
  ...(f.mine ? { mine: true } : {}),
  ...propertyOptions(f),
});

/** The fields the filters send that this release adds, which an older server ignores. */
export const livingSent = (f: LivingFilter): string[] => [
  ...(f.stale ? ["stale"] : []),
  ...(f.mine ? ["mine"] : []),
  ...propertySent(f),
];

export function LivingFilters({ filter, onChange }: { filter: LivingFilter; onChange: (f: LivingFilter) => void }) {
  return (
    <div className="mb-3 flex flex-wrap items-center gap-2">
      <Chip
        label={docsText("ui.label.possibly_stale")}
        selected={filter.stale}
        onClick={() => onChange({ ...filter, stale: !filter.stale })}
      />
      <Chip
        label={docsText("ui.filter.mine")}
        selected={filter.mine}
        onClick={() => onChange({ ...filter, mine: !filter.mine })}
      />
    </div>
  );
}

/** The listed sections whose code came back to its anchored text, by the commit that brought
 *  it back. A mark whose change the caller cannot read is left out: it is served with no
 *  commit, and a confirm sends the commit read. */
function backByCommit(org: string, rows: readonly KnowledgeEntry[]): Map<string, GroupItem[]> {
  const groups = new Map<string, GroupItem[]>();
  for (const row of rows)
    for (const mark of row.marks ?? []) {
      if (mark.cause !== "code" || !mark.change_readable || trustOf(mark) !== "back") continue;
      const commit = mark.latest_commit ?? "";
      const item = {
        org,
        namespace: row.namespace ?? "",
        sourceUri: row.source_uri,
        title: row.title || row.source_uri,
        mark,
      };
      groups.set(commit, [...(groups.get(commit) ?? []), item]);
    }
  return groups;
}

/** Above the Possibly stale list: each repository's check as the server words it, and per
 *  commit, the confirm of the sections whose code it brought back. `writerReason`: why the
 *  caller may not write a section's namespace, null where it may (on a repository's trunk,
 *  the maintainer it needs). */
export function StaleHeader({
  org,
  checks,
  rows,
  writerReason,
  onChanged,
}: {
  org: string;
  checks: readonly CheckStateOut[];
  rows: readonly KnowledgeEntry[];
  writerReason: (namespace: string) => string | null;
  onChanged: () => void;
}) {
  const enable = useEnableDocuments(org, checks, onChanged);
  const [confirming, setConfirming] = useState<GroupItem[] | null>(null);
  const groups = [...backByCommit(org, rows)];
  // A group counts the sections the caller may confirm: those it sends.
  const title = (items: readonly GroupItem[]) =>
    docsText("ui.callout.confirm_back", { n: String(writableItems(items, writerReason).length) });
  return (
    <div className="mb-3 space-y-2">
      <CheckStateLine checks={checks} enable={enable} />
      {groups.map(([commit, items]) => {
        const reasons = items.map((it) => writerReason(it.namespace));
        return (
          <p key={commit} className="m-0 flex flex-wrap items-center gap-2 text-xs">
            {commit && <span className="font-mono">{docsText("ui.callout.commit", { c: shortCommit(commit) })}</span>}
            <Unavailable reason={reasons.every(Boolean) ? reasons[0] : null}>
              <Button type="secondary" htmlType="button" onClick={() => setConfirming(items)}>
                {title(items)}
              </Button>
            </Unavailable>
          </p>
        );
      })}
      {confirming && (
        <GroupConfirmDialog
          open
          onOpenChange={(open) => !open && setConfirming(null)}
          title={title(confirming)}
          items={confirming}
          writerReason={writerReason}
          onDone={onChanged}
        />
      )}
    </div>
  );
}

/** In place of the rows: a filter the server did not apply, or nothing listed under one. */
export function LivingEmpty({
  filter,
  notSupported,
  org,
  namespace,
}: {
  filter: LivingFilter;
  notSupported: string;
  org: string;
  namespace: string;
}) {
  const [stewardship, setStewardship] = useState(false);
  if (notSupported) return <p className="m-0 py-4 text-sm text-text-muted">{notSupportedLine(notSupported)}</p>;
  if (!filter.mine) {
    const none = filter.stale ? "ui.stale.none" : "ui.links.none";
    return <p className="m-0 py-4 text-sm text-text-muted">{docsText(none)}</p>;
  }
  // The empty Mine view names the Stewardship dialog, which its last words open.
  const words = docsText("ui.mine.empty");
  const link = docsText("ui.mine.stewardship");
  const at = words.lastIndexOf(link);
  return (
    <p className="m-0 py-4 text-sm text-text-muted">
      {at < 0 ? words : words.slice(0, at)}
      {at >= 0 && (
        <Link component="button" type="button" size="md" onClick={() => setStewardship(true)}>
          {link}
        </Link>
      )}
      {stewardship && (
        <Suspense fallback={null}>
          <StewardshipDialog
            org={org}
            namespace={namespace}
            target={{ kind: "namespace" }}
            onClose={() => setStewardship(false)}
          />
        </Suspense>
      )}
    </p>
  );
}

/** What a row's stewardship word reads of an item. */
const STATE_FIELDS = ["target_kind", "target_key", "state"] as const;

/** The stewardship state of each listed document: one `stewardship.list` per namespace
 *  listed, a few at a time, kept for the page. A namespace whose read is absent or refused
 *  gives no state. */
export function useStewardshipStates(
  org: string,
  namespaces: readonly string[],
): (namespace: string, uri: string) => string | null {
  const [states, setStates] = useState<ReadonlyMap<string, ReadonlyMap<string, string>>>(new Map());
  const asked = useRef({ org, namespaces: new Set<string>() });
  const key = [...new Set(namespaces)].sort().join("\n");
  useEffect(() => {
    if (asked.current.org !== org) {
      asked.current = { org, namespaces: new Set() };
      setStates(new Map());
    }
    const read = asked.current;
    const fresh = key.split("\n").filter((namespace) => namespace && !read.namespaces.has(namespace));
    for (const namespace of fresh) read.namespaces.add(namespace);
    void inTurn(fresh, PLACES_AT_ONCE, async (namespace) => {
      // Another org's page: its reads are not this one's.
      if (asked.current !== read) return;
      try {
        const list = await listStewardship(
          { org, namespace },
          { mine: false, problemsOnly: false, limit: 500, fields: STATE_FIELDS },
        );
        if (asked.current !== read) return;
        const docs = new Map<string, string>();
        for (const item of list.items ?? [])
          if (item.target_kind === "document" && item.state) docs.set(item.target_key, item.state);
        setStates((prev) => new Map(prev).set(namespace, docs));
      } catch {
        // Absent or refused: the rows show no stewardship word.
      }
    });
  }, [org, key]);
  return useCallback((namespace: string, uri: string) => states.get(namespace)?.get(uri) ?? null, [states]);
}
