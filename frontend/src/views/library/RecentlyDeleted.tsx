// The Library's Recently deleted view: one place's deleted documents a restore can still
// bring back, newest deletion first, each with why it was deleted and its one action.
import { Button } from "@clickhouse/click-ui/Button";
import { SearchField } from "@clickhouse/click-ui/SearchField";
import { useEffect, useMemo, useState } from "react";
import { listKnowledge, type KnowledgeEntry } from "../../api";
import { confirmAction } from "../../components/ConfirmDialog";
import { ListRow, Loading, Unavailable } from "../../components/ui";
import { BusyButton } from "../../components/ui/BusyButton";
import { ListState } from "../../components/ui/ListState";
import { deletedAction, deletedLine, labelOf } from "../../lib/deletedDocuments";
import { LET_BACK_IN, letInConfirm } from "../../lib/knowledgeSources";
import { sendExclusion } from "../../lib/sourceExclusion";

// The rows one read asks for (Load more reads the next as many).
export const DELETED_PAGE = 200;

export const DELETED_NOT_AVAILABLE = "Recently deleted is not available on this deployment yet.";
export const DELETED_EMPTY =
  "No recently deleted documents. Deleted documents stay here for 89 days so you can restore them.";

type Place = { org: string; namespace: string };

/** The text match of the Library's own field: title, original filename and address. A
 *  `tag:` token is not applied here. */
function matches(row: KnowledgeEntry, words: string[]): boolean {
  const hay = [row.title, row.original_filename ?? "", row.source_uri].join(" ").toLowerCase();
  return words.every((w) => hay.includes(w));
}

export function RecentlyDeleted({
  place,
  placeName,
  placeLabel,
  writeReason,
  restores = true,
  onBack,
  onRestore,
}: {
  place: Place;
  /** The place in words, for the line under the toolbar. */
  placeName: string;
  /** A namespace in words, for where a move took a row; the name as it is when absent. */
  placeLabel?: (namespace: string) => string;
  /** Why the person may not restore or let back in here; null when they may. */
  writeReason: string | null;
  /** False on a repository's trunk, whose review restores nothing: the rows alone. */
  restores?: boolean;
  onBack: () => void;
  /** Restores the document and says what came back; resolves once the notice is up. */
  onRestore: (place: Place, sourceUri: string, title: string) => Promise<void>;
}) {
  const [rows, setRows] = useState<KnowledgeEntry[] | null>(null);
  const [cursor, setCursor] = useState<string | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [unsupported, setUnsupported] = useState(false);
  const [loadingMore, setLoadingMore] = useState(false);
  const [text, setText] = useState("");
  const [reads, setReads] = useState(0);
  const { org, namespace } = place;

  useEffect(() => {
    const ctrl = new AbortController();
    setRows(null);
    setError(null);
    setUnsupported(false);
    listKnowledge({ org, namespace }, { deletedOnly: true, limit: DELETED_PAGE, signal: ctrl.signal }).then(
      (r) => {
        if (r.ignored_args?.includes("deleted_only")) {
          setUnsupported(true);
          setRows([]);
          return;
        }
        setRows(r.rows);
        setCursor(r.next_cursor);
      },
      (e: unknown) => {
        if (!ctrl.signal.aborted) setError(e);
      },
    );
    return () => ctrl.abort();
  }, [org, namespace, reads]);

  const loadMore = async () => {
    if (!cursor || loadingMore) return;
    setLoadingMore(true);
    try {
      const r = await listKnowledge({ org, namespace }, { deletedOnly: true, limit: DELETED_PAGE, cursor });
      setRows((cur) => [...(cur ?? []), ...r.rows]);
      setCursor(r.next_cursor);
    } catch (e) {
      setError(e);
    } finally {
      setLoadingMore(false);
    }
  };

  const words = useMemo(
    () =>
      text
        .toLowerCase()
        .split(/\s+/)
        .filter((w) => w && !w.startsWith("tag:")),
    [text],
  );
  const tagTyped = /(^|\s)tag:/.test(text);
  const shown = rows === null ? null : rows.filter((r) => matches(r, words));
  const reload = () => setReads((n) => n + 1);

  const act = async (row: KnowledgeEntry) => {
    const action = deletedAction(row, placeLabel);
    const label = labelOf(row);
    if (action.kind === "disabled") return;
    if (action.kind === "let-in") {
      if (!(await confirmAction(letInConfirm(action.source, label)))) return;
      if (await sendExclusion(place, action.source, { source_uri: row.source_uri, title: label }, "let-in")) reload();
      return;
    }
    if (action.kind === "confirm" && !(await confirmAction(action.confirm))) return;
    await onRestore(place, row.source_uri, row.title);
    reload();
  };

  return (
    <section aria-label="Recently deleted">
      <div className="mb-2 flex flex-wrap items-center gap-2">
        <div className="min-w-0 flex-1">
          <SearchField
            value={text}
            onChange={setText}
            placeholder="Search title, filename or address"
            aria-label="Search recently deleted"
          />
        </div>
        <Button type="secondary" htmlType="button" onClick={onBack}>
          Back to documents
        </Button>
      </div>
      <p className="mb-3 text-xs text-text-muted">
        {`Deleted documents of ${placeName}, newest first. Sort, tags, dates and folders don't apply here.`}
        {tagTyped && " tag:… is not applied here."}
      </p>
      {rows === null && !error && <Loading label="Loading the deleted documents" />}
      {error !== null && <ListState kind="error" things="deleted documents" error={error} onRetry={reload} />}
      {unsupported && <p className="text-sm text-text-muted">{DELETED_NOT_AVAILABLE}</p>}
      {rows !== null && !unsupported && rows.length === 0 && !error && (
        <ListState kind="empty" icon="trash" title="Nothing recently deleted" description={DELETED_EMPTY} />
      )}
      {shown !== null && rows !== null && rows.length > 0 && shown.length === 0 && (
        <p className="text-sm text-text-muted">
          {cursor
            ? `No match among the ${rows.length.toLocaleString()} most recently deleted documents. Load more to search older ones.`
            : "No deleted document matches."}
        </p>
      )}
      {shown !== null && shown.length > 0 && (
        <ul className="space-y-2" aria-label="Deleted documents">
          {shown.map((r) => {
            const action = deletedAction(r, placeLabel);
            const letIn = action.kind === "let-in" || (action.kind === "disabled" && action.letIn);
            return (
              <li key={r.source_uri}>
                <ListRow
                  deleted
                  trailing={
                    restores && (
                      <Unavailable reason={action.kind === "disabled" ? action.reason : writeReason}>
                        <Button
                          type="secondary"
                          htmlType="button"
                          aria-label={`${letIn ? LET_BACK_IN : "Restore"} ${labelOf(r)}`}
                          onClick={() => void act(r)}
                        >
                          {letIn ? `${LET_BACK_IN}…` : action.kind === "confirm" ? "Restore…" : "Restore"}
                        </Button>
                      </Unavailable>
                    )
                  }
                >
                  <div className="truncate text-sm font-medium">{labelOf(r)}</div>
                  {r.title && <div className="truncate text-xs text-text-muted">{r.source_uri}</div>}
                  <div className="text-xs text-text-muted">{deletedLine(r, placeLabel)}</div>
                </ListRow>
              </li>
            );
          })}
        </ul>
      )}
      {cursor && !error && rows !== null && (
        <div className="mt-4">
          <BusyButton type="secondary" htmlType="button" busy={loadingMore} onClick={() => void loadMore()}>
            Load more
          </BusyButton>
        </div>
      )}
    </section>
  );
}
