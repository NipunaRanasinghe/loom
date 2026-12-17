// The Active board's groups: the viewer's own open runs, other people's, and the runs that
// closed, each open group by repository. The server's order is kept inside each.
import type { ActiveRun, RunStateName } from "../../api";

/** The group of the runs that reported no repository. */
export const NO_REPOSITORY = "No repository";

export interface RepoGroup {
  repo: string;
  runs: ActiveRun[];
}

export interface Board {
  mine: RepoGroup[];
  others: RepoGroup[];
  /** The closed runs: completed, failed and cancelled. */
  closed: ActiveRun[];
  /** How many open runs `others` holds. */
  othersCount: number;
}

const CLOSED: ReadonlySet<RunStateName> = new Set(["completed", "failed", "cancelled"]);

/** Whether a run's state is a closed one. */
export function isClosed(r: Pick<ActiveRun, "state">): boolean {
  return CLOSED.has(r.state);
}

/** The runs by repository, each group where its first run stands in `runs`. */
function byRepo(runs: readonly ActiveRun[]): RepoGroup[] {
  const groups = new Map<string, RepoGroup>();
  for (const r of runs) {
    const repo = r.repo || NO_REPOSITORY;
    const group = groups.get(repo);
    if (group) group.runs.push(r);
    else groups.set(repo, { repo, runs: [r] });
  }
  return [...groups.values()];
}

/** The board of `runs` as the server ordered them. `flat` (one person's runs, or a pull
 *  request's) puts every open run in `mine`; otherwise `mine` holds the viewer's own (`own`,
 *  never a guess from the worktree or who sees it) and `others` the rest. */
export function groupBoard(runs: readonly ActiveRun[], flat: boolean): Board {
  const closed = runs.filter(isClosed);
  const open = runs.filter((r) => !isClosed(r));
  const others = flat ? [] : open.filter((r) => r.own !== true);
  return {
    mine: byRepo(flat ? open : open.filter((r) => r.own === true)),
    others: byRepo(others),
    closed,
    othersCount: others.length,
  };
}
