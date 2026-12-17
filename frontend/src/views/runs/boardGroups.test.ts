import { describe, expect, it } from "vitest";
import type { ActiveRun } from "../../api";
import { groupBoard, NO_REPOSITORY } from "./boardGroups";

const run = (run_id: string, over: Partial<ActiveRun> = {}): ActiveRun => ({
  run_id,
  namespace: "team",
  agent: "claude-code",
  client: "claude-code",
  actor: "human:maya",
  repo: "acme/api",
  repo_id: "0123456789",
  branch: "main",
  state: "working",
  reason: "",
  state_since: null,
  last_activity_at: null,
  started_at: "2026-09-21T11:00:00Z",
  checks: [],
  presence_only: false,
  open_questions: 0,
  ...over,
});

const ids = (rs: readonly ActiveRun[]) => rs.map((r) => r.run_id);

describe("groupBoard", () => {
  // Fails when "own" is guessed from anything but the server's `own`, or others land in mine.
  it("splits the viewer's own open runs from other people's", () => {
    const board = groupBoard([run("a", { own: true }), run("b"), run("c", { own: false })], false);
    expect(board.mine.map((g) => ids(g.runs))).toEqual([["a"]]);
    expect(board.others.map((g) => ids(g.runs))).toEqual([["b", "c"]]);
    expect(board.othersCount).toBe(2);
  });

  // Fails when the groups are sorted by name instead of where the server put their runs.
  it("groups by repository in the server's order", () => {
    const board = groupBoard(
      [
        run("a", { own: true, repo: "acme/web" }),
        run("b", { own: true, repo: "acme/api" }),
        run("c", { own: true, repo: "acme/web" }),
      ],
      false,
    );
    expect(board.mine.map((g) => [g.repo, ids(g.runs)])).toEqual([
      ["acme/web", ["a", "c"]],
      ["acme/api", ["b"]],
    ]);
  });

  // Fails when a closed run is drawn among the open ones.
  it("keeps the closed runs apart", () => {
    const board = groupBoard(
      [
        run("a", { own: true }),
        run("b", { own: true, state: "completed" }),
        run("c", { state: "failed" }),
        run("d", { state: "cancelled" }),
      ],
      false,
    );
    expect(ids(board.closed)).toEqual(["b", "c", "d"]);
    expect(board.mine.flatMap((g) => ids(g.runs))).toEqual(["a"]);
    expect(board.others).toEqual([]);
    expect(board.othersCount).toBe(0);
  });

  // Fails when one person's runs, or a pull request's, are split into mine and others.
  it("puts every open run in one list in flat mode", () => {
    const board = groupBoard([run("a", { own: true }), run("b"), run("c", { state: "completed" })], true);
    expect(board.mine.map((g) => ids(g.runs))).toEqual([["a", "b"]]);
    expect(board.others).toEqual([]);
    expect(board.othersCount).toBe(0);
    expect(ids(board.closed)).toEqual(["c"]);
  });

  // Fails when a run with no repository is dropped or grouped under "".
  it('groups runs with no repository under "No repository"', () => {
    const board = groupBoard([run("a", { own: true, repo: "" })], false);
    expect(board.mine).toEqual([{ repo: NO_REPOSITORY, runs: [expect.objectContaining({ run_id: "a" })] }]);
    expect(NO_REPOSITORY).toBe("No repository");
  });
});
