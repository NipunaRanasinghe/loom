import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { RunGetResponse, RunIntent, RunRow } from "../../api";
import { useStore } from "../../lib/state";
import { axeViolations } from "../../test/axe";
import { cleanup, render, screen, within } from "../../test/rtl";
import { NO_CHECKS, NO_CODE, NOT_REPORTED } from "../../lib/runWords";
import { COULD_NOT_LOAD, Compare, NO_KNOWN_PATHS } from "./Compare";

// Compare reads each run with run.get in its own namespace and draws them side by side: the
// paths each edited or declared, its checks, its commits and pull requests, how it ended.

vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return { ...actual, listMine: vi.fn(async () => []), isAuthDisabled: () => true, getRun: vi.fn() };
});
import { ApiError, getRun } from "../../api";

const intent = (path: string, source: RunIntent["source"] = "edited", kind: RunIntent["kind"] = "path") =>
  ({ kind, path, symbol: "", source }) as RunIntent;

const detail = (runId: string, over: Partial<RunGetResponse> = {}): RunGetResponse => ({
  found: true,
  run: { run_id: runId, status: "active", started_at: "2026-12-15T11:00:00Z" } as RunRow,
  recalled: 0,
  recalled_keys: [],
  observations: 0,
  turns: 0,
  cost_usd: 0,
  unpriced_turns: 0,
  elapsed_seconds: 0,
  over_budget: [],
  checks: [],
  code: { commits: [], prs: [], pending: [] },
  intents: [],
  ...over,
});

/** The cells of the Files table's rows, each without its column's label: the stacked layout
 *  puts the label in the cell, so what follows it is the value. */
function fileRows(table: HTMLElement, labels: string[]): string[][] {
  return within(table)
    .getAllByRole("row")
    .slice(1)
    .map((r) =>
      within(r)
        .getAllByRole("cell")
        .map((c, i) => (c.textContent ?? "").slice(labels[i].length)),
    );
}

const RUNS = [
  { namespace: "team", runId: "cc-1" },
  { namespace: "ops", runId: "cx-2" },
];

describe("Compare", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    useStore.setState({ authed: true, identity: { org: "dev", namespace: "team", agent: "loom-ui" } });
  });
  afterEach(() => {
    cleanup();
    useStore.setState({ identity: null });
  });

  // Fails when a run is read in the selected namespace rather than its own.
  it("reads each run in its own namespace and draws its paths in one table", async () => {
    vi.mocked(getRun).mockImplementation(async (_id, runId) =>
      runId === "cc-1"
        ? detail(runId, {
            intents: [
              intent("src/billing.py"),
              intent("src/tax.py", "declared"),
              intent("src/far.py", "edited", "radius"),
            ],
            code: { commits: [{ sha: "a" }, { sha: "b" }], prs: [{ pr_number: 812 }] } as RunGetResponse["code"],
          })
        : detail(runId, { intents: [intent("src/billing.py", "declared")] }),
    );
    render(<Compare onOpenChange={() => {}} runs={RUNS} />);
    const dialog = await screen.findByRole("dialog", { name: "Compare runs" });
    expect(vi.mocked(getRun).mock.calls.map(([id, runId]) => [id.org, id.namespace, runId])).toEqual([
      ["dev", "team", "cc-1"],
      ["dev", "ops", "cx-2"],
    ]);
    const table = await within(dialog).findByRole("table", { name: "Files" });
    expect(fileRows(table, ["Path", "A", "B", "Only in"])).toEqual([
      ["src/billing.py", "edited", "declared", ""],
      ["src/tax.py", "declared", "", "only in A"],
    ]);
    expect(within(dialog).getByText("2 commits · PR #812")).toBeInTheDocument();
    expect(within(dialog).getByText(NO_CODE)).toBeInTheDocument();
    expect(within(dialog).getAllByText(NO_CHECKS)).toHaveLength(2);
  });

  // Fails when a server a release behind, which sends no checks or code, reads as a run that
  // has none: that would deny checks and commits that exist.
  it("says what a server does not report, rather than that there is none", async () => {
    vi.mocked(getRun).mockImplementation(async (_id, runId) => {
      const { checks: _checks, code: _code, ...behind } = detail(runId);
      return runId === "cc-1" ? behind : detail(runId);
    });
    render(<Compare onOpenChange={() => {}} runs={RUNS} />);
    const dialog = await screen.findByRole("dialog", { name: "Compare runs" });
    await within(dialog).findByRole("table", { name: "Files" });
    expect(within(dialog).getAllByText(NOT_REPORTED)).toHaveLength(2);
    expect(within(dialog).getByText(NO_CHECKS)).toBeInTheDocument();
    expect(within(dialog).getByText(NO_CODE)).toBeInTheDocument();
  });

  // Fails when one refused run blanks the comparison of the others, or its column reads as a
  // run that touched no file.
  it("says which run could not load and why, and draws the others", async () => {
    vi.mocked(getRun).mockImplementation(async (_id, runId) => {
      if (runId === "cx-2") throw new ApiError({ status: 503, code: "", message: "the store is restarting" });
      return detail(runId, { intents: [intent("src/billing.py")] });
    });
    render(<Compare onOpenChange={() => {}} runs={RUNS} />);
    const dialog = await screen.findByRole("dialog", { name: "Compare runs" });
    expect(await within(dialog).findByText(/Couldn't load this run: .*the store is restarting/)).toBeInTheDocument();
    // B's files are not known: its column says so, and A's path is not "only in A".
    const table = within(dialog).getByRole("table", { name: "Files" });
    expect(within(table).getAllByRole("columnheader")[2]).toHaveTextContent(`B${COULD_NOT_LOAD}`);
    expect(fileRows(table, ["Path", "A", `B${COULD_NOT_LOAD}`, "Only in"])).toEqual([
      ["src/billing.py", "edited", "", ""],
    ]);
  });

  // Fails when a run whose server sends no intents reads as a run that touched no file.
  it("names a column whose paths the server does not report, and claims no empty table", async () => {
    vi.mocked(getRun).mockImplementation(async (_id, runId) => {
      const { intents: _intents, ...behind } = detail(runId);
      return runId === "cx-2" ? behind : detail(runId);
    });
    render(<Compare onOpenChange={() => {}} runs={RUNS} />);
    const table = await screen.findByRole("table", { name: "Files" });
    expect(within(table).getAllByRole("columnheader")[2]).toHaveTextContent(`B${NOT_REPORTED}`);
    expect(within(table).getByText(NO_KNOWN_PATHS)).toBeInTheDocument();
  });

  it("names the task's runs it left out, and closes", async () => {
    vi.mocked(getRun).mockImplementation(async (_id, runId) => detail(runId));
    const onOpenChange = vi.fn();
    render(<Compare onOpenChange={onOpenChange} runs={RUNS} taskNote="Showing 4 of 6 runs of this task" />);
    const dialog = await screen.findByRole("dialog", { name: "Compare runs" });
    expect(within(dialog).getByText("Showing 4 of 6 runs of this task")).toBeInTheDocument();
    await userEvent.keyboard("{Escape}");
    expect(onOpenChange).toHaveBeenCalledWith(false);
  });

  // Fails when a long run's paths all render at once.
  it("draws the first 200 paths and the rest on Show more", async () => {
    const many = Array.from({ length: 230 }, (_, i) => intent(`src/f${String(i).padStart(3, "0")}.py`));
    vi.mocked(getRun).mockImplementation(async (_id, runId) =>
      detail(runId, { intents: runId === "cc-1" ? many : [] }),
    );
    render(<Compare onOpenChange={() => {}} runs={RUNS} />);
    const table = await screen.findByRole("table", { name: "Files" });
    expect(within(table).getAllByRole("row")).toHaveLength(201);
    await userEvent.click(screen.getByRole("button", { name: /Show/ }));
    expect(within(table).getAllByRole("row")).toHaveLength(231);
  });

  it("has no axe violations", async () => {
    vi.mocked(getRun).mockImplementation(async (_id, runId) => detail(runId, { intents: [intent("src/a.py")] }));
    render(<Compare onOpenChange={() => {}} runs={RUNS} />);
    const dialog = await screen.findByRole("dialog", { name: "Compare runs" });
    await within(dialog).findByRole("table", { name: "Files" });
    expect(await axeViolations(dialog)).toEqual([]);
  });
});
