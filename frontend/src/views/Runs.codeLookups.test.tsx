import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { RunGetResponse, RunRow } from "../api";
import { useStore } from "../lib/state";
import { cleanup, render, screen, within } from "../test/rtl";
import { Runs } from "./Runs";

// A run's replay links to its session's code lookups on the Repositories page, from the run's
// start, with the run as the way back; a run with no session, or with one the timeline
// refuses, has no link.

vi.mock("../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api")>()),
  listRunsPage: vi.fn(async () => ({ runs: [], total: 0, paged: true })),
  getRun: vi.fn(async (_id: unknown, runId: string) => answer(runs.find((r) => r.run_id === runId) ?? null)),
  getRunReliance: vi.fn(async () => ({ found: true, items: [], truncated: false })),
  listMine: vi.fn(async () => []),
  isAuthDisabled: () => false,
}));
vi.mock("../components/Toast", () => ({ toast: vi.fn(), toastError: vi.fn(), ToastViewport: () => null }));

const row = (over: Partial<RunRow>): RunRow => ({
  run_id: "r-coded",
  agent: "claude-code",
  user_id: "-",
  session_id: "sess-7f3a-0001",
  goal: "fix the cart total",
  user_request: "",
  expected_outcome: "",
  environment: "",
  model: "",
  consumer: "",
  status: "completed",
  started_at: "2026-12-10T09:30:00Z",
  completed_at: "2026-12-10T10:00:00Z",
  duration_ms: 1_800_000,
  final_response: "",
  confidence: 0,
  memories_used: [],
  memories_written: [],
  metadata: {},
  budget_usd: 0,
  budget_seconds: 0,
  grade: "",
  grade_source: "",
  grade_reason: "",
  graded_at: "",
  ...over,
});
const runs = [
  row({}),
  row({ run_id: "r-dash", session_id: "-", goal: "a run with no session" }),
  row({ run_id: "r-none", session_id: "", goal: "a run that sent none" }),
  row({ run_id: "r-chat", session_id: "chat/42", goal: "a run whose session the timeline refuses" }),
];

const answer = (run: RunRow | null): RunGetResponse => ({
  found: run !== null,
  run,
  recalled: 0,
  recalled_keys: [],
  observations: 0,
  turns: 0,
  cost_usd: 0,
  unpriced_turns: 0,
  elapsed_seconds: 0,
  over_budget: [],
});

const LINK = "Code lookups in this session";

function show(runId: string) {
  window.history.replaceState(null, "", `/runs?namespace=ns&runs_tab=history&run=${runId}`);
  return render(<Runs />);
}

describe("a run's code lookups", () => {
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ["Date"], now: new Date("2026-12-10T12:00:00Z") });
    useStore.setState({
      authed: true,
      whoami: null,
      identity: { org: "dev", namespace: "ns", agent: "loom-ui" },
      deniedNamespace: null,
      view: "runs",
    });
  });
  afterEach(() => {
    cleanup();
    vi.useRealTimers();
    useStore.setState({ identity: null });
    window.history.replaceState(null, "", "/");
  });

  it("opens the run's session on Repositories from its start, with the run as the way back", async () => {
    const user = userEvent.setup();
    show("r-coded");
    const dialog = await screen.findByRole("dialog", { name: "fix the cart total" });
    await user.click(within(dialog).getByRole("button", { name: LINK }));
    expect(window.location.pathname + window.location.search).toBe(
      "/repositories?namespace=ns&session=sess-7f3a-0001&hours=4",
    );
    expect((window.history.state as Record<string, unknown>).loomBack).toBe("run fix the cart total");
    expect(useStore.getState().view).toBe("code");
  });

  it("has no link for a run with no session, or with one the timeline refuses", async () => {
    for (const [id, goal] of [
      ["r-dash", "a run with no session"],
      ["r-none", "a run that sent none"],
      ["r-chat", "a run whose session the timeline refuses"],
    ]) {
      const page = show(id);
      const dialog = await screen.findByRole("dialog", { name: goal });
      expect(within(dialog).queryByRole("button", { name: LINK })).toBeNull();
      page.unmount();
    }
  });
});
