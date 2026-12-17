import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ActiveRun, MyNamespaceEntry, RunActiveResponse, RunGetResponse, RunRow } from "../api";
import { useStore } from "../lib/state";
import { act, cleanup, render, screen, waitFor, within } from "../test/rtl";
import { Runs } from "./Runs";

// The Runs page opens on the Active tab, the board of active runs; History is the list of
// the namespace picked. The address says which (`?runs_tab=history`), a link to what only the
// list shows opens History, and the run detail dialog opens over either tab.

vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return {
    ...actual,
    listRunsPage: vi.fn(async () => ({ runs: [], total: 0, paged: true })),
    activeRuns: vi.fn(),
    getRun: vi.fn(),
    getRunReliance: vi.fn(async () => ({ found: true, items: [], truncated: false })),
    getRequestServed: vi.fn(async () => ({ found: false, items: [] })),
    listMine: vi.fn(async () => []),
    isAuthDisabled: () => false,
  };
});
import { activeRuns, getRun, listRunsPage } from "../api";

const member = (namespace: string): MyNamespaceEntry => ({
  namespace,
  role: "writer",
  status: "active",
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
  kind: "memory",
});

const active: ActiveRun = {
  run_id: "cc-1",
  namespace: "ops",
  agent: "claude-code",
  client: "claude-code",
  actor: "human:maya@example.com",
  repo: "acme/api",
  repo_id: "0123456789",
  branch: "feat/invoice",
  state: "working",
  reason: "",
  state_since: "2026-12-15T11:50:00Z",
  last_activity_at: "2026-12-15T11:58:00Z",
  started_at: "2026-12-15T11:00:00Z",
  checks: [],
  presence_only: false,
  open_questions: 0,
  own: true,
  goal: "rename the invoice total",
};

const board: RunActiveResponse = {
  runs: [active],
  truncated: false,
  namespaces_read: ["team", "ops"],
  repos_read: [],
  presence_scope: "maintainers",
  generated_at: "",
  ignored_args: [],
};

const detail = (namespace: string, runId: string): RunGetResponse => ({
  found: true,
  run: {
    run_id: runId,
    agent: "claude-code",
    goal: namespace === "ops" ? "rename the invoice total" : "other",
    status: "active",
    started_at: "2026-12-15T11:00:00Z",
    completed_at: "",
    memories_used: [],
    memories_written: [],
    metadata: {},
  } as unknown as RunRow,
  recalled: 0,
  recalled_keys: [],
  memories_written: [],
  observations: 0,
  turns: 0,
  cost_usd: 0,
  unpriced_turns: 0,
  elapsed_seconds: 0,
  over_budget: [],
});

const address = () => window.location.pathname + window.location.search;
const tab = (name: "Active" | "History") => screen.getByRole("tab", { name });

function show(at: string) {
  window.history.replaceState(null, "", at);
  return render(<Runs />);
}

describe("the Runs page's tabs", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(activeRuns).mockResolvedValue(board);
    vi.mocked(getRun).mockImplementation(async (id, runId) => detail(id.namespace, runId));
    useStore.setState({
      authed: true,
      whoami: null,
      identity: { org: "dev", namespace: "team", agent: "loom-ui" },
      deniedNamespace: null,
      myNamespaces: [member("team"), member("ops")],
      membershipSettled: true,
      view: "runs",
    });
  });
  afterEach(() => {
    cleanup();
    useStore.setState({ identity: null, myNamespaces: null, membershipSettled: false });
    window.history.replaceState(null, "", "/");
  });

  // Fails when the page opens on the list, or reads it while the board is shown.
  it("opens on the board of active runs, which reads no list", async () => {
    show("/runs?namespace=team");
    await screen.findByRole("button", { name: "rename the invoice total" });
    expect(tab("Active")).toHaveAttribute("aria-selected", "true");
    expect(screen.getByRole("tablist", { name: "Runs" })).toBeInTheDocument();
    expect(listRunsPage).not.toHaveBeenCalled();
    // The board reads every namespace the viewer reads: no badge names the one picked.
    expect(screen.queryByText("team", { selector: "[data-page-header] .font-mono" })).toBeNull();
  });

  // Fails when a link to one agent's runs, the runs that read an item or a request lands on
  // the board, which shows none of them.
  it.each([
    ["/runs?namespace=team&runs_tab=history"],
    ["/runs?namespace=team&agent=reporter"],
    ["/runs?namespace=team&served_key=deploy%2Fwindow"],
    ["/runs?namespace=team&request=req-1"],
  ])("opens History for %s", async (at) => {
    show(at);
    await waitFor(() => expect(listRunsPage).toHaveBeenCalled());
    expect(tab("History")).toHaveAttribute("aria-selected", "true");
    expect(activeRuns).not.toHaveBeenCalled();
    // History lists the namespace picked, and its header names it.
    expect(screen.getByText("team", { selector: "[data-page-header] .font-mono" })).toBeInTheDocument();
  });

  // Fails when History still filters by "Active": the board lists those runs, across the
  // namespaces the viewer reads.
  it("History's status filter has no Active", async () => {
    show("/runs?namespace=team&runs_tab=history");
    await waitFor(() => expect(listRunsPage).toHaveBeenCalled());
    const statuses = screen.getByRole("group", { name: "Filter runs by status" });
    expect(
      within(statuses)
        .getAllByRole("button")
        .map((b) => b.textContent),
    ).toEqual(["All", "Ended", "Failed", "Cancelled"]);
  });

  // Fails when a tab choice is a navigation, or the default tab is written into the address.
  it("writes History into the address and drops it for Active", async () => {
    show("/runs?namespace=team");
    await screen.findByRole("button", { name: "rename the invoice total" });
    const entries = window.history.length;
    await userEvent.click(tab("History"));
    expect(address()).toBe("/runs?namespace=team&runs_tab=history");
    await waitFor(() => expect(listRunsPage).toHaveBeenCalled());
    await userEvent.click(tab("Active"));
    expect(address()).toBe("/runs?namespace=team");
    expect(window.history.length).toBe(entries);
  });

  // Fails when Active, chosen on a link to one agent's runs, reloads as History.
  it("writes Active where the address names what only History shows", async () => {
    show("/runs?namespace=team&agent=reporter");
    await waitFor(() => expect(listRunsPage).toHaveBeenCalled());
    await userEvent.click(tab("Active"));
    expect(address()).toBe("/runs?namespace=team&agent=reporter&runs_tab=active");
    await screen.findByRole("button", { name: "rename the invoice total" });
  });

  // Fails when a board row's run opens in the namespace picked, or not over the board.
  it("opens a board row's run over the board, in its own namespace, and closes it back to the row", async () => {
    show("/runs?namespace=team");
    const row = await screen.findByRole("button", { name: "rename the invoice total" });
    await userEvent.click(row);
    const dialog = await screen.findByRole("dialog", { name: "rename the invoice total" });
    expect(getRun).toHaveBeenCalledWith({ org: "dev", namespace: "ops" }, "cc-1");
    expect(address()).toBe("/runs?namespace=team&run=cc-1&run_namespace=ops");
    // The page behind the dialog is hidden from assistive technology while it is open.
    expect(screen.getByRole("tab", { name: "Active", hidden: true })).toHaveAttribute("aria-selected", "true");
    await userEvent.click(within(dialog).getByRole("button", { name: /close/i }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(address()).toBe("/runs?namespace=team");
    expect(screen.getByRole("button", { name: "rename the invoice total" })).toHaveFocus();
  });

  // Fails when Back or Forward to another tab's entry leaves the tab shown.
  it("Back and Forward open the tab their entry names", async () => {
    show("/runs?namespace=team");
    await screen.findByRole("button", { name: "rename the invoice total" });
    act(() => {
      window.history.replaceState(null, "", "/runs?namespace=team&runs_tab=history");
      window.dispatchEvent(new PopStateEvent("popstate"));
    });
    await waitFor(() => expect(tab("History")).toHaveAttribute("aria-selected", "true"));
  });

  // Fails when "Runs that read this", chosen over a board row's run, keeps the board and the run.
  it("a navigation to the page opens the tab and the run its address names", async () => {
    show("/runs?namespace=team");
    await userEvent.click(await screen.findByRole("button", { name: "rename the invoice total" }));
    await screen.findByRole("dialog", { name: "rename the invoice total" });
    act(() => useStore.getState().navigate("runs", { query: { served_key: "deploy/window" } }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(tab("History")).toHaveAttribute("aria-selected", "true");
    await waitFor(() => expect(listRunsPage).toHaveBeenCalled());
  });

  // Fails when the Runs tab rides `tab`, which a skill's page owns too: a navigation keeps the
  // keys its destination owns, so a skill's History tab would open the list.
  it("opens the board on a navigation from a skill's History tab", async () => {
    window.history.replaceState(null, "", "/skills?namespace=team&skill=builtin%2Fdeploy&tab=history");
    act(() => useStore.getState().navigate("runs"));
    expect(address()).toBe("/runs?namespace=team");
    render(<Runs />);
    await screen.findByRole("button", { name: "rename the invoice total" });
    expect(tab("Active")).toHaveAttribute("aria-selected", "true");
    expect(listRunsPage).not.toHaveBeenCalled();
  });
});
