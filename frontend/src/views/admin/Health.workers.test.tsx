import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../../test/rtl";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { useStore } from "../../lib/state";
import { axeViolations } from "../../test/axe";
import { Health, OpMixPanel, WorkersPanel, colourOf, parseOpMix } from "./Health";

// Health's workers section shows the freshest report per worker from either this
// process's registry or loom.worker_status, says which colour it came from, and reads "no
// workers reporting" only when neither has one.

function respond(body: unknown) {
  vi.stubGlobal(
    "fetch",
    vi.fn(async () => ({ ok: true, json: async () => body })),
  );
}

const recent = new Date(Date.now() - 20_000).toISOString();

const NEEDS_PLATFORM_ADMIN =
  "Needs platform admin: the workers serve every org on this Loom. An operator of it can grant that.";

/** The toggle that holds the table while every worker is healthy. */
const FOLD = /^Workers \(\d+\)$/;

/** The panel with its table on screen: with every worker healthy the toolbar's all-clear
 *  stands for the table, which opens from its toggle. */
async function renderListed() {
  const view = render(<WorkersPanel />);
  fireEvent.click(await screen.findByRole("button", { name: FOLD }));
  return view;
}

describe("WorkersPanel", () => {
  // workers.status admits a platform admin alone: auth off is the operator, so the panel reads it.
  beforeEach(() => {
    useStore.setState({ whoami: { authenticated: false } });
  });
  afterEach(() => {
    vi.unstubAllGlobals();
    useStore.setState({ whoami: null });
  });

  it("makes no request without a platform admin claim and says what it needs", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "v@example.com", org: "dev", roles: ["VIEWER"] } });
    respond({ workers: {} });
    render(<WorkersPanel />);
    expect(await screen.findByText(NEEDS_PLATFORM_ADMIN)).toBeInTheDocument();
    await new Promise((r) => setTimeout(r, 20));
    expect(fetch).not.toHaveBeenCalled();
    expect(screen.queryByText("No workers reporting")).toBeNull();
  });

  it("renders registry and store rows with their pass verdict, duration and colour", async () => {
    respond({
      workers: {
        embedding_worker: {
          enabled: true,
          effective: true,
          interval_seconds: 30,
          last_run_at: recent,
          last_duration_ms: 420,
          consecutive_failures: 0,
          total_runs: 7,
          last_pass_status: "ok",
          reporting_from: "this process",
          source: "registry",
          state: "healthy",
        },
        audit_verifier: {
          enabled: true,
          effective: true,
          interval_seconds: 3600,
          last_run_at: recent,
          last_duration_ms: 12_300,
          consecutive_failures: 0,
          last_pass_status: "idle",
          reporting_from: "deploy:workers:green",
          source: "store",
          state: "healthy",
        },
        code_graph_stats: {
          enabled: true,
          effective: true,
          interval_seconds: 86400,
          last_run_at: recent,
          last_duration_ms: 900_000,
          consecutive_failures: 1,
          last_error: "pass exceeded its deadline of 900s and was cancelled",
          last_pass_status: "timeout",
          reporting_from: "deploy:workers:green",
          source: "store",
          namespace: "clickhouse-main",
          trigger: "interval",
          state: "degraded",
        },
        code_ingest: {
          enabled: true,
          effective: true,
          interval_seconds: 300,
          last_run_at: recent,
          last_duration_ms: 5_000,
          consecutive_failures: 0,
          last_pass_status: "ok",
          reporting_from: "iso:wt:7801",
          source: "store",
          namespace: "col-research",
          trigger: "manual",
          state: "healthy",
        },
        erasure_recovery: {
          enabled: true,
          effective: true,
          interval_seconds: 60,
          last_run_at: recent,
          last_duration_ms: 900,
          consecutive_failures: 3,
          last_error: "DEGRADED — 3 consecutive failures; ConnectionError: refused",
          last_pass_status: "failed",
          reporting_from: "deploy:workers:green",
          source: "store",
          state: "degraded",
        },
      },
      store: {
        table: "loom.worker_status",
        rows: 2,
        reporters: ["deploy:workers:green"],
        in_process: 1,
        from_store: 2,
      },
    });
    render(<WorkersPanel />);
    await waitFor(() => expect(screen.getByText("embedding_worker")).toBeInTheDocument());
    expect(screen.getByText("audit_verifier")).toBeInTheDocument();
    expect(screen.getByText(/Idle — ran, nothing to do/)).toBeInTheDocument();
    expect(screen.getByText(/Last pass failed/)).toBeInTheDocument();
    expect(screen.getByText("3 consecutive failures")).toBeInTheDocument();
    expect(screen.getByText(/ConnectionError: refused/)).toBeInTheDocument();
    expect(screen.getByText(/took 12\.3 s/)).toBeInTheDocument();
    expect(screen.getByText(/took 420 ms/)).toBeInTheDocument();
    expect(screen.getAllByText("green").length).toBeGreaterThanOrEqual(2);
    // The namespace a pass reached and a manual run.
    expect(screen.getByText("clickhouse-main")).toBeInTheDocument();
    expect(screen.getByText("col-research")).toBeInTheDocument();
    expect(screen.getAllByText(/reached/).length).toBe(2);
    // A collection is named as one, never as a namespace.
    expect(screen.getByText("col-research").parentElement).toHaveTextContent("last collection reached: col-research");
    expect(screen.getByText("clickhouse-main").parentElement).toHaveTextContent(
      "last namespace reached: clickhouse-main",
    );
    expect(screen.getByText(/manual run/)).toBeInTheDocument();
    expect(screen.getByText(/Timed out at its deadline/)).toBeInTheDocument();
    expect(screen.getByTestId("reporting-colours")).toHaveTextContent("Reporting from green");
    expect(screen.getByText("2 issues")).toBeInTheDocument();
    expect(screen.queryByText("No workers reporting")).not.toBeInTheDocument();
  });

  it("says all systems running only when a report exists somewhere", async () => {
    respond({
      workers: {
        embedding_worker: { enabled: true, effective: true, interval_seconds: 30, source: null, state: "waiting" },
      },
      store: { table: "loom.worker_status", rows: 0, reporters: [], in_process: 0, from_store: 0 },
    });
    render(<WorkersPanel />);
    await waitFor(() => expect(screen.getByText("embedding_worker")).toBeInTheDocument());
    expect(screen.getByText("No workers reporting")).toBeInTheDocument();
    expect(screen.queryByText("All systems running")).not.toBeInTheDocument();
    // Configured on, no pass yet: the line says what was read, and names no cause.
    expect(screen.getByRole("status")).toHaveTextContent(
      "No pass reported yet. This page found no finished pass in this process or in loom.worker_status for the last 7 days.",
    );
    // The row says it in the same words.
    expect(screen.getAllByText(/No pass reported yet/)).toHaveLength(2);
  });

  it("keeps the workers on screen, marked busy, while Refresh reads again", async () => {
    const worker = {
      enabled: true,
      effective: true,
      interval_seconds: 30,
      last_run_at: recent,
      last_duration_ms: 420,
      consecutive_failures: 0,
      last_pass_status: "ok",
      source: "registry",
      state: "healthy",
    };
    respond({ workers: { embedding_worker: worker } });
    await renderListed();
    await waitFor(() => expect(screen.getByText("embedding_worker")).toBeInTheDocument());
    let answer: (v: unknown) => void = () => undefined;
    vi.stubGlobal(
      "fetch",
      vi.fn(() => new Promise((r) => (answer = r))),
    );
    fireEvent.click(screen.getByRole("button", { name: /Refresh/ }));
    await waitFor(() => expect(fetch).toHaveBeenCalled());
    expect(screen.getByText("embedding_worker")).toBeInTheDocument();
    expect(screen.getByTestId("workers-list")).toHaveAttribute("aria-busy", "true");
    await act(async () => answer({ ok: true, json: async () => ({ workers: { embedding_worker: worker } }) }));
    await waitFor(() => expect(screen.getByTestId("workers-list")).not.toHaveAttribute("aria-busy"));
    cleanup();
  });

  it("with every worker disabled, its empty state offers Show all, which shows them", async () => {
    const worker = {
      enabled: false,
      effective: false,
      disabled_reason: "disabled_by_setting",
      interval_seconds: 30,
      last_run_at: null,
      last_duration_ms: 0,
      consecutive_failures: 0,
      last_pass_status: "",
      source: "registry",
      state: "disabled",
    };
    respond({ workers: { embedding_worker: worker } });
    render(<WorkersPanel />);
    expect(await screen.findByText("Nothing to show")).toBeInTheDocument();
    expect(screen.getByText("Every worker is disabled.")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Show all" }));
    expect(await screen.findByText("embedding_worker")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Hide disabled workers" })).toBeInTheDocument();
    cleanup();
  });

  it("lays the workers out as a table, one row each, its status a badge", async () => {
    const worker = {
      enabled: true,
      effective: true,
      interval_seconds: 30,
      last_run_at: recent,
      last_duration_ms: 420,
      consecutive_failures: 0,
      last_pass_status: "ok",
      state: "healthy",
    };
    respond({
      workers: {
        embedding_worker: worker,
        erasure_recovery: { ...worker, consecutive_failures: 1, state: "degraded" },
        knowledge_ingest: { ...worker, interval_seconds: 0, idle_interval_seconds: 15 },
      },
    });
    render(<WorkersPanel />);
    await waitFor(() => expect(screen.getByText("embedding_worker")).toBeInTheDocument());
    const table = screen.getByRole("table", { name: "Workers" });
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((h) => h.textContent),
    ).toEqual(["Worker", "Status", "Last pass", "Every"]);
    const [, indexing, erasure, ingest] = within(table).getAllByRole("row");
    expect(within(indexing).getAllByRole("cell")[1]).toHaveTextContent("Healthy");
    expect(within(indexing).getAllByRole("cell")[3]).toHaveTextContent("30s");
    expect(within(erasure).getAllByRole("cell")[1]).toHaveTextContent(/^Status1 consecutive failure$/);
    // A worker with no interval runs back to back.
    expect(within(ingest).getAllByRole("cell")[3]).toHaveTextContent("back to back");
  });

  it("draws the server's description under the name, and the name alone without one", async () => {
    const worker = { effective: true, interval_seconds: 900, last_run_at: recent, state: "healthy" };
    const sentence = "Runs each scheduled copy rule when it is due, as `copy_rule.run` does.";
    respond({
      workers: {
        copy_rule_runs: { ...worker, description: sentence },
        // No description, a null and an empty one: the name alone.
        knowledge_ingest: worker,
        embedding_worker: { ...worker, description: null },
        audit_verifier: { ...worker, description: "" },
      },
    });
    await renderListed();
    const name = await screen.findByText("copy_rule_runs");
    expect(name).toHaveClass("font-mono");
    // As sent: a backtick is drawn, not rendered.
    expect(name.parentElement).toHaveTextContent(`copy_rule_runs${sentence}`);
    for (const bare of ["knowledge_ingest", "embedding_worker", "audit_verifier"]) {
      expect(screen.getByText(bare).parentElement).toHaveTextContent(new RegExp(`^${bare}$`));
    }
    // The name is the registry's, never reworded, and no row gets a sentence of the page's own.
    expect(screen.queryByText("knowledge ingest")).toBeNull();
    expect(screen.queryByText("Copy rule schedules")).toBeNull();
    expect(screen.queryByText("Background worker.")).toBeNull();
  });

  it("draws the first read as the table's header over a skeleton, marked busy", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(() => new Promise(() => {})),
    );
    render(<WorkersPanel />);
    const table = await screen.findByRole("table", { name: "Workers" });
    expect(table).toHaveAttribute("aria-busy", "true");
    // The first read waits 300 ms before its loader shows, like every loader
    // (ui/LoadingSkeleton), under the header row already in place.
    expect(within(table).queryByText("Loading data")).toBeNull();
    expect(within(table).getByRole("status", { name: "Loading workers" })).toBeInTheDocument();
  });

  it("shows the empty state only when there is nothing from either source", async () => {
    respond({ workers: {}, store: { rows: 0, reporters: [] } });
    render(<WorkersPanel />);
    await waitFor(() => expect(screen.getByText("No workers reporting")).toBeInTheDocument());
    expect(screen.getByText("No worker status came back for this page.")).toBeInTheDocument();
  });

  it("renders a malformed body as no rows instead of throwing", async () => {
    respond({ workers: { x: 5, y: null, z: "up" }, store: "loom.worker_status" });
    render(<WorkersPanel />);
    await waitFor(() => expect(screen.getByText("No workers reporting")).toBeInTheDocument());
    expect(screen.getByText("No worker status came back for this page.")).toBeInTheDocument();
    cleanup();

    // A list whose entries are not named objects, then a body that is not an object at all.
    respond({ workers: [5, { name: 7 }] });
    render(<WorkersPanel />);
    await waitFor(() => expect(screen.getByText("No workers reporting")).toBeInTheDocument());
    cleanup();

    respond(null);
    render(<WorkersPanel />);
    await waitFor(() => expect(screen.getByText("No workers reporting")).toBeInTheDocument());
  });

  it("reads a field of the wrong type as absent", async () => {
    respond({
      workers: {
        embedding_worker: {
          effective: true,
          last_run_at: recent,
          last_error: 5,
          rows_written: "12",
          last_pass_status: "exploded",
          consecutive_failures: "3",
          state: "healthy",
        },
      },
    });
    await renderListed();
    await waitFor(() => expect(screen.getByText("embedding_worker")).toBeInTheDocument());
    expect(screen.getByText("All systems running")).toBeInTheDocument();
    expect(screen.queryByText(/Error:/)).not.toBeInTheDocument();
    expect(screen.queryByText(/rows written/)).not.toBeInTheDocument();
    expect(screen.queryByText(/consecutive failure/)).not.toBeInTheDocument();
  });

  it("the retirement worker's row shows its counts and the 28-day reading", async () => {
    const worker = {
      effective: true,
      interval_seconds: 900,
      last_run_at: recent,
      last_pass_status: "ok",
      state: "healthy",
    };
    const counts = { expired_silent: 2, expired_waiting: 1, silent_over_day: 4 };
    respond({
      workers: {
        knowledge_source_retire: {
          ...worker,
          source: "store",
          items_done: 3,
          detail: JSON.stringify(counts),
          counts,
          counts_28d: {
            silent_over_day_max: 6,
            expired_silent: 9,
            expired_waiting: 3,
            passes: 2688,
            days: 28,
            first_pass_at: new Date(Date.now() - 27 * 86_400_000).toISOString(),
          },
        },
      },
    });
    await renderListed();
    const row = (await screen.findByText("knowledge_source_retire")).closest("tr")!;
    expect(row).toHaveTextContent(
      "Last pass: 2 expired (worker stopped), 1 expired (waiting for a person), 4 not verified for over a day",
    );
    expect(row).toHaveTextContent(
      /Last 28 days: at most 6 not verified for over a day in one pass; 9 and 3 expired; 2,688 passes since /,
    );
    expect(row).not.toHaveTextContent("No counts recorded");
    // The two lines stay in the row: its panel repeats no count of theirs.
    fireEvent.click(within(row).getByRole("button", { name: "Details" }));
    expect(within(row).getByLabelText("Last pass")).toHaveTextContent(/^Items3$/);
    expect(row).not.toHaveTextContent("expired_silent");
  });

  it("a row without counts says none were recorded", async () => {
    const worker = {
      effective: true,
      interval_seconds: 900,
      last_run_at: recent,
      last_pass_status: "ok",
      state: "healthy",
    };
    // Neither key, and keys of the wrong type, which read as absent.
    for (const extra of [{}, { counts: "2", counts_28d: [1] }]) {
      respond({ workers: { knowledge_source_retire: { ...worker, ...extra } } });
      await renderListed();
      const row = (await screen.findByText("knowledge_source_retire")).closest("tr")!;
      expect(row).toHaveTextContent("No counts recorded");
      expect(row).not.toHaveTextContent("Last pass:");
      cleanup();
    }
  });

  it("reads the colour off a deployment label", () => {
    expect(colourOf("deploy:workers:green")).toBe("green");
    expect(colourOf("deploy:web:blue")).toBe("blue");
    expect(colourOf("deploy:web")).toBe("deploy:web");
    expect(colourOf("iso:w6v3:7864")).toBe("iso:w6v3:7864");
    expect(colourOf("this process")).toBe("this process");
    expect(colourOf("")).toBe("");
  });
});

describe("WorkersPanel state, mode and details", () => {
  beforeEach(() => useStore.setState({ whoami: { authenticated: false } }));
  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
    useStore.setState({ whoami: null });
  });

  const SETTING_OFF = "A setting turned this worker off, or the plane it needs.";
  const MODE_OFF =
    "Runs only under the Postgres memory authority; this deployment runs under the ClickHouse memory authority.";
  const on = { enabled: true, effective: true, interval_seconds: 30, last_run_at: recent, last_pass_status: "ok" };
  const off = { enabled: false, effective: false, state: "disabled", disabled_reason: "disabled_by_setting" };
  const stored = { ...on, state: "healthy", source: "store" };

  const rowOf = (name: string) => screen.getByText(name).closest("tr") as HTMLElement;
  // A cell's text begins with its column's name, which the table prints for a narrow screen.
  const cells = (name: string) => within(rowOf(name)).getAllByRole("cell");
  const toolbar = () => document.querySelector<HTMLElement>('[role="group"][aria-label="Workers status"]')!;
  const details = (name: string) => within(rowOf(name)).queryByRole("button", { name: "Details" });
  /** The panel a row's Details open. */
  function open(name: string): HTMLElement {
    const button = details(name)!;
    fireEvent.click(button);
    return button.nextElementSibling as HTMLElement;
  }
  /** The label and the value of each row of a panel's list. */
  const listed = (panel: HTMLElement) =>
    Array.from(panel.querySelectorAll("dt")).map((dt) => [dt.textContent, dt.nextElementSibling?.textContent]);
  async function show(workers: Record<string, unknown>) {
    respond({ workers });
    const view = render(<WorkersPanel />);
    // Read: the toolbar counts the rows. With every worker healthy the table opens from its toggle.
    await waitFor(() => expect(toolbar()).toHaveTextContent(/\d+ workers?$/));
    const fold = screen.queryByRole("button", { name: FOLD });
    if (fold) fireEvent.click(fold);
    await waitFor(() => expect(screen.getByTestId("workers-list")).toBeInTheDocument());
    return view;
  }

  it("the state is the route's, never derived", async () => {
    // Twenty seconds after its pass, inside its interval: stalled, because the server says so.
    await show({ embedding_worker: { ...on, state: "stalled" } });
    expect(cells("embedding_worker")[1]).toHaveTextContent(/^StatusStalled — overdue for a tick$/);
    expect(within(toolbar()).getByText("1 issue")).toBeInTheDocument();
    cleanup();
    // Ten days after it: healthy, because the server says so.
    const old = new Date(Date.now() - 10 * 86_400_000).toISOString();
    await show({ embedding_worker: { ...on, last_run_at: old, state: "healthy" } });
    expect(cells("embedding_worker")[1]).toHaveTextContent(/^StatusHealthy$/);
    expect(within(toolbar()).getByText("All systems running")).toBeInTheDocument();
  });

  it("a row with no state says so, and the toolbar claims nothing", async () => {
    // Absent, of the wrong type and empty.
    for (const extra of [{}, { state: 5 }, { state: "" }]) {
      await show({ embedding_worker: { ...on, ...extra } });
      expect(cells("embedding_worker")[1]).toHaveTextContent(/^StatusState unknown$/);
      expect(within(toolbar()).getByText("State unknown for 1 worker")).toBeInTheDocument();
      expect(screen.queryByText("All systems running")).toBeNull();
      expect(screen.queryByText("No workers reporting")).toBeNull();
      cleanup();
    }
    await show({ embedding_worker: on, erasure_recovery: { ...on, state: "degraded" }, audit_verifier: on });
    expect(within(toolbar()).getByText("1 issue")).toBeInTheDocument();
    expect(within(toolbar()).getByText("State unknown for 2 workers")).toBeInTheDocument();
    // The badge is a tab stop, and its tip says what is missing.
    act(() => within(rowOf("embedding_worker")).getByRole("note").focus());
    expect(await screen.findByRole("tooltip")).toHaveTextContent(
      "The server answered no state for this worker. A server one release behind answers none.",
    );
  });

  it("against a server one release behind an off row still says why, and is not counted as unknown", async () => {
    await show({
      embedding_worker: {
        ...on,
        source: "store",
        items_done: 4,
        rows_written: 4,
        detail: JSON.stringify({ items_planned: 6, items_done: 4, rows_written: 4, embedded: 4 }),
      },
      profile_consolidation: {
        enabled: false,
        effective: false,
        disabled_reason: "disabled_by_setting",
        disabled_detail: SETTING_OFF,
      },
    });
    fireEvent.click(screen.getByRole("button", { name: "Show 1 disabled worker" }));
    const [, status, lastPass] = cells("profile_consolidation");
    expect(status).toHaveTextContent(/^StatusOff in config$/);
    expect(lastPass).toHaveTextContent(/^Last pass—$/);
    expect(within(toolbar()).getByText("State unknown for 1 worker")).toBeInTheDocument();
    expect(cells("embedding_worker")[1]).toHaveTextContent(/^StatusState unknown$/);
    // The planned count that server answers only inside the detail is a raw key.
    expect(listed(open("embedding_worker"))).toEqual([
      ["Items", "4"],
      ["Rows written", "4"],
      ["embedded", "4"],
      ["items_planned", "6"],
    ]);
    act(() => within(status).getByRole("note").focus());
    expect(await screen.findByRole("tooltip")).toHaveTextContent(SETTING_OFF);
  });

  it("a state this build does not know is shown as sent", async () => {
    await show({ embedding_worker: { ...on, state: "paused" } });
    expect(cells("embedding_worker")[1]).toHaveTextContent(/^Statuspaused$/);
    expect(within(toolbar()).getByText("State unknown for 1 worker")).toBeInTheDocument();
    expect(screen.queryByText("All systems running")).toBeNull();
  });

  it("a degraded row with no streak and no failing pass reads Degraded", async () => {
    await show({ embedding_worker: { ...on, consecutive_failures: 0, state: "degraded" } });
    expect(cells("embedding_worker")[1]).toHaveTextContent(/^StatusDegraded$/);
    expect(within(toolbar()).getByText("1 issue")).toBeInTheDocument();
    cleanup();
    // A failing pass says it already: the word is not drawn beside the pill.
    await show({ embedding_worker: { ...on, last_pass_status: "timeout", state: "degraded" } });
    expect(cells("embedding_worker")[1]).toHaveTextContent(/^StatusTimed out at its deadline$/);
  });

  it("a worker outside its mode reads Not run in this mode, with the server's sentence as its tip", async () => {
    await show({
      embedding_worker: { ...on, state: "healthy" },
      pg_delivery: { ...off, disabled_detail: MODE_OFF, outside_mode: "postgres" },
      profile_consolidation: { ...off, disabled_detail: SETTING_OFF, outside_mode: null },
      entity_extractor: { ...off, disabled_detail: null },
    });
    fireEvent.click(screen.getByRole("button", { name: "Show 3 disabled workers" }));
    const status = (name: string) => cells(name)[1];
    expect(status("pg_delivery")).toHaveTextContent(/^StatusNot run in this mode$/);
    expect(status("profile_consolidation")).toHaveTextContent(/^StatusOff in config$/);
    expect(status("entity_extractor")).toHaveTextContent(/^StatusOff in config$/);
    // With no sentence there is no tip, and so no tab stop.
    expect(within(status("entity_extractor")).queryByRole("note")).toBeNull();
    act(() => within(status("pg_delivery")).getByRole("note").focus());
    expect(await screen.findByRole("tooltip")).toHaveTextContent(MODE_OFF);
    act(() => within(status("profile_consolidation")).getByRole("note").focus());
    await waitFor(() => expect(screen.getByRole("tooltip")).toHaveTextContent(SETTING_OFF));
  });

  it("a disabled row is not dimmed and shows its pass", async () => {
    await show({
      embedding_worker: { ...on, state: "healthy" },
      profile_consolidation: {
        ...off,
        disabled_detail: SETTING_OFF,
        last_run_at: recent,
        last_pass_status: "idle",
        source: "store",
        items_done: 2,
        rows_written: 1,
        detail: "",
      },
    });
    fireEvent.click(screen.getByRole("button", { name: "Show 1 disabled worker" }));
    expect(rowOf("profile_consolidation").className).not.toMatch(/row_disabled/);
    const [, status, lastPass] = cells("profile_consolidation");
    // The badge says the row is off; the pass's own pill is not drawn beside it.
    expect(status).toHaveTextContent(/^StatusOff in config$/);
    expect(lastPass).toHaveTextContent(/^Last passLast ran /);
    expect(open("profile_consolidation")).toHaveTextContent(new RegExp(`^${SETTING_OFF}Items2Rows written1$`));
  });

  it("Details list what a stored pass counted", async () => {
    const outcome = {
      items_planned: 40,
      items_done: 40,
      rows_written: 0,
      batch_ms: 12,
      read: 1240,
      purged: 35,
      kept: 5,
      postings_kept: 1,
      deletes: 3,
      stopped: "budget",
      swept: false,
      tombstones: 2,
    };
    await show({
      knowledge_retired_purge: {
        ...stored,
        items_planned: 40,
        items_done: 40,
        rows_written: 0,
        llm_calls: 0,
        spent_usd: 0.0,
        partial_failures: 0,
        detail: JSON.stringify(outcome),
      },
    });
    const panel = open("knowledge_retired_purge");
    expect(panel.querySelector("dl")).toHaveAccessibleName("Last pass");
    expect(listed(panel)).toEqual([
      ["Items", "40 of 40"],
      ["Rows written", "0"],
      ["Versions read", "1,240"],
      ["Versions purged", "35"],
      ["Versions kept", "5"],
      ["Postings left for later", "1"],
      ["Delete lists sent", "3"],
      ["Stopped early at", "its time budget"],
      ["Reached the end", "No"],
      ["Old tombstones purged", "2"],
      ["batch_ms", "12"],
    ]);
    // A key the page has no words for is drawn as the key, in mono.
    expect(within(panel).getByText("batch_ms")).toHaveClass("font-mono");
    expect(within(panel).getByText("Versions read")).not.toHaveClass("font-mono");
  });

  it("model calls, spend and partial failures show only above zero, the last in the warning tone", async () => {
    await show({
      profile_consolidation: {
        ...stored,
        items_done: 5,
        items_planned: 0,
        rows_written: 2,
        llm_calls: 3,
        spent_usd: 0.0021,
        partial_failures: 1,
        detail: "",
      },
    });
    const panel = open("profile_consolidation");
    expect(listed(panel)).toEqual([
      // A pass that stated no plan reads 0 there: the done count alone.
      ["Items", "5"],
      ["Rows written", "2"],
      ["Model calls", "3"],
      ["Spend", "$0.0021"],
      ["Partial failures", "1"],
    ]);
    expect(within(panel).getByText("Partial failures")).toHaveClass("text-warn");
    expect(within(panel).getByText("Partial failures").nextElementSibling).toHaveClass("text-warn");
    expect(within(panel).getByText("Model calls")).not.toHaveClass("text-warn");
  });

  it("a detail that is not a JSON object is shown as text", async () => {
    // Cut by the server, a list and a bare value.
    for (const detail of ['{"read": 40, "purg', "[1, 2]", "7"]) {
      await show({ knowledge_retired_purge: { ...stored, detail } });
      const panel = open("knowledge_retired_purge");
      expect(listed(panel)).toEqual([["Detail", detail]]);
      expect(within(panel).getByText(detail)).toHaveClass("font-mono", "whitespace-pre-wrap");
      cleanup();
    }
  });

  it("a pass this process ran lists its outcome, and a stored pass never an older one", async () => {
    await show({
      embedding_worker: {
        ...on,
        state: "healthy",
        source: "registry",
        last_outcome: { embedded: 12, skipped: 0 },
        // A stored pass's detail is not this pass's.
        detail: JSON.stringify({ stale: 1 }),
      },
      erasure_recovery: {
        ...stored,
        items_done: 0,
        rows_written: 0,
        detail: "",
        last_outcome: { old: 1 },
      },
      // A row that names no source has no outcome to list.
      audit_verifier: { ...on, state: "healthy", last_outcome: { old: 1 }, detail: JSON.stringify({ old: 1 }) },
      // After a failed pass the registry still holds the outcome of the last one that succeeded.
      entity_extractor: {
        ...on,
        state: "degraded",
        source: "registry",
        last_pass_status: "failed",
        consecutive_failures: 1,
        last_error: "RuntimeError: down",
        last_outcome: { old: 1 },
      },
    });
    expect(listed(open("embedding_worker"))).toEqual([
      ["embedded", "12"],
      ["skipped", "0"],
    ]);
    expect(listed(open("erasure_recovery"))).toEqual([
      ["Items", "0"],
      ["Rows written", "0"],
    ]);
    expect(details("audit_verifier")).toBeNull();
    expect(details("entity_extractor")).toBeNull();
    expect(screen.queryByText("old")).toBeNull();
    expect(screen.queryByText("stale")).toBeNull();
  });

  it("a failing row sent without its error text shows the kind of the failure and where the text is", async () => {
    await show({
      // The server sends the text only to a caller every org admits; the kind to everyone.
      embedding_worker: {
        ...stored,
        state: "degraded",
        last_pass_status: "failed",
        consecutive_failures: 2,
        last_error_kind: "BackendUnavailableError",
        detail: JSON.stringify({ embedded: 3 }),
      },
      // A pass this process ran and that failed: the outcome is an older pass's.
      entity_extractor: {
        ...on,
        state: "degraded",
        source: "registry",
        last_pass_status: "failed",
        consecutive_failures: 1,
        last_error_kind: "RuntimeError",
        last_outcome: { old: 1 },
      },
      // The text, where the server sent it, is the line.
      audit_verifier: {
        ...stored,
        state: "degraded",
        last_error: "ConnectionError: refused",
        last_error_kind: "ConnectionError",
      },
      // A healthy row draws no error line.
      erasure_recovery: { ...stored, last_error_kind: "RuntimeError" },
    });
    const inLog = "the error's text is in the server log";
    expect(cells("embedding_worker")[2]).toHaveTextContent(`Error: BackendUnavailableError · ${inLog}`);
    expect(listed(open("embedding_worker"))).toEqual([["embedded", "3"]]);
    expect(cells("entity_extractor")[2]).toHaveTextContent(`Error: RuntimeError · ${inLog}`);
    expect(details("entity_extractor")).toBeNull();
    expect(screen.queryByText("old")).toBeNull();
    // The note is words in the muted tone, beside a class set in the error's tone.
    expect(within(cells("embedding_worker")[2]).getByText(`· ${inLog}`)).toHaveClass("text-text-muted");
    expect(cells("audit_verifier")[2]).toHaveTextContent("Error: ConnectionError: refused");
    expect(cells("audit_verifier")[2]).not.toHaveTextContent(inLog);
    expect(cells("erasure_recovery")[2]).not.toHaveTextContent("Error:");
  });

  it("counts read as sentences for a worker the page knows and as pairs for any other, once", async () => {
    const counts = { lag_seconds: 7200, pending_windows: 2, windows_closed: 3 };
    await show({
      audit_verifier: { ...stored, counts, detail: JSON.stringify({ ...counts, checked: 9 }) },
      embedding_worker: { ...stored, counts: { queue_depth: 7 } },
    });
    const audit = open("audit_verifier");
    // A count a sentence says is not an outcome row as well.
    expect(listed(audit)).toEqual([["checked", "9"]]);
    expect(audit).toHaveTextContent(
      /^checked9The tamper check trails by 2 hr; 2 windows wait\.3 windows closed in the last pass\.$/,
    );
    const embedding = open("embedding_worker");
    expect(embedding).toHaveTextContent(/^queue_depth: 7$/);
    expect(within(embedding).getByText("queue_depth")).toHaveClass("font-mono");
  });

  it("a pass this process ran lists its outcome whole, and the stored counts under their own name", async () => {
    // `counts` are the newest stored pass's. On a row whose pass this process ran, that
    // stored pass is the row's pass once it is written and the one before it until then.
    const counts = { lag_seconds: 7200, pending_windows: 2, windows_closed: 3 };
    const ran = { ...on, state: "healthy", source: "registry" };
    await show({
      audit_verifier: { ...ran, last_outcome: { rows_checked: 10, windows_closed: 5 }, counts },
      // Nothing of its own pass to list: the stored counts open the panel.
      embedding_worker: { ...ran, last_outcome: {}, counts: { queue_depth: 7 } },
    });
    const panel = open("audit_verifier");
    // A key the counts hold too stays an outcome row: the two can be of different passes.
    expect(listed(panel)).toEqual([
      ["rows_checked", "10"],
      ["windows_closed", "5"],
    ]);
    expect(panel).toHaveTextContent(
      /^rows_checked10windows_closed5The newest stored pass:The tamper check trails by 2 hr; 2 windows wait\.3 windows closed in the last pass\.$/,
    );
    expect(open("embedding_worker")).toHaveTextContent(/^The newest stored pass:queue_depth: 7$/);
  });

  it("Details open and close, and say so", async () => {
    await show({ embedding_worker: { ...stored, items_done: 3 } });
    const button = details("embedding_worker")!;
    expect(button).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByText("Items")).toBeNull();
    fireEvent.click(button);
    expect(button).toHaveAttribute("aria-expanded", "true");
    expect(screen.getByText("Items")).toBeInTheDocument();
    fireEvent.click(button);
    expect(button).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByText("Items")).toBeNull();
  });

  it("no pass, or nothing to list, draws no Details button", async () => {
    await show({
      embedding_worker: { enabled: true, effective: true, interval_seconds: 30, state: "waiting", source: null },
      audit_verifier: { ...on, state: "healthy", source: "registry", last_outcome: {} },
      // An outcome whose values all give no row lists nothing either.
      erasure_recovery: { ...on, state: "healthy", source: "registry", last_outcome: { note: "", last: null } },
    });
    expect(cells("embedding_worker")[2]).toHaveTextContent(/^Last passNo pass reported yet$/);
    expect(cells("audit_verifier")[2]).toHaveTextContent(/^Last passLast ran /);
    expect(screen.queryByRole("button", { name: "Details" })).toBeNull();
  });

  it("the open panel and the mode badge are axe-clean", async () => {
    const { container } = await show({
      knowledge_retired_purge: {
        ...stored,
        description: "Purges the versions of documents that were replaced or removed.",
        items_done: 40,
        items_planned: 40,
        rows_written: 0,
        partial_failures: 1,
        detail: JSON.stringify({ read: 40, purged: 35, batch_ms: 12 }),
      },
      audit_verifier: { ...stored, counts: { lag_seconds: 7200, pending_windows: 2, windows_closed: 3, checked: 9 } },
      pg_delivery: {
        ...off,
        disabled_detail: MODE_OFF,
        outside_mode: "postgres",
        last_run_at: recent,
        source: "store",
        items_done: 1,
      },
    });
    fireEvent.click(screen.getByRole("button", { name: "Show 1 disabled worker" }));
    for (const name of ["knowledge_retired_purge", "audit_verifier", "pg_delivery"]) open(name);
    expect(cells("pg_delivery")[1]).toHaveTextContent(/^StatusNot run in this mode$/);
    expect(await axeViolations(container)).toEqual([]);
  });
});

describe("Health tabs", () => {
  // Two tabs, one per question a reader brings: "Is it working" holds the workers, the
  // projection failures and the repairs; "Is it good" the extraction quality, the operation
  // mix, the namespace's memory and the consolidations. A section for the org or the platform
  // follows its endpoint's gate (workers.status: PLATFORM_ADMIN; ops.health and the
  // projection failures: ORG_ADMIN) and is hidden from a role that cannot read it.
  const as = (roles: string[]) =>
    useStore.setState({
      identity: { org: "dev", namespace: "team-a", agent: "loom-ui" },
      whoami: { authenticated: true, subject: "o@example.com", org: "dev", roles },
    });
  const healthy = { enabled: true, effective: true, interval_seconds: 30, last_run_at: recent, state: "healthy" };
  const paths = () => vi.mocked(fetch).mock.calls.map((c) => String(c[0]));
  const tab = (name: string) => screen.getByRole("tab", { name });
  const heading = (name: string) => screen.queryByRole("heading", { name, level: 2 });
  const settle = () => new Promise((r) => setTimeout(r, 20));
  beforeEach(() => respond({ rows: [], workers: {} }));
  afterEach(() => {
    cleanup(); // unmount before identity goes null under it
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
    window.history.replaceState(null, "", "/");
    useStore.setState({ whoami: null, identity: null, myNamespaces: null });
  });

  it("has two tabs, one per question", () => {
    as(["PLATFORM_ADMIN"]);
    render(<Health />);
    expect(screen.getAllByRole("tab").map((t) => t.textContent)).toEqual(["Is it working", "Is it good"]);
  });

  it("shows the namespace's section to a role that cannot read it, with why, and reads nothing for it", async () => {
    as(["VIEWER"]);
    // list_mine never answers: the role is still loading.
    vi.stubGlobal(
      "fetch",
      vi.fn(() => new Promise(() => {})),
    );
    render(<Health />);
    // A viewer sees neither the workers nor the projection failures: it opens on Is it good.
    expect(tab("Is it good")).toHaveAttribute("aria-selected", "true");
    const section = screen.getByRole("region", { name: "This namespace's memory" });
    expect(await within(section).findByText("Your role on this namespace is still loading.")).toBeInTheDocument();
    expect(paths().some((u) => u.includes("memory.health"))).toBe(false);
    cleanup();
    // list_mine read, no grant here: the role it needs.
    respond({ rows: [], workers: {} });
    useStore.setState({ myNamespaces: [] });
    render(<Health />);
    expect(await screen.findByText("Needs viewer on team-a. An admin of it can grant that.")).toBeInTheDocument();
    expect(paths().some((u) => u.includes("memory.health"))).toBe(false);
  });

  it("an ADMIN claim sees neither the workers, the projection failures nor the operation mix", async () => {
    as(["ADMIN"]);
    render(<Health />);
    // Its Is it working holds the repairs alone, so it opens on what the namespace stores.
    expect(tab("Is it good")).toHaveAttribute("aria-selected", "true");
    expect(heading("Extraction quality")).toBeInTheDocument();
    expect(heading("How agents use memory")).toBeNull();
    fireEvent.mouseDown(tab("Is it working"));
    expect(heading("Repairs")).toBeInTheDocument();
    expect(heading("Background workers")).toBeNull();
    expect(heading("Writes not fully indexed")).toBeNull();
    await settle();
    expect(paths().some((u) => /workers\.status|projection_failures/.test(u))).toBe(false);
  });

  it("an ORG_ADMIN claim opens on the projection failures, without the workers, and never reads workers.status", async () => {
    as(["ORG_ADMIN"]);
    render(<Health />);
    expect(tab("Is it working")).toHaveAttribute("aria-selected", "true");
    expect(heading("Writes not fully indexed")).toBeInTheDocument();
    expect(heading("Background workers")).toBeNull();
    fireEvent.mouseDown(tab("Is it good"));
    expect(heading("How agents use memory")).toBeInTheDocument();
    await settle();
    expect(paths().some((u) => u.includes("workers.status"))).toBe(false);
  });

  it("reads the open tab's sections alone: Is it good reads nothing until it opens", async () => {
    as(["PLATFORM_ADMIN"]);
    render(<Health />);
    await settle();
    expect(paths()).toEqual(expect.arrayContaining(["/v1/admin/workers.status", "/v1/ops.projection_failures.list"]));
    const good = /learnings\.quality|ops\.health|memory\.health|consolidations\.list/;
    expect(paths().filter((u) => good.test(u))).toEqual([]);
    fireEvent.mouseDown(tab("Is it good"));
    await settle();
    expect(paths()).toEqual(expect.arrayContaining(["/v1/learnings.quality", "/v1/consolidations.list"]));
  });

  it("with every worker healthy and no projection failure, Is it working is two one-line all-clears and folded repairs", async () => {
    as(["PLATFORM_ADMIN"]);
    respond({ rows: [], workers: { embedding_worker: healthy } });
    render(<Health />);
    expect(tab("Is it working")).toHaveAttribute("aria-selected", "true");
    expect(await screen.findByText("All systems running")).toBeInTheDocument();
    expect(screen.queryByRole("table", { name: "Workers" })).toBeNull();
    expect(await screen.findByText("No write here is waiting on a projection.")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Retry failures" })).toBeNull();
    expect(screen.getByRole("button", { name: "Repairs" })).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByRole("button", { name: "Apply expiries now" })).toBeNull();
    // The fold opens the table and closes it again.
    const fold = screen.getByRole("button", { name: "Workers (1)" });
    expect(fold).toHaveAttribute("aria-expanded", "false");
    fireEvent.click(fold);
    expect(fold).toHaveAttribute("aria-expanded", "true");
    expect(screen.getByRole("table", { name: "Workers" })).toHaveTextContent("embedding_worker");
    fireEvent.click(fold);
    expect(screen.queryByRole("table", { name: "Workers" })).toBeNull();
    expect(screen.queryByText(NEEDS_PLATFORM_ADMIN)).toBeNull();
  });

  it("a worker with an issue keeps the table open, with no fold", async () => {
    as(["PLATFORM_ADMIN"]);
    respond({ rows: [], workers: { embedding_worker: { ...healthy, state: "stalled" } } });
    render(<Health />);
    expect(await screen.findByText("embedding_worker")).toBeInTheDocument();
    expect(screen.getByText("1 issue")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: FOLD })).toBeNull();
  });

  it.each([
    ["workers", "Is it working", "Background workers"],
    ["projections", "Is it working", "Writes not fully indexed"],
    ["extraction", "Is it good", "Extraction quality"],
    ["opmix", "Is it good", "How agents use memory"],
    ["namespace", "Is it good", "This namespace's memory"],
  ])("?tab=%s opens %s scrolled to its section", (value, tabName, title) => {
    as(["PLATFORM_ADMIN"]);
    window.history.replaceState(null, "", `/admin/health?tab=${value}`);
    const scrolled = vi.spyOn(Element.prototype, "scrollIntoView");
    render(<Health />);
    expect(tab(tabName)).toHaveAttribute("aria-selected", "true");
    expect(scrolled.mock.contexts).toEqual([screen.getByRole("region", { name: title })]);
  });

  it("?tab=consolidations scrolls to the section once the namespace's run shows it", async () => {
    as(["VIEWER"]);
    const run = { run_id: "r1", status: "written", source_memory_keys: [], ran_at: "2000-01-01 00:00:00" };
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: unknown) => ({
        ok: true,
        json: async () => ({ rows: String(url).endsWith("/consolidations.list") ? [run] : [] }),
      })),
    );
    window.history.replaceState(null, "", "/admin/health?tab=consolidations");
    const scrolled = vi.spyOn(Element.prototype, "scrollIntoView");
    render(<Health />);
    const section = await screen.findByRole("region", { name: "Merged memories" });
    expect(scrolled.mock.contexts).toEqual([section]);
  });

  it("?tab=repairs opens the repairs, which are folded otherwise", () => {
    as(["VIEWER"]);
    window.history.replaceState(null, "", "/admin/health?tab=repairs");
    render(<Health />);
    expect(tab("Is it working")).toHaveAttribute("aria-selected", "true");
    expect(screen.getByRole("button", { name: "Repairs" })).toHaveAttribute("aria-expanded", "true");
    expect(screen.getByRole("button", { name: "Apply expiries now" })).toBeInTheDocument();
    cleanup();
    window.history.replaceState(null, "", "/admin/health");
    render(<Health />);
    fireEvent.mouseDown(tab("Is it working"));
    expect(screen.getByRole("button", { name: "Repairs" })).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByRole("button", { name: "Apply expiries now" })).toBeNull();
  });

  it("the tab picked rides the address, the opening one as none; a value naming neither tab nor section opens on it", () => {
    as(["PLATFORM_ADMIN"]);
    // Another page's tab rides a navigation here.
    window.history.replaceState(null, "", "/admin/health?tab=explore");
    const scrolled = vi.spyOn(Element.prototype, "scrollIntoView");
    render(<Health />);
    expect(tab("Is it working")).toHaveAttribute("aria-selected", "true");
    fireEvent.mouseDown(tab("Is it good"));
    expect(new URLSearchParams(window.location.search).get("tab")).toBe("good");
    fireEvent.mouseDown(tab("Is it working"));
    expect(new URLSearchParams(window.location.search).get("tab")).toBeNull();
    cleanup();
    window.history.replaceState(null, "", "/admin/health?tab=good");
    render(<Health />);
    expect(tab("Is it good")).toHaveAttribute("aria-selected", "true");
    expect(scrolled).not.toHaveBeenCalled();
  });

  it("keeps the open repairs across a switch to a namespace the role cannot repair, each repair unavailable", async () => {
    as(["VIEWER"]);
    useStore.setState({
      myNamespaces: [
        { namespace: "team-a", role: "admin", visibility: "private", description: "", joined_at: "", is_new: false },
        { namespace: "team-b", role: "viewer", visibility: "private", description: "", joined_at: "", is_new: false },
      ],
    });
    render(<Health />);
    fireEvent.mouseDown(tab("Is it working"));
    fireEvent.click(screen.getByRole("button", { name: "Repairs" }));
    expect(screen.getByRole("button", { name: "Apply expiries now" })).not.toHaveAttribute("aria-disabled");
    act(() => useStore.setState({ identity: { org: "dev", namespace: "team-b", agent: "loom-ui" } }));
    expect(tab("Is it working")).toHaveAttribute("aria-selected", "true");
    expect(screen.getByRole("button", { name: "Repairs" })).toHaveAttribute("aria-expanded", "true");
    const reason = "Needs admin on team-b. An admin of it can grant that.";
    const sweep = screen.getByRole("button", { name: "Apply expiries now" });
    expect(sweep).toHaveAttribute("aria-disabled", "true");
    expect(sweep).toHaveAccessibleDescription(reason);
    expect(screen.getByRole("button", { name: "Roll back" })).toHaveAccessibleDescription(reason);
    expect(screen.getByLabelText("Extractor")).toBeDisabled();
    expect(screen.getByLabelText("As of")).toBeDisabled();
    for (const name of [
      "Apply expiries now",
      "Re-embed stale vectors",
      "Roll back",
      "Remove facts",
      "Download snapshot",
      "Restore a snapshot",
    ])
      fireEvent.click(screen.getByRole("button", { name }));
    await settle();
    expect(
      paths().some((u) =>
        /memory\.sweep_expired|memory\.reindex|namespace\.rollback|facts\.expire_by_adapter|namespace\.snapshot|namespace\.restore/.test(
          u,
        ),
      ),
    ).toBe(false);
  });

  it("the keys a rollback of one namespace holds leave the repairs when the namespace is switched", async () => {
    as(["VIEWER"]);
    useStore.setState({
      myNamespaces: [
        { namespace: "team-a", role: "admin", visibility: "private", description: "", joined_at: "", is_new: false },
        { namespace: "team-b", role: "admin", visibility: "private", description: "", joined_at: "", is_new: false },
      ],
    });
    const plan = {
      reinstate: 1,
      remove: 0,
      truncated: false,
      held: [{ memory_key: "metric/net_revenue/definition", suite: "finance", revision: 3 }],
      held_total: 1,
    };
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: unknown) => ({
        ok: true,
        json: async () => (String(url).includes("namespace.rollback") ? plan : { rows: [], workers: {} }),
      })),
    );
    window.history.replaceState(null, "", "/admin/health?tab=repairs");
    render(<Health />);
    fireEvent.change(screen.getByLabelText("As of"), { target: { value: "2000-01-02T03:04" } });
    fireEvent.click(screen.getByRole("button", { name: "Roll back" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("holds 1 of these memories");
    act(() => useStore.setState({ identity: { org: "dev", namespace: "team-b", agent: "loom-ui" } }));
    expect(screen.getByRole("button", { name: "Repairs" })).toHaveAttribute("aria-expanded", "true");
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });
});

describe("parseOpMix", () => {
  const good = {
    window_days: 7,
    counts: { read: 40, create: 10 },
    writes: 10,
    reads_per_write: 4,
    update_share: 0,
    agents: 2,
    top: [{ operation: "memory.search", count: 30, class: "read" }],
  };

  it("keeps a well-formed op_mix block", () => {
    expect(parseOpMix(good)).toEqual(good);
  });

  it("is null when the block or a headline number is missing", () => {
    expect(parseOpMix(null)).toBeNull();
    expect(parseOpMix([])).toBeNull();
    expect(parseOpMix({ ...good, window_days: "7" })).toBeNull();
    expect(parseOpMix({ counts: {} })).toBeNull();
  });

  it("drops malformed counts and top entries and reads absent ratios as null", () => {
    const { window_days, writes, agents, update_share } = good;
    expect(parseOpMix({ window_days, writes, agents, update_share, counts: { read: "40", create: 10 } })).toEqual({
      window_days,
      writes,
      agents,
      update_share,
      counts: { create: 10 },
      reads_per_write: null,
      top: [],
    });
    expect(parseOpMix({ ...good, top: [5, { operation: "memory.get", count: "3", class: "read" }] })?.top).toEqual([]);
  });
});

describe("Extraction quality Refresh", () => {
  // Refresh goes through the org-keyed effect: a refresh still in flight when the org
  // switches is dropped, never rendered over the new org's rows.
  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
    useStore.setState({ whoami: null, identity: null });
  });

  it("drops a refresh answer that lands after an org switch", async () => {
    const qualityRow = (namespace: string) => ({ namespace, pending: 1, promoted: 0, rejected: 0, approve_ratio: 0 });
    let releaseStale: (rows: unknown) => void = () => {};
    let qualityCalls = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init?: RequestInit) => {
        if (url !== "/v1/learnings.quality") return { ok: true, json: async () => ({ rows: [] }) };
        qualityCalls += 1;
        const body: unknown = JSON.parse(String(init?.body));
        const org = typeof body === "object" && body !== null && "org" in body ? String(body.org) : "";
        if (qualityCalls === 2) {
          const rows = await new Promise((resolve) => {
            releaseStale = resolve;
          });
          return { ok: true, json: async () => ({ rows }) };
        }
        return { ok: true, json: async () => ({ rows: [qualityRow(`${org}-ns`)] }) };
      }),
    );
    useStore.setState({
      identity: { org: "dev", namespace: "team-a", agent: "loom-ui" },
      whoami: { authenticated: true, subject: "v@example.com", org: "dev", roles: ["VIEWER"] },
    });
    render(<Health />);
    await waitFor(() => expect(screen.getByText("dev-ns")).toBeInTheDocument());

    fireEvent.click(screen.getByRole("button", { name: /Refresh/ }));
    await waitFor(() => expect(qualityCalls).toBe(2));
    act(() => useStore.setState({ identity: { org: "acme", namespace: "team-a", agent: "loom-ui" } }));
    await waitFor(() => expect(screen.getByText("acme-ns")).toBeInTheDocument());

    await act(async () => releaseStale([qualityRow("dev-stale")]));
    expect(screen.getByText("acme-ns")).toBeInTheDocument();
    expect(screen.queryByText("dev-stale")).not.toBeInTheDocument();
  });
});

describe("OpMixPanel", () => {
  // A check the server ran but could not compute is a failure with a reason, not the
  // "needs an org-admin token" state a refused request reads as.
  beforeEach(() =>
    useStore.setState({
      identity: { org: "dev", namespace: "team-a", agent: "loom-ui" },
      whoami: { authenticated: true, subject: "o@example.com", org: "dev", roles: ["ORG_ADMIN"] },
    }),
  );
  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
    useStore.setState({ whoami: null, identity: null });
  });
  const opMix = (over: Record<string, unknown>) => ({
    checks: [{ name: "op_mix", status: "ok", detail: "", data: {}, repair: "", ...over }],
    overall: "ok",
  });

  it("shows a failed check's detail and repair instead of the org-admin text", async () => {
    respond(opMix({ status: "fail", detail: "boom", repair: "check loom.agent_events" }));
    render(<OpMixPanel />);
    expect(await screen.findByText("Operation mix check failed")).toBeInTheDocument();
    expect(screen.getByText(/boom/)).toHaveTextContent("boom — check loom.agent_events");
    expect(screen.queryByText(/org-admin/)).not.toBeInTheDocument();
  });

  it("says an answer without its op_mix check is a failed read", async () => {
    respond({ checks: [{ name: "clickhouse_parts", status: "ok", detail: "", data: {}, repair: "" }], overall: "ok" });
    render(<OpMixPanel />);
    expect(await screen.findByText("Couldn't load the operation mix")).toBeInTheDocument();
    expect(screen.queryByText("Operation mix unavailable")).toBeNull();
  });

  it("reads a refused request as unavailable", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response(JSON.stringify({ detail: "forbidden" }), { status: 403 })),
    );
    render(<OpMixPanel />);
    expect(await screen.findByText("Operation mix unavailable")).toBeInTheDocument();
  });

  it("over a failed check, the badge names the scope that check was read for while a toggle reads", async () => {
    let calls = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => {
        calls += 1;
        if (calls > 1) return new Promise(() => {});
        return new Response(JSON.stringify(opMix({ status: "fail", detail: "boom" })), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      }),
    );
    render(<OpMixPanel />);
    expect(await screen.findByText("Operation mix check failed")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Whole org" }));
    await waitFor(() => expect(calls).toBe(2));
    expect(screen.queryByText("org · dev")).toBeNull();
  });

  it("a failed org-wide read keeps the scope toggle, so the reader can go back to the namespace", async () => {
    const report = opMix({
      detail: "healthy mix",
      data: { window_days: 7, writes: 10, agents: 2, counts: { create: 10, read: 40 }, top: [] },
    });
    vi.stubGlobal(
      "fetch",
      vi.fn(async (_url: string, init?: RequestInit) =>
        !("namespace" in JSON.parse(String(init?.body)))
          ? new Response("down", { status: 503 })
          : new Response(JSON.stringify(report), { status: 200, headers: { "Content-Type": "application/json" } }),
      ),
    );
    render(<OpMixPanel />);
    expect(await screen.findByText("healthy mix")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Whole org" }));
    expect(await screen.findByText("Couldn't load the operation mix")).toBeInTheDocument();
    // The badge names the scope of what is shown: the org read that failed.
    expect(screen.getByText("org · dev")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "This namespace" }));
    expect(await screen.findByText("healthy mix")).toBeInTheDocument();
  });

  it("renders a computed check's report", async () => {
    respond(
      opMix({
        detail: "healthy mix",
        data: { window_days: 7, writes: 10, agents: 2, counts: { create: 10, read: 40 }, top: [] },
      }),
    );
    render(<OpMixPanel />);
    expect(await screen.findByText("healthy mix")).toBeInTheDocument();
    expect(screen.getByText(/last 7 d · 50 calls · 2 agents/)).toBeInTheDocument();
    expect(screen.queryByText("Operation mix check failed")).not.toBeInTheDocument();
  });
});

describe("WorkersPanel count, times and failure", () => {
  beforeEach(() => useStore.setState({ whoami: { authenticated: false } }));
  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
    useStore.setState({ whoami: null });
  });
  const worker = {
    enabled: true,
    effective: true,
    interval_seconds: 30,
    last_run_at: recent,
    last_duration_ms: 420,
    consecutive_failures: 0,
    last_pass_status: "ok",
    state: "healthy",
  };

  it("counts the workers shown at the end of the toolbar, and shows the last pass as a list time", async () => {
    respond({ workers: { embedding_worker: worker, erasure_recovery: worker } });
    await renderListed();
    await waitFor(() => expect(screen.getByText("embedding_worker")).toBeInTheDocument());
    const bar = document.querySelector<HTMLElement>('[role="group"][aria-label="Workers status"]');
    expect(bar).toHaveTextContent("2 workers");
    expect(within(bar!).getByRole("button", { name: /Refresh/ })).toBeInTheDocument();
    expect(screen.getAllByText("just now")[0].tagName).toBe("TIME");
  });

  it("says a failed read failed, with Retry, never 'No workers reporting'", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response(JSON.stringify({ detail: "down" }), { status: 503 })),
    );
    render(<WorkersPanel />);
    expect(await screen.findByText("Couldn't load workers")).toBeInTheDocument();
    expect(screen.queryByText("No workers reporting")).toBeNull();
    expect(document.querySelector('[role="group"][aria-label="Workers status"]')).not.toHaveTextContent(/worker/);
    respond({ workers: { embedding_worker: worker } });
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    fireEvent.click(await screen.findByRole("button", { name: FOLD }));
    expect(screen.getByText("embedding_worker")).toBeInTheDocument();
  });
});

describe("Extraction quality failure", () => {
  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
    useStore.setState({ whoami: null, identity: null });
  });

  it("says a failed read failed, with Retry", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        url === "/v1/learnings.quality"
          ? new Response(JSON.stringify({ detail: "down" }), { status: 503 })
          : new Response(JSON.stringify({ rows: [] }), { status: 200 }),
      ),
    );
    useStore.setState({
      identity: { org: "dev", namespace: "team-a", agent: "loom-ui" },
      whoami: { authenticated: true, subject: "v@example.com", org: "dev", roles: ["VIEWER"] },
    });
    render(<Health />);
    expect(await screen.findByText("Couldn't load extraction quality")).toBeInTheDocument();
    respond({ rows: [{ namespace: "dev-ns", pending: 1, promoted: 0, rejected: 0, approve_ratio: 0 }] });
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(screen.getByText("dev-ns")).toBeInTheDocument());
  });
});
