import { act, cleanup, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("../../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api")>()),
  listConsolidations: vi.fn(),
  getMemoryById: vi.fn(),
}));
import { getMemoryById, listConsolidations, type ConsolidationRunRow, type MemoryById } from "../../api";
import { useStore } from "../../lib/state";
import { axeViolations } from "../../test/axe";
import { ConsolidationsPanel } from "./Health";

// Health's consolidations section (Merged memories): what a run's row says of its status
// and of why it failed or was skipped, what its Details list, how the memory a run wrote
// opens in the drawer, and what the panel says of an empty and of a cut list.

/** What the server answers for a run that wrote no summary. */
const NIL = "00000000-0000-0000-0000-000000000000";
const WROTE_ID = "0b0e7a52-3c1d-4f6e-9a57-2f4d8f0c6a11";
const OTHER_ID = "9c8b7a65-4d3e-4f2a-b1c0-d9e8f7a6b5c4";

const run = (over: Partial<ConsolidationRunRow> = {}): ConsolidationRunRow => ({
  run_id: "run-1",
  memory_type: "semantic",
  source_memory_ids: [],
  source_memory_keys: [],
  cluster_size: 2,
  cluster_cohesion: 0.93,
  output_memory_key: "",
  output_memory_id: NIL,
  llm_provider: "",
  llm_model: "",
  tokens_in: 0,
  tokens_out: 0,
  duration_ms: 40,
  status: "written",
  failure_reason: "",
  ran_at: "2026-01-08 10:00:00",
  ...over,
});

const keys = (n: number) => Array.from({ length: n }, (_, i) => `city/${i + 1}`);

/** A run that merged `n` memories into `home_city` and wrote it as `id`. */
const written = (n = 2, id = WROTE_ID, over: Partial<ConsolidationRunRow> = {}) =>
  run({
    source_memory_ids: keys(n).map((k) => `id-${k}`),
    source_memory_keys: keys(n),
    cluster_size: n,
    output_memory_key: "home_city",
    output_memory_id: id,
    llm_provider: "fake",
    llm_model: "fake-llm-1",
    ...over,
  });

const ROW: MemoryById = {
  found: true,
  memory_id: WROTE_ID,
  namespace: "ns",
  agent: "claude-code",
  user_id: "u-7",
  session_id: "s-9",
  memory_key: "home_city",
  value: "",
  version: 1,
  pinned: false,
  created_at: null,
};

/** The panel with `rows` on screen; the table's body rows, in order. */
async function shown(rows: ConsolidationRunRow[]) {
  vi.mocked(listConsolidations).mockResolvedValue({ rows });
  const view = render(<ConsolidationsPanel />);
  const table = await screen.findByRole("table", { name: "Consolidation runs" });
  return { ...view, rows: within(table).getAllByRole("row").slice(1) };
}

const details = (row: HTMLElement) => within(row).getByRole("button", { name: "Details" });
/** The value drawn beside `label` in an open Details panel. */
const valueOf = (row: HTMLElement, label: string) =>
  within(row).getByText(label, { selector: "dt" }).nextElementSibling;

describe("The consolidations panel", () => {
  beforeEach(() => {
    useStore.setState({
      authed: true,
      whoami: { authenticated: true, subject: "alice", org: "dev", roles: ["viewer"] },
      identity: { org: "dev", namespace: "ns", agent: "loom-ui" },
      deniedNamespace: null,
      inspectedMemoryKey: null,
      inspectedAgent: "",
      inspectedOwner: null,
    });
    vi.mocked(getMemoryById).mockResolvedValue(ROW);
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  // Fails when a skipped run is a neutral badge with the stored word, or when the reason
  // the server gave for leaving the cluster alone is not on its row.
  it("a skipped run reads Skipped with its reason on its row", async () => {
    const reason = "a required regression suite covers one of its keys";
    const { rows } = await shown([run({ status: "skipped", failure_reason: reason })]);
    const [status, key] = within(rows[0]).getAllByRole("cell");
    expect(within(status).getByText("Skipped")).toBeVisible();
    expect(within(status).queryByText("skipped")).toBeNull();
    // Muted: the danger colour is a failed run's.
    expect(within(key).getByText(reason)).toHaveClass("text-text-muted");
    expect(within(key).getByText(reason)).not.toHaveClass("text-danger");
    // The read asks for as many runs as the cut sentence names.
    expect(vi.mocked(listConsolidations).mock.calls[0]).toEqual([
      { org: "dev", namespace: "ns" },
      expect.objectContaining({ limit: 50 }),
    ]);
  });

  // Fails when a long reason is laid out whole in its row, or when no place shows all of it.
  it("a failed run shows its reason on one line and whole under Why", async () => {
    const reason = "lossy-".repeat(70).slice(0, 400);
    const { rows } = await shown([run({ status: "failed", failure_reason: reason })]);
    const [status, key] = within(rows[0]).getAllByRole("cell");
    expect(within(status).getByText("Failed")).toBeVisible();
    const line = within(key).getByText(`${reason.slice(0, 200)}…`);
    expect(line).toHaveClass("text-danger");
    // A cut line is a tab stop: its tooltip holds the rest.
    expect(line).toHaveAttribute("tabindex", "0");
    expect(within(rows[0]).queryByText(reason)).toBeNull();

    await userEvent.click(details(rows[0]));
    expect(valueOf(rows[0], "Why")).toHaveTextContent(reason);
  });

  // Fails when the merged keys are a count, when a long list is drawn whole, or when the
  // memory the run wrote and the model that merged are not named.
  it("Details lists what a written run merged, what it wrote and its model", async () => {
    const { rows } = await shown([written(12)]);
    await userEvent.click(details(rows[0]));
    const merged = valueOf(rows[0], "Merged memories") as HTMLElement;
    expect(
      within(merged)
        .getAllByRole("listitem")
        .map((li) => li.textContent),
    ).toEqual(keys(10));
    expect(within(merged).getByText("and 2 more")).toBeVisible();
    expect(within(rows[0]).queryByText("Not merged")).toBeNull();
    const wrote = valueOf(rows[0], "Wrote") as HTMLElement;
    expect(wrote).toHaveTextContent(WROTE_ID);
    expect(within(wrote).getByRole("button", { name: "Open memory home_city" })).toHaveTextContent("Open memory");
    expect(valueOf(rows[0], "Model")).toHaveTextContent("fake-llm-1");
    // A written run with no reason has no Why row.
    expect(within(rows[0]).queryByText("Why")).toBeNull();
  });

  // Fails when a run that merged nothing is said to have merged its memories, or when the
  // nil id of a run that wrote nothing is drawn as a memory to open.
  it("a failed run's memories are listed as Not merged, with no Wrote row", async () => {
    const { rows } = await shown([
      run({ status: "failed", failure_reason: "LLMError", source_memory_keys: keys(2), cluster_size: 2 }),
    ]);
    await userEvent.click(details(rows[0]));
    const left = valueOf(rows[0], "Not merged") as HTMLElement;
    expect(
      within(left)
        .getAllByRole("listitem")
        .map((li) => li.textContent),
    ).toEqual(keys(2));
    expect(within(left).queryByText(/and \d+ more/)).toBeNull();
    expect(within(rows[0]).queryByText("Merged memories")).toBeNull();
    expect(within(rows[0]).queryByText("Wrote")).toBeNull();
    expect(within(rows[0]).queryByText("Model")).toBeNull();
    expect(within(rows[0]).queryByRole("button", { name: /Open memory/ })).toBeNull();
  });

  // Fails when the lines are told apart by their key: a merge reads every session of its
  // user, so one run can answer the same key twice.
  it("a key merged from two sessions is listed twice", async () => {
    const { rows } = await shown([written(3, WROTE_ID, { source_memory_keys: ["city", "city", "town"] })]);
    const errors = vi.spyOn(console, "error");
    await userEvent.click(details(rows[0]));
    const merged = valueOf(rows[0], "Merged memories") as HTMLElement;
    const lines = within(merged)
      .getAllByRole("listitem")
      .map((li) => li.textContent);
    const duplicates = errors.mock.calls.filter((call) => call.map(String).join(" ").includes("same key"));
    errors.mockRestore();
    expect(lines).toEqual(["city", "city", "town"]);
    expect(duplicates).toEqual([]);
  });

  // Fails when the panel is open at load, or when the button does not say whether it is.
  it("Details opens and closes, and says so", async () => {
    const { rows } = await shown([written()]);
    const button = details(rows[0]);
    expect(button).toHaveAttribute("aria-expanded", "false");
    expect(within(rows[0]).queryByText("Merged memories")).toBeNull();
    await userEvent.click(button);
    expect(button).toHaveAttribute("aria-expanded", "true");
    expect(within(rows[0]).getByText("Merged memories")).toBeVisible();
    await userEvent.click(button);
    expect(button).toHaveAttribute("aria-expanded", "false");
    expect(within(rows[0]).queryByText("Merged memories")).toBeNull();
    // Opening the panel reads nothing.
    expect(getMemoryById).not.toHaveBeenCalled();
  });

  // Fails when a button opens an empty panel, or when a body that lacks a field throws.
  it("a row with nothing to show has no Details button", async () => {
    const bare = run({ output_memory_key: "home_city" });
    const {
      source_memory_keys: _keys,
      failure_reason: _reason,
      llm_model: _model,
      output_memory_id: _id,
      ...lacking
    } = run({ run_id: "run-2", output_memory_key: "home_town" });
    const { rows } = await shown([bare, lacking as ConsolidationRunRow]);
    expect(rows).toHaveLength(2);
    expect(within(rows[0]).getByText("home_city")).toBeVisible();
    expect(within(rows[0]).queryByRole("button")).toBeNull();
    expect(within(rows[1]).getByText("home_town")).toBeVisible();
    expect(within(rows[1]).queryByRole("button")).toBeNull();
  });

  // Fails when the key cell of a run that wrote nothing is blank.
  it("a run that wrote no key shows a dash", async () => {
    const { rows } = await shown([run({ status: "failed", failure_reason: "LLMError" })]);
    const [, key] = within(rows[0]).getAllByRole("cell");
    expect(within(key).getByText("—")).toBeVisible();
  });

  // Fails when the link opens the drawer by the id (the drawer reads by key), on another
  // identity than the row's, reads a high-sensitivity value to name the row, or hands the
  // read a signal of its own, which leaves a stalled read with no bound.
  it("Open memory reads the summary by its id and opens the drawer", async () => {
    const { rows } = await shown([written()]);
    await userEvent.click(details(rows[0]));
    await userEvent.click(within(rows[0]).getByRole("button", { name: "Open memory home_city" }));
    await waitFor(() => expect(useStore.getState().inspectedMemoryKey).toBe("home_city"));
    expect(vi.mocked(getMemoryById)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(getMemoryById).mock.calls[0]).toEqual(["dev", WROTE_ID, { omit_high_value: true }]);
    expect(useStore.getState().inspectedAgent).toBe("claude-code");
    expect(useStore.getState().inspectedOwner).toEqual({ user_id: "u-7", session_id: "s-9" });
    expect(screen.queryByRole("status")).toBeNull();
  });

  // Fails when a summary that is gone, or one the id now names in another namespace, opens
  // the drawer on whatever holds its key here, or when the line stands under another run.
  it.each([
    ["a row that is gone", { ...ROW, found: false, namespace: "", memory_key: "" }],
    ["a row of another namespace", { ...ROW, namespace: "journal" }],
  ])("says when the summary can no longer be opened: %s", async (_name, answer) => {
    vi.mocked(getMemoryById).mockResolvedValue(answer);
    const { rows } = await shown([written(), written(2, OTHER_ID, { run_id: "run-2" })]);
    await userEvent.click(details(rows[0]));
    await userEvent.click(details(rows[1]));
    await userEvent.click(within(rows[1]).getByRole("button", { name: "Open memory home_city" }));
    expect(await within(rows[1]).findByRole("status")).toHaveTextContent("This memory can no longer be opened.");
    expect(within(rows[0]).queryByRole("status")).toBeNull();
    expect(useStore.getState().inspectedMemoryKey).toBeNull();
  });

  // Fails when a failed read leaves the press with no answer.
  it("says why when the read fails", async () => {
    vi.mocked(getMemoryById).mockRejectedValue(new Error("the server is restarting"));
    const { rows } = await shown([written()]);
    await userEvent.click(details(rows[0]));
    await userEvent.click(within(rows[0]).getByRole("button", { name: "Open memory home_city" }));
    const line = await within(rows[0]).findByRole("status");
    expect(line.textContent).toMatch(/^Couldn't open this memory: .*the server is restarting/);
    expect(useStore.getState().inspectedMemoryKey).toBeNull();
  });

  // Fails when each row holds its own read: the first row's answer, landing late, would
  // then open its memory over the one pressed last.
  it("the drawer opens on the summary pressed last", async () => {
    let answerFirst: (row: MemoryById) => void = () => {};
    vi.mocked(getMemoryById).mockImplementation((_org, id) =>
      id === WROTE_ID
        ? new Promise<MemoryById>((resolve) => {
            answerFirst = resolve;
          })
        : Promise.resolve({ ...ROW, memory_id: id, memory_key: "home_town" }),
    );
    const { rows } = await shown([
      written(),
      written(2, OTHER_ID, { run_id: "run-2", output_memory_key: "home_town" }),
    ]);
    await userEvent.click(details(rows[0]));
    await userEvent.click(details(rows[1]));
    await userEvent.click(within(rows[0]).getByRole("button", { name: "Open memory home_city" }));
    await waitFor(() => expect(vi.mocked(getMemoryById)).toHaveBeenCalledTimes(1));
    await userEvent.click(within(rows[1]).getByRole("button", { name: "Open memory home_town" }));
    await waitFor(() => expect(useStore.getState().inspectedMemoryKey).toBe("home_town"));

    // The first read answers now, with a row: the drawer stays on the summary pressed last.
    await act(async () => answerFirst(ROW));
    expect(useStore.getState().inspectedMemoryKey).toBe("home_town");
    expect(screen.queryByRole("status")).toBeNull();
  });

  // Fails when the empty panel names a background worker: only a merge someone asked for
  // writes a run.
  it("an empty list says what writes a run", async () => {
    vi.mocked(listConsolidations).mockResolvedValue({ rows: [] });
    const { container } = render(<ConsolidationsPanel />);
    expect(await screen.findByText("No consolidation has run in this namespace")).toBeVisible();
    expect(screen.getByText("A run is written when someone merges duplicates.")).toBeVisible();
    expect(container.textContent).not.toMatch(/consolidator/i);
    expect(screen.queryByRole("table")).toBeNull();
  });

  // Fails when a full read is shown as the whole history, or a short one as cut.
  it("says when the list is cut at the newest 50", async () => {
    const many = (n: number) => Array.from({ length: n }, (_, i) => run({ run_id: `run-${i}` }));
    await shown(many(50));
    expect(screen.getByText("Showing the newest 50 runs.")).toBeVisible();
    cleanup();
    await shown(many(49));
    expect(screen.queryByText(/Showing the newest/)).toBeNull();
  });

  it("the open panel is axe-clean", async () => {
    const reason = "summary dropped a detail: ".padEnd(300, "the port number ");
    const { rows, container } = await shown([
      run({ status: "failed", failure_reason: reason, source_memory_keys: keys(12), cluster_size: 12 }),
      written(2, WROTE_ID, { run_id: "run-2" }),
    ]);
    await userEvent.click(details(rows[0]));
    await userEvent.click(details(rows[1]));
    expect(within(rows[1]).getByRole("button", { name: "Open memory home_city" })).toBeVisible();
    expect(await axeViolations(container)).toEqual([]);
  });
});
