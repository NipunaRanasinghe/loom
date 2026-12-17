import { cleanup, render, screen } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it } from "vitest";
import type { RunRow } from "../api";
import { StoreWritesSection, WroteCell, storeWrites } from "./StoreWrites";

const run = (metadata: Record<string, unknown>, memories_written: string[] = []): RunRow => ({
  run_id: "cc-s1",
  agent: "claude-code",
  user_id: "-",
  session_id: "s1",
  goal: "fix the parser",
  user_request: "",
  expected_outcome: "",
  environment: "",
  model: "",
  consumer: "",
  status: "completed",
  started_at: "2026-09-21T17:00:00Z",
  completed_at: "2026-09-21T17:30:00Z",
  duration_ms: 1_800_000,
  final_response: "",
  confidence: 0,
  memories_used: [],
  memories_written,
  metadata,
  budget_usd: 0,
  budget_seconds: 0,
  grade: "",
  grade_source: "",
  grade_reason: "",
  graded_at: "",
});

const counts = (over: Record<string, unknown> = {}) => ({
  store_writes: {
    client: "claude-code",
    loom: 3,
    native: 1,
    harness: 0,
    owner: "person:0",
    ...over,
  },
});

afterEach(cleanup);

describe("storeWrites", () => {
  it("reads the counts a coding plugin sent, an unknown count as null", () => {
    expect(storeWrites(run(counts({ harness: "2", native: -1 })))).toEqual({
      client: "claude-code",
      loom: 3,
      native: null,
      harness: null,
    });
  });

  it("is null for a run with none, another client's, or no object", () => {
    expect(storeWrites(run({}))).toBeNull();
    expect(storeWrites(run(counts({ client: "cursor" })))).toBeNull();
    expect(storeWrites(run({ store_writes: 3 }))).toBeNull();
  });
});

describe("WroteCell", () => {
  it("names the native saves beside what the run wrote", () => {
    render(<WroteCell run={run(counts(), ["a", "b"])} />);
    expect(screen.getByText(/^2/)).toHaveTextContent("2 · auto memory 1");
  });

  it("shows the run's figure alone without native saves", () => {
    const { container } = render(<WroteCell run={run(counts({ native: 0 }), ["a"])} />);
    expect(container).toHaveTextContent(/^1$/);
  });

  // Fails when an active run reads as having written nothing: run.list's list is the one
  // its close stores.
  it("shows no figure for an active run, whose close counts what it wrote", async () => {
    render(<WroteCell run={{ ...run(counts(), []), status: "active" }} />);
    expect(screen.getByRole("note")).toHaveTextContent(/^—$/);
    await userEvent.tab();
    expect(await screen.findByRole("tooltip")).toHaveTextContent("Counted when the run closes");
  });
});

describe("StoreWritesSection", () => {
  it("lists the four stores of a Claude Code session", () => {
    render(<StoreWritesSection run={run(counts({ harness: null }), ["a"])} written={2} />);
    const figure = (label: string) => screen.getByText(label, { selector: "dt" }).nextElementSibling;
    expect(figure("Agent saves to Loom")).toHaveTextContent("3");
    expect(figure("Agent saves to Claude Code auto memory")).toHaveTextContent("1");
    expect(figure("Written by the harness to Claude Code auto memory")).toHaveTextContent("no data");
    expect(figure("Hook captures")).toHaveTextContent("2");
  });

  it("draws nothing for a run with no counts", () => {
    const { container } = render(<StoreWritesSection run={run({})} written={0} />);
    expect(container).toBeEmptyDOMElement();
  });
});
