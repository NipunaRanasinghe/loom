import { afterEach, describe, expect, it, vi } from "vitest";
import type { LinkedRun } from "../../api";
import { NO_READABLE_RUN } from "../../lib/runWords";
import { axeViolations } from "../../test/axe";
import { cleanup, render, screen } from "../../test/rtl";
import { LinkedRuns, OPEN_RUN } from "./LinkedRuns";

// The runs linked to a PR or to lines: a run the viewer reads in full, a presence-only run by
// its presence fields alone, whatever else its answer carries.

vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return { ...actual, listMine: vi.fn(async () => []), isAuthDisabled: () => true };
});

afterEach(cleanup);

const full: LinkedRun = {
  run_id: "cc-1",
  namespace: "team",
  pr_number: 830,
  client: "claude-code",
  started_by: "human:maya",
  started_at: "2026-09-21T11:00:00Z",
  outcome: "completed",
  presence_only: false,
  link_source: "trailer",
  goal: "Rename the invoice total",
  summary: { done: "Renamed total to amount_due", dropped: [] },
  requirements: [{ id: "R1", covered: true, text: "Totals keep their cents" }],
  checks: [{ name: "pytest", latest: "pass", streak: 1 }],
  decisions: [
    {
      memory_key: "decision/amount-due",
      namespace: "team",
      scenario: "",
      outcome: "Call it amount_due",
      reasoning: "",
      alternatives: [],
      decision_maker: "",
      made_at: "2026-09-21T11:30:00Z",
    },
  ],
};

// A presence-only run whose answer happens to carry a goal, a summary, decisions and
// requirement text: none of them may show.
const presence: LinkedRun = {
  ...full,
  run_id: "cc-2",
  namespace: "other-team",
  started_by: "human:sam",
  presence_only: true,
  goal: "Secret goal",
  summary: { done: "Secret summary", dropped: [] },
  requirements: [{ id: "R9", covered: false, text: "Secret requirement" }],
};

describe("LinkedRuns", () => {
  it("draws a readable run in full with a way to open it", async () => {
    const { container } = render(<LinkedRuns runs={[full]} />);
    expect(screen.getByText("Rename the invoice total")).toBeInTheDocument();
    expect(screen.getByText("Renamed total to amount_due")).toBeInTheDocument();
    expect(screen.getByText("Call it amount_due")).toBeInTheDocument();
    expect(screen.getByText("Totals keep their cents")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: OPEN_RUN })).toBeInTheDocument();
    // A completed run is one its client closed as done, which says nothing of success.
    expect(screen.getByText("Ended")).toBeInTheDocument();
    expect(screen.queryByText("Completed")).toBeNull();
    expect(await axeViolations(container)).toEqual([]);
  });

  it("draws a presence-only run by its presence fields and whom to ask", async () => {
    const { container } = render(<LinkedRuns runs={[presence]} />);
    for (const hidden of ["Secret goal", "Secret summary", "Call it amount_due", "Secret requirement"]) {
      expect(screen.queryByText(hidden)).toBeNull();
    }
    expect(screen.queryByRole("button", { name: OPEN_RUN })).toBeNull();
    expect(screen.getByText("R9")).toBeInTheDocument();
    expect(container).toHaveTextContent("Details hidden");
    expect(await axeViolations(container)).toEqual([]);
  });

  it("keeps a presence-only run's goal out of a compact row too", () => {
    render(<LinkedRuns runs={[presence, full]} compact />);
    expect(screen.queryByText("Secret goal")).toBeNull();
    expect(screen.getByText("Rename the invoice total")).toBeInTheDocument();
    expect(screen.getAllByRole("button", { name: OPEN_RUN })).toHaveLength(1);
  });

  it("says no readable run is linked for an empty list, and nothing for no list", () => {
    const { container, rerender } = render(<LinkedRuns runs={[]} />);
    expect(container).toHaveTextContent(NO_READABLE_RUN);
    rerender(<LinkedRuns runs={undefined} />);
    expect(container).toBeEmptyDOMElement();
  });
});
