import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { BlacklistRow, PatternType } from "../../api";
import { toastError } from "../../components/Toast";
import { useStore } from "../../lib/state";
import { axeViolations, unlabeledControls } from "../../test/axe";
import { Blacklist, PrivacyFilterHits, PrivacyFilters, addScopes } from "./Blacklist";

const listBlacklist = vi.fn();
const addBlacklist = vi.fn();
vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return {
    ...actual,
    listBlacklist: (...a: unknown[]) => listBlacklist(...a),
    addBlacklist: (...a: unknown[]) => addBlacklist(...a),
    isAuthDisabled: () => false,
  };
});
vi.mock("../../components/Toast", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../components/Toast")>()),
  toast: vi.fn(),
  toastError: vi.fn(),
}));

const row = (over: Partial<BlacklistRow>): BlacklistRow => ({
  pattern_id: "p1",
  org: "dev",
  namespace: "ns",
  pattern: "sk-",
  pattern_type: "substring",
  scope: "namespace",
  reason: "",
  created_by: "a@x",
  hit_count: 3,
  last_hit_at: "2025-03-04 10:00:00",
  created_at: "2025-01-01T00:00:00Z",
  ...over,
});

// A pattern's last hit is the list's one time format, a <time> with the absolute UTC time
// behind it.
describe("a privacy filter's hits", () => {
  it("draws the last hit with ListTime", () => {
    render(<PrivacyFilterHits row={row({})} />);
    const time = screen.getByText(/^last/).querySelector("time");
    expect(time).toHaveAttribute("dateTime", "2025-03-04T10:00:00.000Z");
    expect(time).toHaveTextContent("Mar 4, 2025");
    // Quiet in the pattern's row: no tab stop of its own.
    expect(time).not.toHaveAttribute("tabindex");
  });

  it("says when a pattern never matched or its last hit is unknown", () => {
    const { rerender } = render(<PrivacyFilterHits row={row({ hit_count: 0 })} />);
    expect(screen.getByText("never matched")).toBeInTheDocument();
    rerender(<PrivacyFilterHits row={row({ last_hit_at: null })} />);
    expect(screen.getByText("last hit unknown")).toBeInTheDocument();
  });
});

describe("privacy filters, a failed read", () => {
  afterEach(() => {
    cleanup();
    useStore.setState({ identity: null, whoami: null });
  });

  it("says the read failed, with Retry, never that there are no patterns", async () => {
    useStore.setState({
      identity: { org: "dev", namespace: "ns", agent: "loom-ui" },
      whoami: { authenticated: true, subject: "a@x", org: "dev", roles: ["ADMIN"], namespaces: ["ns"] },
    });
    let answer: (r: { rows: BlacklistRow[] }) => void = () => {};
    listBlacklist
      .mockRejectedValueOnce(new Error("down"))
      .mockReturnValueOnce(new Promise((resolve) => (answer = resolve)));
    render(<PrivacyFilters />);
    expect(await screen.findByText("Couldn't load privacy filters")).toBeInTheDocument();
    expect(screen.queryByText("No patterns")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    // While Retry reads, the list is loading, not empty.
    await waitFor(() => expect(screen.queryByText("Couldn't load privacy filters")).toBeNull());
    expect(screen.queryByText("No patterns")).toBeNull();
    expect(screen.getByLabelText("Loading privacy filters")).toBeInTheDocument();
    answer({ rows: [row({})] });
    expect(await screen.findByText("sk-")).toBeInTheDocument();
  });
});

describe("privacy filters under the store's identity", () => {
  afterEach(() => {
    cleanup();
    useStore.setState({ identity: null, whoami: null });
  });

  // The count's live region is mounted before the read, so the count is announced.
  it("announces how many patterns it holds", async () => {
    useStore.setState({
      identity: { org: "dev", namespace: "ns", agent: "loom-ui" },
      whoami: { authenticated: true, subject: "a@x", org: "dev", roles: ["ADMIN"], namespaces: ["ns"] },
    });
    listBlacklist.mockResolvedValueOnce({ rows: [row({}), row({ pattern_id: "p2", pattern: "pk-" })] });
    render(<PrivacyFilters />);
    await waitFor(() => expect(screen.getByText("2 patterns")).toHaveAttribute("aria-live", "polite"));
  });

  it("never draws the old namespace's patterns under the new one", async () => {
    useStore.setState({
      identity: { org: "dev", namespace: "ns", agent: "loom-ui" },
      whoami: { authenticated: true, subject: "a@x", org: "dev", roles: ["ADMIN"], namespaces: ["ns", "other"] },
    });
    listBlacklist.mockResolvedValueOnce({ rows: [row({})] }).mockReturnValueOnce(new Promise(() => {}));
    // The page keys the list by namespace, so a switch mounts a fresh one.
    render(<Blacklist />);
    expect(await screen.findByText("sk-")).toBeInTheDocument();
    act(() => useStore.setState({ identity: { org: "dev", namespace: "other", agent: "loom-ui" } }));
    expect(screen.queryByText("sk-")).toBeNull();
    await waitFor(() =>
      expect(listBlacklist).toHaveBeenLastCalledWith(
        expect.objectContaining({ namespace: "other" }),
        expect.anything(),
      ),
    );
  });
});

describe("addScopes", () => {
  it("offers an org pattern to an org admin and a global one to a platform admin only", () => {
    expect(addScopes(false, false)).toEqual(["namespace"]);
    expect(addScopes(true, false)).toEqual(["namespace", "org"]);
    expect(addScopes(true, true)).toEqual(["namespace", "org", "global"]);
  });
});

/** Picks a type in the form's select. Click UI's Select items carry no option role. */
async function matchAs(type: PatternType) {
  await userEvent.click(screen.getByLabelText("Match as"));
  const item = await waitFor(() => {
    const el = document.querySelector<HTMLElement>(`[cui-select-item][data-value="${type}"]`);
    expect(el).not.toBeNull();
    return el as HTMLElement;
  });
  await userEvent.click(item);
}

describe("the add form's pattern type", () => {
  beforeEach(() => {
    useStore.setState({
      identity: { org: "dev", namespace: "ns", agent: "loom-ui" },
      whoami: { authenticated: true, subject: "a@x", org: "dev", roles: ["ADMIN"], namespaces: ["ns"] },
    });
    listBlacklist.mockResolvedValue({ rows: [] });
    addBlacklist.mockResolvedValue({ pattern_id: "p9", created_at: "2025-01-01T00:00:00Z" });
  });
  afterEach(() => {
    cleanup();
    listBlacklist.mockReset();
    addBlacklist.mockReset();
    vi.mocked(toastError).mockClear();
    useStore.setState({ identity: null, whoami: null });
  });

  // A regular expression sent as text is stored as a text no value contains.
  it("adds a pattern as the chosen type", async () => {
    render(<PrivacyFilters />);
    await screen.findByText("No patterns");
    await matchAs("regex");
    await userEvent.type(screen.getByLabelText("Regular expression to block"), "tok-\\d+");
    await userEvent.click(screen.getByRole("button", { name: "Add" }));
    await waitFor(() => expect(addBlacklist).toHaveBeenCalledTimes(1));
    expect(addBlacklist).toHaveBeenCalledWith({ org: "dev", namespace: "ns" }, "tok-\\d+", {
      pattern_type: "regex",
      scope: "namespace",
      reason: undefined,
    });
  });

  // Text cannot match more than the person typed, so it is the type until one is chosen.
  it("contains text is the type on load and after an add", async () => {
    render(<PrivacyFilters />);
    expect(await screen.findByLabelText("Match as")).toHaveTextContent("Contains text");
    await matchAs("regex");
    await userEvent.type(screen.getByLabelText("Regular expression to block"), "tok-\\d+");
    await userEvent.click(screen.getByRole("button", { name: "Add" }));
    await waitFor(() => expect(screen.getByLabelText("Match as")).toHaveTextContent("Contains text"));
    await userEvent.type(screen.getByLabelText("Text to block"), "sk-");
    await userEvent.click(screen.getByRole("button", { name: "Add" }));
    await waitFor(() => expect(addBlacklist).toHaveBeenCalledTimes(2));
    expect(addBlacklist.mock.calls.map((call) => call[2].pattern_type)).toEqual(["regex", "substring"]);
  });

  it("a row names its type with the select's words", async () => {
    listBlacklist.mockResolvedValue({
      rows: [row({}), row({ pattern_id: "p2", pattern: "tok-\\d+", pattern_type: "regex" })],
    });
    render(<PrivacyFilters />);
    const text = within((await screen.findByText("sk-")).parentElement as HTMLElement);
    expect(text.getByText("Contains text")).toBeInTheDocument();
    const regex = within(screen.getByText("tok-\\d+").parentElement as HTMLElement);
    expect(regex.getByText("Regular expression")).toBeInTheDocument();
    // Never the value the request carries.
    expect(screen.queryByText("substring")).toBeNull();
    expect(screen.queryByText("regex")).toBeNull();
  });

  it("names the field after the chosen type", async () => {
    render(<PrivacyFilters />);
    expect(await screen.findByLabelText("Text to block")).toHaveAttribute("placeholder", "Text to block…");
    expect(screen.queryByLabelText(/substring/i)).toBeNull();
    await matchAs("regex");
    expect(screen.getByLabelText("Regular expression to block")).toHaveAttribute(
      "placeholder",
      "Regular expression to block…",
    );
    expect(screen.queryByLabelText("Text to block")).toBeNull();
  });

  // Both shapes: the Settings tab's compact one and the Guardrails page's.
  it.each([true, false])("says how exact text and stored values match (compact: %s)", async (compact) => {
    render(<PrivacyFilters compact={compact} />);
    await screen.findByText(compact ? "No patterns yet." : "No patterns");
    expect(
      screen.getByText(
        "Contains text matches wherever the text appears, its ASCII letters in any case. A regular expression uses RE2 syntax, at most 256 characters, and matches as written: start it with (?i) to match any case.",
      ),
    ).toBeInTheDocument();
    expect(screen.getByText(/^A pattern is matched against the value as Loom stores it/)).toHaveTextContent(
      'A pattern is matched against the value as Loom stores it, as JSON text: a quote is \\", a line break is \\n, and a character outside ASCII is \\uXXXX.',
    );
  });

  it("keeps the typed pattern when the server refuses it", async () => {
    const refusal = new Error("regex longer than 256 characters (300)");
    addBlacklist.mockRejectedValueOnce(refusal);
    render(<PrivacyFilters />);
    await screen.findByText("No patterns");
    await matchAs("regex");
    await userEvent.type(screen.getByLabelText("Regular expression to block"), "a+b");
    await userEvent.type(screen.getByLabelText("Reason"), "keys");
    await userEvent.click(screen.getByRole("button", { name: "Add" }));
    await waitFor(() => expect(toastError).toHaveBeenCalledWith("Failed", refusal));
    expect(screen.getByLabelText("Regular expression to block")).toHaveValue("a+b");
    expect(screen.getByLabelText("Match as")).toHaveTextContent("Regular expression");
    expect(screen.getByLabelText("Reason")).toHaveValue("keys");
  });

  it("names every control of the form, the type select included", async () => {
    const { container } = render(<PrivacyFilters />);
    await screen.findByText("No patterns");
    expect(screen.getByLabelText("Match as")).toBeEnabled();
    expect(unlabeledControls(container)).toEqual([]);
    expect(await axeViolations(container)).toEqual([]);
  });
});
