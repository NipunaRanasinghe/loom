import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as api from "../../api";
import { curatorOpinionsRequest, curatorStatus, type CuratorOpinion, type CuratorRequest } from "../../api/curator";
import { toast, toastError } from "../../components/Toast";
import type { MemoryById, MemoryProposal, ProposalCitationCheck, ProposalDecision, SuiteChecks } from "../../api";
import { FOUND_NOTE } from "../../lib/citationReasons";
import { errorLine } from "../../lib/errorWords";
import { ApiError } from "../../lib/errors";
import { useStore } from "../../lib/state";
import { resetNamespaceRoleCache } from "../../lib/namespaceRole";
import { axeViolations } from "../../test/axe";
import { opNames, repositoryText } from "../../test/opNames";
import { ProposalsPanel } from "./Proposals";
import { getSuiteAt, readSuiteResults, type SuiteResults } from "../../api/suiteResults";

vi.mock("../../components/Toast", () => ({ toast: vi.fn(), toastError: vi.fn(), ToastViewport: () => null }));
vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return {
    ...actual,
    getMemoryById: vi.fn(),
    listProposals: vi.fn(),
    decideProposals: vi.fn(async () => ({ decided: 1, results: [] })),
    isSingleUser: vi.fn(() => false),
    // The panel's one read on open, of whether the namespace is the caller's own.
    getNamespace: vi.fn(),
  };
});
// The review's Suite checks panel reads on open: no suite covers a key unless a test says so.
vi.mock("../../api/suiteResults", () => ({
  readSuiteResults: vi.fn(async () => ({ covered: false })),
  getSuiteAt: vi.fn(),
}));

// The read of the model's opinions, which the panel makes for a role that reaches it. How
// the answer is read by proposal stays the module's own.
vi.mock("../../api/curator", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api/curator")>()),
  curatorStatus: vi.fn(),
  curatorOpinionsRequest: vi.fn(),
}));

const P: MemoryProposal = {
  content_sha256: "a".repeat(64),
  memory_key: "deploy_window",
  memory_id: "m1",
  agent: "claude-code",
  actor: "process:sa:release-bot",
  value_preview: "Deploys run on Tuesdays",
  sensitivity: "",
  created_at: "2000-01-01 00:00:00",
  graded_passes: 4,
  graded_fails: 0,
  ready: "accept",
};
/** The checks of a proposal whose key a suite covers; `over` names another state. */
const checks = (over: Partial<SuiteChecks> = {}): SuiteChecks => ({
  suite: "finance",
  revision: 5,
  state: "satisfied",
  passed: 4,
  failed: 0,
  unavailable: 0,
  ...over,
});
/** `P` under a key a suite covers. */
const COVERED: MemoryProposal = { ...P, checks: checks() };
/** A reason as the server words it. */
const READY = { code: "policy_ready", title: "Meets the evidence thresholds" };
const SCOPE = { org: "acme", namespace: "team" };
/** Why a text is not decided while another listed proposal of its key lists its hash. */
const HASH_LISTED_ELSEWHERE =
  "Another pending proposal of this key holds this text, so a decision cannot name this one.";
/** Why a text whose hash is not the listed one is not decided while another proposal holds its key. */
const HASH_NOT_LISTED =
  "This text does not match the list. Refresh the list; if it still differs, reject it from its checkbox, or decide it once it is the key's only proposal.";
/** The line under each row of a key that more than one row with a checkbox holds. */
const ONE_PER_BATCH = "More than one proposal holds this key; a batch takes one of them.";
const HOME = "/admin/review_queue?tab=proposals";
const address = () => window.location.pathname + window.location.search;

function signIn(role: "viewer" | "writer" | "admin") {
  useStore.setState({
    identity: { ...SCOPE, agent: "loom-ui" },
    whoami: { authenticated: true, subject: "alice", org: "acme", roles: [role], is_service_account: false },
    myNamespaces: [{ namespace: "team", role, status: "active" } as never],
  });
}

beforeEach(() => {
  window.history.replaceState(null, "", HOME);
  resetNamespaceRoleCache();
  signIn("admin");
  listed = [];
  // Not the caller's own namespace unless a test says so.
  vi.mocked(api.getNamespace).mockResolvedValue(null);
  // No opinion unless a test says so.
  vi.mocked(curatorStatus).mockResolvedValue({ opinions: { items: [] } });
  vi.mocked(api.getMemoryById).mockImplementation(async (_org, id) =>
    whole(listed.find((p) => p.memory_id === id) ?? P),
  );
});
afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  vi.resetAllMocks();
  vi.mocked(api.decideProposals).mockImplementation(async () => ({ decided: 1, results: [] }));
});

type Listed = Awaited<ReturnType<typeof api.listProposals>>;

/** The proposals the panel was shown, which the read by id answers from. */
let listed: MemoryProposal[] = [];

/** The complete row of proposal `p`, as the read by id answers it. */
function whole(p: MemoryProposal, over: Partial<MemoryById> = {}): MemoryById {
  return {
    found: true,
    memory_id: p.memory_id,
    namespace: "team",
    memory_key: p.memory_key,
    content_sha256: p.content_sha256,
    value: "The complete proposal text",
    version: 1,
    pinned: false,
    created_at: null,
    ...over,
  };
}

/** Renders the panel over `rows` (of `total`), as its read on open answers them, with
 *  what the server could not read for the answer in `degraded`. */
async function show(rows: MemoryProposal[], total = rows.length, degraded?: string[]) {
  listed = rows;
  vi.mocked(api.listProposals).mockResolvedValueOnce({
    proposals: rows,
    total,
    ...(degraded ? { degraded } : {}),
  });
  render(<ProposalsPanel />);
  await screen.findAllByText(rows[0].memory_key);
}

/** Renders the panel at an address that names `key`: the list read answers `rows`, the
 *  read by key answers `keyed`, or fails with it. */
function showLinked(key: string, rows: MemoryProposal[], keyed: Listed | Error) {
  listed = rows;
  window.history.replaceState(null, "", `${HOME}&key=${key}`);
  vi.mocked(api.listProposals).mockImplementation(async (_id, opts) => {
    if (!opts?.keys) return { proposals: rows, total: rows.length };
    if (keyed instanceof Error) throw keyed;
    return keyed;
  });
  render(<ProposalsPanel />);
}

/** Renders the panel at an address that names `key` over `rows`, with the read by key held.
 *  The function returned settles that read, with its answer or the error it fails with, and
 *  resolves once the panel has taken it. */
function showLinkedHeld(key: string, rows: MemoryProposal[]): (late: Listed | Error) => Promise<void> {
  let settle: (late: Listed | Error) => void = () => {};
  const keyed = new Promise<Listed>((resolve, reject) => {
    settle = (late) => (late instanceof Error ? reject(late) : resolve(late));
  });
  listed = rows;
  window.history.replaceState(null, "", `${HOME}&key=${key}`);
  vi.mocked(api.listProposals).mockImplementation((_id, opts) =>
    opts?.keys ? keyed : Promise.resolve({ proposals: rows, total: rows.length }),
  );
  render(<ProposalsPanel />);
  return (late) =>
    act(async () => {
      settle(late);
      // The panel's handlers are first in line on this promise.
      await keyed.catch(() => {});
    });
}

/** A list read that stays out until `settle` answers it; `settle` resolves once the panel
 *  has taken the answer. */
function held(): { answer: Promise<Listed>; settle: (late: Listed) => Promise<void> } {
  let resolve: (late: Listed) => void = () => {};
  const answer = new Promise<Listed>((r) => {
    resolve = r;
  });
  return {
    answer,
    settle: (late) =>
      act(async () => {
        resolve(late);
        await answer;
      }),
  };
}

/** The notice that says `words`, by its live region. */
async function notice(words: string): Promise<HTMLElement> {
  const region = (await screen.findByText(words)).closest<HTMLElement>("[role='status']");
  if (!region) throw new Error(`"${words}" is not in a status region`);
  return region;
}

/** The value drawn beside `term` in the review's facts. */
function fact(dialog: HTMLElement, term: string): HTMLElement {
  return within(dialog).getByText(term, { selector: "dt" }).nextElementSibling as HTMLElement;
}

/** Opens the review of the row under `key` and waits for its complete text. */
async function open(key = P.memory_key, text = "The complete proposal text") {
  await userEvent.click(screen.getAllByRole("button", { name: key })[0]);
  const dialog = await screen.findByRole("dialog", { name: "Review proposal" });
  await within(dialog).findByText(text);
  return dialog;
}

describe("ProposalsPanel", () => {
  it("reads the proposals when it opens, and accepts one", async () => {
    await show([{ ...P, advice: "accept", advice_reasons: [READY] }]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [], total: 0 });
    expect(screen.getByText("Deploys run on Tuesdays")).toBeInTheDocument();
    expect(screen.getByText("Ready to accept")).toBeInTheDocument();
    expect(api.listProposals).toHaveBeenCalledTimes(1);
    expect(api.getMemoryById).not.toHaveBeenCalled();
    await open();
    expect(api.decideProposals).not.toHaveBeenCalled();
    await userEvent.click(screen.getByRole("button", { name: "Accept reviewed fact" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        ["deploy_window"],
        "accept",
        { deploy_window: P.content_sha256 },
        "",
      ),
    );
    expect(await screen.findByText("No proposals")).toBeInTheDocument();
    // The file's first draw of the panel and of the review dialog.
  }, 15_000);

  it("with sign-in off, only the single user of a local server accepts", async () => {
    // Fails when a server without sign-in that others may reach offers an acceptance the
    // server refuses, or when the local single user, whose acceptance the server takes, is
    // not offered one.
    useStore.setState({ whoami: { authenticated: false, subject: "you" } });
    vi.mocked(api.isSingleUser).mockReturnValue(false);
    await show([P]);
    await open();
    const refused = screen.getByRole("button", { name: "Accept reviewed fact" });
    expect(refused).toHaveAttribute("aria-disabled", "true");
    expect(refused).toHaveAccessibleDescription("Acceptance needs an authenticated human administrator.");
    cleanup();
    // The panel opens afresh, at an address that names no proposal.
    window.history.replaceState(null, "", HOME);

    vi.mocked(api.isSingleUser).mockReturnValue(true);
    await show([P]);
    await open();
    await userEvent.click(screen.getByRole("button", { name: "Accept reviewed fact" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        ["deploy_window"],
        "accept",
        { deploy_window: P.content_sha256 },
        "",
      ),
    );
  });

  it("a service administrator can reject but cannot accept", async () => {
    useStore.setState({
      whoami: { authenticated: true, subject: "agent", roles: ["admin"], is_service_account: true },
    });
    await show([P]);
    await open();
    const accept = screen.getByRole("button", { name: "Accept reviewed fact" });
    expect(accept).toHaveAttribute("aria-disabled", "true");
    expect(accept).toHaveAccessibleDescription("Acceptance needs an authenticated human administrator.");
    await userEvent.click(accept);
    expect(api.decideProposals).not.toHaveBeenCalled();
    const reject = screen.getByRole("button", { name: "Reject" });
    expect(reject).not.toHaveAttribute("aria-disabled");
    await userEvent.click(reject);
    await waitFor(() => expect(api.decideProposals).toHaveBeenCalledTimes(1));
    expect(vi.mocked(api.decideProposals).mock.calls[0][2]).toBe("reject");
  });

  it("accepts only the hash returned with the complete displayed value", async () => {
    const currentHash = "b".repeat(64);
    vi.mocked(api.getMemoryById).mockResolvedValueOnce(
      whole(P, { content_sha256: currentHash, value: "Updated complete proposal text", version: 2 }),
    );
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 1,
      results: [{ memory_key: P.memory_key, decided: true, status: "active", reason: "" }],
    });
    await show([P]);
    await open(P.memory_key, "Updated complete proposal text");
    await userEvent.click(screen.getByRole("button", { name: "Accept reviewed fact" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        [P.memory_key],
        "accept",
        { [P.memory_key]: currentHash },
        "",
      ),
    );
  });

  it("the key opens the review for a viewer, with both decisions unavailable and the role they need", async () => {
    signIn("viewer");
    await show([P]);
    expect(screen.getByText("Deploys run on Tuesdays")).toBeInTheDocument();
    await open();
    const needs = "Needs admin on team. An admin of it can grant that.";
    for (const name of ["Reject", "Accept reviewed fact"]) {
      const decision = screen.getByRole("button", { name });
      expect(decision).toHaveAttribute("aria-disabled", "true");
      expect(decision).toHaveAccessibleDescription(needs);
      await userEvent.click(decision);
    }
    expect(screen.getByRole("textbox", { name: "Reason for rejecting" })).toBeDisabled();
    expect(api.decideProposals).not.toHaveBeenCalled();
  });

  it("says a decision did not happen, and reads the list again", async () => {
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 0,
      results: [{ memory_key: "deploy_window", decided: false, status: "active", reason: "already accepted" }],
    });
    await show([P]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [], total: 0 });
    await open();
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Not decided: already accepted", "info"));
    await waitFor(() => expect(api.listProposals).toHaveBeenCalledTimes(2));
  });

  // The sidebar reads its counts again for the namespace it shows, so a decision never
  // changes another namespace's count and an accept that waits in Conflicts stays counted.
  it("asks the sidebar to read its counts again once a decision lands", async () => {
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 1,
      results: [{ memory_key: "deploy_window", decided: true, status: "rejected", reason: "" }],
    });
    const before = useStore.getState().reviewDecisions;
    await show([P]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [], total: 0 });
    await open();
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    await waitFor(() => expect(useStore.getState().reviewDecisions).toBe(before + 1));
    expect(toast).toHaveBeenCalledWith("Rejected", "ok");
  });

  it("shows a high proposal as sensitive, and the toolbar says the list is cut", async () => {
    const high = { ...P, memory_id: "m2", memory_key: "door_code", value_preview: "", sensitivity: "high" as const };
    await show([P, high], 140);
    expect(screen.getByText("sensitive")).toBeInTheDocument();
    const bar = screen.getByRole("group", { name: "Proposal count and selection" });
    expect(within(bar).getByText("the newest 2 of 140 proposals")).toBeInTheDocument();
    // The count replaces the note under the table.
    expect(screen.queryByText(/decide some to see the rest/)).toBeNull();
  });

  it("the toolbar counts a list that holds every proposal", async () => {
    await show([P]);
    const bar = screen.getByRole("group", { name: "Proposal count and selection" });
    expect(within(bar).getByText("1 proposal")).toBeInTheDocument();
    cleanup();
    await show([P, { ...P, memory_id: "m2", memory_key: "standup_time" }]);
    expect(screen.getByText("2 proposals")).toBeInTheDocument();
  });

  it("the toggle lists the oldest first", async () => {
    // Fails when the toggle asks for no order, when the rows stay the newest, or when the
    // count names another end of the queue than the one the rows on screen came from.
    const waited = { ...P, memory_id: "m9", memory_key: "backup_window", value_preview: "Backups run nightly" };
    const oldestRead = held();
    vi.mocked(api.listProposals).mockImplementation((_id, opts) =>
      opts?.order === "oldest" ? oldestRead.answer : Promise.resolve({ proposals: [P], total: 140 }),
    );
    render(<ProposalsPanel />);
    await screen.findByRole("button", { name: "deploy_window" });
    const bar = screen.getByRole("group", { name: "Proposal count and selection" });
    const [newest, oldest] = ["Newest first", "Oldest first"].map((name) =>
      within(within(bar).getByRole("group", { name: "Proposal order" })).getByRole("button", { name }),
    );
    expect(newest).toHaveAttribute("aria-pressed", "true");
    expect(oldest).toHaveAttribute("aria-pressed", "false");

    await userEvent.click(oldest);
    expect(oldest).toHaveAttribute("aria-pressed", "true");
    expect(vi.mocked(api.listProposals).mock.lastCall?.[1]).toMatchObject({ order: "oldest" });
    // Until that read answers the rows on screen are the newest, and the count says so.
    expect(within(bar).getByText("the newest 1 of 140 proposals")).toBeInTheDocument();
    await oldestRead.settle({ proposals: [waited], total: 140 });
    expect(within(bar).getByText("the oldest 1 of 140 proposals")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "backup_window" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "deploy_window" })).toBeNull();
    expect(screen.queryByText(/not available on this deployment/)).toBeNull();

    await userEvent.click(newest);
    expect(await within(bar).findByText("the newest 1 of 140 proposals")).toBeInTheDocument();
    expect(newest).toHaveAttribute("aria-pressed", "true");
    expect(vi.mocked(api.listProposals).mock.lastCall?.[1]).toMatchObject({ order: "newest" });
  });

  it("a server that ignores order says the list is newest first", async () => {
    // Fails when the toggle or the count names the oldest end over rows a server a release
    // behind listed newest first, or when nothing says why the choice did not hold.
    vi.mocked(api.listProposals).mockImplementation(async (_id, opts) => ({
      proposals: [P],
      total: 140,
      // That server lists the newest whatever it is asked, and names the input it ignored.
      ...(opts?.order === "oldest" ? { ignored_args: ["order"] } : {}),
    }));
    render(<ProposalsPanel />);
    await screen.findByRole("button", { name: "deploy_window" });
    const bar = screen.getByRole("group", { name: "Proposal count and selection" });
    // The line's live region is on the page before its text, so the text is announced.
    const line = within(bar).getByRole("status");
    expect(line).toBeEmptyDOMElement();
    await userEvent.click(within(bar).getByRole("button", { name: "Oldest first" }));
    await waitFor(() => expect(line).toHaveTextContent("Oldest first is not available on this deployment yet."));
    expect(within(bar).getByRole("button", { name: "Newest first" })).toHaveAttribute("aria-pressed", "true");
    expect(within(bar).getByRole("button", { name: "Oldest first" })).toHaveAttribute("aria-pressed", "false");
    expect(within(bar).getByText("the newest 1 of 140 proposals")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "deploy_window" })).toBeInTheDocument();
    // The list is read once more as that server lists it, with no order asked.
    await waitFor(() => expect(api.listProposals).toHaveBeenCalledTimes(3));
    expect(vi.mocked(api.listProposals).mock.lastCall?.[1]).toMatchObject({ order: "newest" });
    expect(await axeViolations(bar)).toEqual([]);
  });

  it("a failed read keeps the toolbar and its toggle over the error", async () => {
    // Fails when the bar leaves with the rows: the toggle pressed drops the focus to the
    // page, and Retry can only ask again for the order that failed.
    vi.mocked(api.listProposals).mockImplementation((_id, opts) =>
      opts?.order === "oldest" ? Promise.reject(new Error("down")) : Promise.resolve({ proposals: [P], total: 140 }),
    );
    render(<ProposalsPanel />);
    await screen.findByRole("button", { name: "deploy_window" });
    await userEvent.click(screen.getByRole("button", { name: "Oldest first" }));
    expect(await screen.findByText("Couldn't load proposals")).toBeInTheDocument();
    const bar = screen.getByRole("group", { name: "Proposal count and selection" });
    const oldest = within(bar).getByRole("button", { name: "Oldest first" });
    expect(oldest).toHaveFocus();
    expect(oldest).toHaveAttribute("aria-pressed", "true");
    // No row is on screen, so the bar counts none.
    expect(within(bar).queryByText(/of 140 proposals/)).toBeNull();

    await userEvent.click(within(bar).getByRole("button", { name: "Newest first" }));
    expect(await screen.findByRole("button", { name: "deploy_window" })).toBeInTheDocument();
    expect(screen.queryByText("Couldn't load proposals")).toBeNull();
    expect(within(bar).getByText("the newest 1 of 140 proposals")).toBeInTheDocument();
  });

  it("an empty answer takes the toolbar away and puts the focus its toggle held on the panel", async () => {
    // Fails when the focus falls to the page as the bar leaves for the empty state.
    vi.mocked(api.listProposals).mockImplementation(async (_id, opts) =>
      opts?.order === "oldest" ? { proposals: [], total: 0 } : { proposals: [P], total: 1 },
    );
    render(<ProposalsPanel />);
    await screen.findByRole("button", { name: "deploy_window" });
    await userEvent.click(screen.getByRole("button", { name: "Oldest first" }));
    expect(await screen.findByText("No proposals")).toBeInTheDocument();
    expect(screen.queryByRole("group", { name: "Proposal count and selection" })).toBeNull();
    expect(screen.getByText("No proposals").closest("[tabindex='-1']")).toHaveFocus();
  });

  it("an empty first answer moves no focus", async () => {
    // Fails when a page that held no focus is given one as its first read answers empty.
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [], total: 0 });
    render(<ProposalsPanel />);
    expect(await screen.findByText("No proposals")).toBeInTheDocument();
    expect(document.body).toHaveFocus();
  });

  it("shows the advice badge and reason chips", async () => {
    // Titles no client could hold: the words on screen are the server's, also for a code
    // this build does not know.
    const advised: MemoryProposal = {
      ...P,
      advice: "accept",
      advice_reasons: [
        { code: "policy_ready", title: "Thresholds met, the server says" },
        { code: "from_a_later_server", title: "Words only the server knows" },
      ],
    };
    const blocked: MemoryProposal = {
      ...P,
      memory_id: "m2",
      memory_key: "standup_time",
      advice: "",
      advice_reasons: [READY, { code: "contradicts_fact", title: "A conflict is recorded" }],
    };
    const failing: MemoryProposal = {
      ...P,
      memory_id: "m3",
      memory_key: "rollback_rule",
      ready: "reject",
      advice: "reject",
      advice_reasons: [{ code: "policy_reject", title: "At the failed-run limit" }],
    };
    await show([advised, blocked, failing]);
    // An administrator's row leads with its checkbox cell, which the slice leaves out.
    const cells = (key: string) =>
      within(screen.getByRole("button", { name: key }).closest("tr") as HTMLElement)
        .getAllByRole("cell")
        .slice(1);
    // In the Fact cell, after the preview: the badge, then the reasons in the server's order.
    const cell = cells("deploy_window")[0];
    const inOrder = [
      "Deploys run on Tuesdays",
      "Ready to accept",
      "Thresholds met, the server says",
      "Words only the server knows",
    ].map((words) => within(cell).getByText(words));
    for (let i = 1; i < inOrder.length; i++)
      expect(inOrder[i - 1].compareDocumentPosition(inOrder[i]) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    // The Graded runs cell holds the counts alone, and no client-side wording is left.
    expect(cells("deploy_window")[3]).toHaveTextContent(/4 passed · 0 failed$/);
    expect(screen.queryByText(/ready to (accept|reject)/)).toBeNull();
    expect(within(cell).queryByText(READY.title)).toBeNull();
    // A blocker empties the badge and stays on the row; a rejection is its own badge.
    expect(within(cells("standup_time")[0]).queryByText("Ready to accept")).toBeNull();
    expect(within(cells("standup_time")[0]).getByText(READY.title)).toBeInTheDocument();
    expect(within(cells("standup_time")[0]).getByText("A conflict is recorded")).toBeInTheDocument();
    expect(within(cells("rollback_rule")[0]).getByText("Suggest rejecting")).toBeInTheDocument();
    expect(within(cells("rollback_rule")[0]).getByText("At the failed-run limit")).toBeInTheDocument();

    // The review shows the same, after the graded runs and above the text.
    const dialog = await open();
    const advice = fact(dialog, "Advice");
    expect(advice).toHaveTextContent("Ready to accept");
    expect(advice).toHaveTextContent("Thresholds met, the server says");
    expect(advice).toHaveTextContent("Words only the server knows");
    const runs = fact(dialog, "Graded runs");
    expect(runs.compareDocumentPosition(advice) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    const text = within(dialog).getByText("The complete proposal text");
    expect(advice.compareDocumentPosition(text) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(await axeViolations(dialog)).toEqual([]);
  });

  const opinion = (memory_id: string, over: Partial<CuratorOpinion> = {}): CuratorOpinion => ({
    memory_id,
    // Titles no client could hold: the words on screen are the server's.
    verdict: { code: "does_not_fit", title: "Does not fit, the server says" },
    reason: { code: "not_durable", title: "True for one task only" },
    ...over,
  });
  const opinionLine = (key: string) =>
    within(screen.getByRole("button", { name: key }).closest("tr") as HTMLElement).queryByTestId("proposal-opinion");

  it("shows the model opinion apart from the advice for an admin", async () => {
    const advised: MemoryProposal = { ...P, advice: "accept", advice_reasons: [READY] };
    const plain: MemoryProposal = { ...P, memory_id: "m2", memory_key: "standup_time" };
    vi.mocked(curatorStatus).mockResolvedValue({ opinions: { items: [opinion("m1")] } });
    await show([advised, plain]);
    // One read, for the opinions on the rows listed.
    await waitFor(() => expect(curatorStatus).toHaveBeenCalledTimes(1));
    expect(vi.mocked(curatorStatus).mock.calls[0][0]).toEqual(SCOPE);
    expect(vi.mocked(curatorStatus).mock.calls[0][1]).toMatchObject({
      sections: ["opinions"],
      memoryIds: ["m1", "m2"],
    });
    // The last line of the Fact cell, after the advice and outside its badge and chips.
    const line = await waitFor(() => {
      const found = opinionLine("deploy_window");
      if (!found) throw new Error("no opinion line yet");
      return found;
    });
    expect(line).toHaveTextContent(/^Model opinion: Does not fit, the server says$/);
    const advice = screen.getByText(READY.title);
    expect(advice.compareDocumentPosition(line) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(line.contains(advice)).toBe(false);
    expect(advice.parentElement?.contains(line)).toBe(false);
    expect(line.parentElement?.lastElementChild).toBe(line);
    // The advice is what the server sent with the proposal: the opinion changes none of it.
    expect(screen.getByText("Ready to accept")).toBeInTheDocument();
    // A row without an opinion has no line, and the list says nothing about evidence.
    expect(opinionLine("standup_time")).toBeNull();
    expect(screen.queryByText(/not evidence/)).toBeNull();

    // The review shows it as its own fact, after the advice, and says once what it is.
    const dialog = await open();
    const said = fact(dialog, "Model opinion");
    expect(said).toHaveTextContent("Does not fit, the server says. True for one task only.");
    expect(said).toHaveTextContent("An opinion is not evidence.");
    expect(said).not.toHaveTextContent("Needs a new opinion");
    const dialogAdvice = fact(dialog, "Advice");
    expect(dialogAdvice).not.toHaveTextContent("Does not fit");
    expect(dialogAdvice.compareDocumentPosition(said) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(within(dialog).getAllByText(/An opinion is not evidence\./)).toHaveLength(1);
    expect(await axeViolations(dialog)).toEqual([]);
  });

  it.each(["viewer", "writer"] as const)("makes no opinions call below admin: %s", async (role) => {
    signIn(role);
    vi.mocked(curatorStatus).mockResolvedValue({ opinions: { items: [opinion("m1")] } });
    await show([P]);
    expect(opinionLine("deploy_window")).toBeNull();
    const dialog = await open();
    expect(curatorStatus).not.toHaveBeenCalled();
    expect(within(dialog).queryByText("Model opinion")).toBeNull();
  });

  it("a withheld opinion shows the reason and no verdict", async () => {
    // Fails when a proposal whose opinion stopped applying looks like one no model was
    // asked about, or when the row or the review still shows what the model said.
    const plain: MemoryProposal = { ...P, memory_id: "m2", memory_key: "standup_time" };
    // Words no client could hold: the reason on screen is the server's.
    const withheld = [{ memory_id: "m1", reason: "proposal_changed", title: "Text changed, the server says" }];
    vi.mocked(curatorStatus).mockResolvedValue({ opinions: { items: [], withheld } });
    await show([P, plain]);
    await waitFor(() =>
      expect(opinionLine("deploy_window")).toHaveTextContent(/^Needs a new opinion: Text changed, the server says$/),
    );
    // A proposal with neither a verdict nor an entry shows nothing.
    expect(opinionLine("standup_time")).toBeNull();
    const dialog = await open();
    const said = fact(dialog, "Model opinion");
    expect(said).toHaveTextContent(/Needs a new opinion\. Text changed, the server says\.$/);
    expect(said).not.toHaveTextContent("Does not fit");
    expect(within(dialog).queryByText(/not evidence/)).toBeNull();
    expect(await axeViolations(dialog)).toEqual([]);
  });

  it("an older replica's earlier-guide item reads as withheld", async () => {
    // A server one release behind serves the opinion in `items`, marked `earlier_guide`,
    // and sends no `withheld` list. Fails when its verdict is shown: it answers a guide the
    // namespace no longer has.
    vi.mocked(curatorStatus).mockResolvedValue({ opinions: { items: [opinion("m1", { earlier_guide: true })] } });
    await show([P]);
    await waitFor(() =>
      expect(opinionLine("deploy_window")).toHaveTextContent(/^Needs a new opinion: Guide changed since opinion$/),
    );
    const dialog = await open();
    const said = fact(dialog, "Model opinion");
    expect(said).toHaveTextContent(/Needs a new opinion\. Guide changed since opinion\.$/);
    expect(said).not.toHaveTextContent("Does not fit");
    expect(said).not.toHaveTextContent("True for one task only");
    expect(within(dialog).queryByText(/not evidence/)).toBeNull();
  });

  it("leaves the rows as they are when the opinions cannot be read, and offers Retry", async () => {
    // Fails when the failure draws an alert or a toast over a list that is whole without
    // the opinions, names a request the tab never read, or leaves no way to read again.
    vi.mocked(curatorStatus).mockRejectedValue(new Error("no answer"));
    await show([P]);
    const state = screen.getByTestId("opinions-request-state");
    await waitFor(() => expect(state).toHaveTextContent(/^Couldn't load the model's opinions: no answer$/));
    expect(curatorStatus).toHaveBeenCalledTimes(1);
    expect(opinionLine("deploy_window")).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(curatorStatus).toHaveBeenCalledTimes(2));
    const dialog = await open();
    expect(within(dialog).queryByText("Model opinion")).toBeNull();
    expect(screen.queryByRole("alert")).toBeNull();
    expect(toastError).not.toHaveBeenCalled();
  });

  it("a list that cannot be read shows its own Retry alone", async () => {
    // Fails when the tab draws two buttons named Retry, the opinions' above the list's.
    vi.mocked(curatorStatus).mockRejectedValue(new Error("no answer"));
    await show([P]);
    const state = screen.getByTestId("opinions-request-state");
    await waitFor(() => expect(state).toHaveTextContent("Couldn't load the model's opinions: no answer"));
    vi.mocked(api.listProposals).mockRejectedValueOnce(new Error("down"));
    await userEvent.click(screen.getByRole("button", { name: "Oldest first" }));
    await screen.findByText("Couldn't load proposals");
    expect(screen.getAllByRole("button", { name: "Retry" })).toHaveLength(1);
    expect(state).toBeEmptyDOMElement();

    // The list read again has rows whose opinions the tab reads, and says so when it cannot.
    vi.mocked(api.listProposals).mockResolvedValueOnce({ proposals: [P], total: 1 });
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(curatorStatus).toHaveBeenCalledTimes(2));
    await waitFor(() => expect(state).toHaveTextContent("Couldn't load the model's opinions: no answer"));
    expect(screen.getAllByRole("button", { name: "Retry" })).toHaveLength(1);
  });

  it("keeps the opinion lines while the list is read again", async () => {
    // Fails when a new read of the list removes the lines before the opinions answer: the
    // rows would change height twice under the pointer.
    const plain: MemoryProposal = { ...P, memory_id: "m2", memory_key: "standup_time" };
    listed = [P, plain];
    vi.mocked(api.listProposals).mockImplementation(async () => ({ proposals: [P, plain], total: 2 }));
    type Answer = Awaited<ReturnType<typeof curatorStatus>>;
    let answer: (said: Answer) => void = () => {};
    let fail: (e: Error) => void = () => {};
    vi.mocked(curatorStatus)
      .mockResolvedValueOnce({ opinions: { items: [opinion("m1")] } })
      .mockImplementationOnce(() => new Promise<Answer>((resolve) => (answer = resolve)))
      .mockImplementationOnce(() => new Promise<Answer>((_, reject) => (fail = reject)));
    render(<ProposalsPanel />);
    await waitFor(() => expect(opinionLine("deploy_window")).not.toBeNull());

    // The list answers again and the opinions on its rows are asked for.
    await userEvent.click(screen.getByRole("button", { name: "Oldest first" }));
    await waitFor(() => expect(curatorStatus).toHaveBeenCalledTimes(2));
    await act(async () => {});
    expect(opinionLine("deploy_window")).not.toBeNull();
    // The answer is what the rows then show.
    await act(async () => answer({ opinions: { items: [opinion("m2")] } }));
    expect(opinionLine("deploy_window")).toBeNull();
    expect(opinionLine("standup_time")).not.toBeNull();

    // A read that fails is no word that the opinions are gone: the rows keep their lines,
    // and the tab offers to read again.
    await userEvent.click(screen.getByRole("button", { name: "Newest first" }));
    await waitFor(() => expect(curatorStatus).toHaveBeenCalledTimes(3));
    await act(async () => {});
    expect(opinionLine("standup_time")).not.toBeNull();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    await act(async () => fail(new Error("no answer")));
    expect(opinionLine("standup_time")).not.toBeNull();
    expect(opinionLine("deploy_window")).toBeNull();
    expect(screen.getByRole("button", { name: "Retry" })).toBeInTheDocument();
  });

  it("shows no advice for an answer without the fields", async () => {
    // A server a release behind: `ready` alone, which the tab does not turn into advice.
    await show([P]);
    expect(P.ready).toBe("accept");
    expect(screen.queryByText(/ready to accept/i)).toBeNull();
    const row = screen.getByRole("button", { name: P.memory_key }).closest("tr") as HTMLElement;
    // After the checkbox cell: Fact, Agent, Proposed by, Graded runs.
    expect(within(row).getAllByRole("cell")[4]).toHaveTextContent(/4 passed · 0 failed$/);
    const dialog = await open();
    expect(within(dialog).queryByText("Advice")).toBeNull();
    expect(within(dialog).queryByText(/ready to accept/i)).toBeNull();
  });

  it("says an accepted fact that contradicts another waits in Conflicts", async () => {
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 1,
      results: [{ memory_key: "deploy_window", decided: true, status: "conflicted", reason: "" }],
    });
    await show([P]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [], total: 0 });
    await open();
    await userEvent.click(screen.getByRole("button", { name: "Accept reviewed fact" }));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith("Accepted; it contradicts another fact, so it waits in Conflicts", "ok"),
    );
  });

  /** Accepts `P` from its review over an answer whose result carries `over`. */
  const acceptOver = async (over: Partial<ProposalDecision>) => {
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 1,
      results: [{ memory_key: "deploy_window", decided: true, status: "active", reason: "", ...over }],
    });
    await show([P]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [], total: 0 });
    await open();
    await userEvent.click(screen.getByRole("button", { name: "Accept reviewed fact" }));
    await waitFor(() => expect(toast).toHaveBeenCalled());
  };
  const verdicts = (found: number, missed: number) => ({
    checked: true,
    verdict_counts: { found, not_in_cited_revision: missed, unchecked: 0 },
  });

  it("an accept with a citation not found says so in a toast that stays", async () => {
    // Fails when the server's check after an acceptance reaches no screen, when the toast
    // names no key once the review is closed, or when it leaves on a clock.
    await acceptOver({ citation_check: verdicts(3, 2) });
    expect(toast).toHaveBeenCalledTimes(1);
    expect(toast).toHaveBeenCalledWith("Accepted deploy_window. 2 of its 5 citations were not found.", "info", {
      stays: true,
    });
  });

  it("an accept whose citations were found, were not checked, or that cites nothing toasts as before", async () => {
    // Fails when a check that found everything, or one that did not run, is said to have
    // missed a citation.
    for (const citation_check of [verdicts(3, 0), { checked: false, reason: "over_budget" }, null]) {
      await acceptOver({ citation_check });
      expect(toast).toHaveBeenCalledTimes(1);
      expect(toast).toHaveBeenCalledWith("Accepted", "ok");
      cleanup();
      vi.mocked(toast).mockClear();
      // The panel opens afresh, at an address that names no proposal.
      window.history.replaceState(null, "", HOME);
    }
  });

  it("a conflicted accept with a citation not found says both", async () => {
    // Fails when the citation sentence replaces where the accepted fact waits, or the
    // other way round.
    await acceptOver({ status: "conflicted", citation_check: verdicts(2, 1) });
    expect(toast).toHaveBeenCalledWith(
      "Accepted deploy_window; it contradicts another fact, so it waits in Conflicts. 1 of its 3 citations was not found.",
      "info",
      { stays: true },
    );
  });

  it("holds every row until the list is read again after a decision", async () => {
    let answer: (v: Listed) => void = () => {};
    const lone = { ...P, memory_id: "m3", memory_key: "standup_time" };
    await show([P, lone]);
    vi.mocked(api.listProposals).mockImplementationOnce(() => new Promise((r) => (answer = r)));
    await open();
    await userEvent.click(screen.getByRole("button", { name: "Accept reviewed fact" }));
    await waitFor(() => expect(api.listProposals).toHaveBeenCalledTimes(2));
    const other = screen.getByRole("button", { name: "standup_time" });
    expect(other).toHaveAttribute("aria-disabled", "true");
    await userEvent.click(other);
    expect(api.getMemoryById).toHaveBeenCalledTimes(1);
    await act(async () => answer({ proposals: [lone], total: 1 }));
    await waitFor(() =>
      expect(screen.getByRole("button", { name: "standup_time" })).not.toHaveAttribute("aria-disabled"),
    );
  });

  it("a row names who proposed it, and the cell is empty for a server that sends none", async () => {
    const { actor: _none, ...unnamed } = { ...P, memory_id: "m2", memory_key: "standup_time" };
    await show([{ ...P, actor: "human:bob@example.com" }, unnamed]);
    expect(screen.getByRole("columnheader", { name: "Proposed by" })).toBeInTheDocument();
    // An administrator's row leads with its checkbox cell, which the slice leaves out.
    const cells = (key: string) =>
      within(screen.getByRole("button", { name: key }).closest("tr") as HTMLElement)
        .getAllByRole("cell")
        .slice(1);
    expect(cells("deploy_window")[2]).toHaveTextContent("bob@example.com");
    // The table repeats the column's name in each cell for a narrow screen; nothing follows it.
    expect(cells("standup_time")[2]).toHaveTextContent(/^Proposed by$/);
  });

  it("the dialog shows the proposer, the agent, when it was first proposed and its graded runs above the text", async () => {
    await show([{ ...P, graded_passes: 4, graded_fails: 1 }]);
    const dialog = await open();
    expect(fact(dialog, "Key")).toHaveTextContent(P.memory_key);
    expect(fact(dialog, "Proposed by")).toHaveTextContent("Release Bot bot");
    expect(fact(dialog, "Proposed by")).toHaveTextContent("an agent");
    expect(fact(dialog, "Agent")).toHaveTextContent("claude-code");
    expect(fact(dialog, "First proposed").querySelector("time")).toHaveAttribute(
      "dateTime",
      "2000-01-01T00:00:00.000Z",
    );
    expect(fact(dialog, "Graded runs")).toHaveTextContent("4 passed · 1 failed");
    const text = within(dialog).getByText("The complete proposal text");
    const facts = fact(dialog, "Graded runs").closest("dl") as HTMLElement;
    expect(facts.compareDocumentPosition(text) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it("the review says the runs started after this text was written", async () => {
    await show([{ ...P, graded_passes: 4, graded_fails: 1, graded_set_aside: 0 }]);
    const runs = fact(await open(), "Graded runs");
    expect(runs).toHaveTextContent("4 passed · 1 failed");
    expect(runs).toHaveTextContent("Graded runs that started after this text was written.");
    expect(runs).not.toHaveTextContent("this key");
    expect(runs).not.toHaveTextContent("set aside");
  });

  it("the review says no graded run started after this text was written when none did", async () => {
    await show([{ ...P, graded_passes: 0, graded_fails: 0, graded_set_aside: 0, ready: "" }]);
    const runs = fact(await open(), "Graded runs");
    expect(runs).toHaveTextContent("No graded run started after this text was written.");
    expect(runs).not.toHaveTextContent("passed");
    expect(runs).not.toHaveTextContent("this key");
    expect(runs).not.toHaveTextContent("set aside");
  });

  it.each([
    [1, "1 earlier run was set aside."],
    [3, "3 earlier runs were set aside."],
  ])("runs set aside are counted in the review (%i)", async (setAside, sentence) => {
    await show([{ ...P, graded_passes: 0, graded_fails: 0, graded_set_aside: setAside, ready: "" }]);
    const runs = fact(await open(), "Graded runs");
    expect(runs).toHaveTextContent("No graded run started after this text was written.");
    expect(runs).toHaveTextContent(sentence);
    expect(runs).not.toHaveTextContent("passed");
  });

  it("an answer without the field keeps the old sentence", async () => {
    await show([{ ...P, graded_passes: 4, graded_fails: 1 }]);
    const runs = fact(await open(), "Graded runs");
    expect(runs).toHaveTextContent("Graded runs relied on this key, not on this exact text.");
    expect(runs).not.toHaveTextContent("this text was written");
    expect(runs).not.toHaveTextContent("set aside");
  });

  it("says no graded run has used the key when none has", async () => {
    await show([{ ...P, graded_passes: 0, graded_fails: 0, ready: "" }]);
    const dialog = await open();
    const runs = fact(dialog, "Graded runs");
    expect(runs).toHaveTextContent("No graded run has used this key.");
    expect(runs).not.toHaveTextContent("passed");
  });

  it("says so when the reader proposed it", async () => {
    vi.mocked(api.getNamespace).mockResolvedValue({ review_policy: "independent" } as never);
    await show([{ ...P, actor: "human:Alice" }]);
    const dialog = await open();
    const by = fact(dialog, "Proposed by");
    expect(by).toHaveTextContent("a person");
    expect(by).toHaveTextContent("You proposed this, so another administrator accepts it.");
    // A hint: the server's answer decides, so the decision stays available.
    expect(screen.getByRole("button", { name: "Accept reviewed fact" })).not.toHaveAttribute("aria-disabled");
  });

  // Fails if the reader is told another administrator accepts their own proposal where the
  // namespace does not require independent review, and so they accept it themselves.
  it("says nothing of another administrator where the namespace requires no independent review", async () => {
    vi.mocked(api.getNamespace).mockResolvedValue({ review_policy: "off" } as never);
    await show([{ ...P, actor: "human:Alice" }]);
    const dialog = await open();
    const by = fact(dialog, "Proposed by");
    expect(by).toHaveTextContent("a person");
    expect(by).not.toHaveTextContent("another administrator");
  });

  it("shows no proposer for a server that sends none", async () => {
    const { actor: _none, ...unnamed } = P;
    await show([unnamed]);
    const dialog = await open();
    expect(within(dialog).queryByText("Proposed by")).toBeNull();
    expect(fact(dialog, "Agent")).toHaveTextContent("claude-code");
  });

  it("shows where a copy came from", async () => {
    await show([{ ...P, copied_from: "field-notes", copy_rule: "shared@3" }]);
    // Nothing is added to the list row.
    expect(screen.getByRole("table")).not.toHaveTextContent("field-notes");
    const dialog = await open();
    const line = fact(dialog, "Copied from");
    expect(line).toHaveTextContent(/^field-notes by copy rule shared, revision 3$/);
    // Directly after the key.
    expect(fact(dialog, "Key").nextElementSibling).toHaveTextContent(/^Copied from$/);
    // In words: no operation, no wire field and no stored form of the rule.
    const { names } = await opNames();
    expect(names.has("memory.proposals")).toBe(true);
    for (const stored of [...names, "copied_from", "copy_rule", "shared@3"]) {
      expect(line.textContent).not.toContain(stored);
    }
  });

  // Fails when the Source row is missing from the review, stands anywhere but after the
  // copy origin, or the reason the server gave for an unreadable source is not a chip.
  it("the review shows the source after the copy origin", async () => {
    const state = "unavailable" as const;
    const gone = { source_class: "extracted", kind: "conversation", refs: [], state };
    const reasons = [
      { code: "untested", title: "No graded run relied on it" },
      { code: "source_unavailable", title: "Source cannot be read" },
    ];
    const copy = { copied_from: "field-notes", copy_rule: "shared@3" };
    await show([{ ...P, ...copy, source: gone, advice: "", advice_reasons: reasons }]);
    // The reason is a chip of the list row, in the server's words.
    expect(screen.getByRole("table")).toHaveTextContent("Source cannot be read");
    const dialog = await open();
    expect(fact(dialog, "Copied from").nextElementSibling).toHaveTextContent(/^Source$/);
    expect(fact(dialog, "Source")).toHaveTextContent(
      "A conversation. Cannot be read: it no longer exists, or you may not read it.",
    );
    expect(fact(dialog, "Source").nextElementSibling).toHaveTextContent(/^Proposed by$/);
    expect(fact(dialog, "Advice")).toHaveTextContent("Source cannot be read");
  });

  // Fails when the reason the server gave for text another key also holds is not a chip
  // of the row and of the review, when the Same text row is missing or stands anywhere
  // but after the source, or when its link does not open the other key's review.
  it("the row shows the reason chip the server sent", async () => {
    const reasons = [
      { code: "untested", title: "No graded run relied on it" },
      { code: "same_text_pending", title: "Same text also proposed" },
    ];
    const none = { source_class: "", kind: "manual", refs: [], state: "not_recorded" as const };
    const first = { ...P, source: none, advice: "" as const, advice_reasons: reasons };
    const other = { ...first, memory_id: "m2", memory_key: "deploy_day", same_text_keys: [P.memory_key] };
    await show([{ ...first, same_text_keys: ["deploy_day"], same_text_total: 1 }]);
    expect(screen.getByRole("table")).toHaveTextContent("Same text also proposed");
    const dialog = await open();
    expect(fact(dialog, "Advice")).toHaveTextContent("Same text also proposed");
    expect(fact(dialog, "Source").nextElementSibling).toHaveTextContent(/^Same text$/);
    expect(fact(dialog, "Same text")).toHaveTextContent("Also proposed under deploy_day");
    // The link names the other key in the address, and the read by key opens its review.
    listed = [first, { ...other, same_text_total: 1 }];
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [listed[1]], total: 1 });
    await userEvent.click(within(dialog).getByRole("button", { name: "deploy_day" }));
    await waitFor(() =>
      expect(fact(screen.getByRole("dialog", { name: "Review proposal" }), "Key")).toHaveTextContent("deploy_day"),
    );
    expect(api.listProposals).toHaveBeenLastCalledWith(SCOPE, expect.objectContaining({ keys: ["deploy_day"] }));
    expect(address()).toBe(`${HOME}&key=deploy_day`);
    expect(fact(screen.getByRole("dialog", { name: "Review proposal" }), "Same text")).toHaveTextContent(
      `Also proposed under ${P.memory_key}`,
    );
  });

  it("omits the line when the server names no rule's run", async () => {
    // A server a release behind sends neither field, and a proposal no rule's run wrote has
    // both empty. A source without a rule is no answer of the server: no line either.
    const written = { ...P, memory_id: "m2", memory_key: "standup_time", copied_from: "", copy_rule: "" };
    const sourceAlone = { ...P, memory_id: "m3", memory_key: "pager_rota", copied_from: "field-notes", copy_rule: "" };
    await show([P, written, sourceAlone]);
    for (const key of [P.memory_key, "standup_time", "pager_rota"]) {
      const dialog = await open(key);
      expect(within(dialog).queryByText("Copied from")).toBeNull();
      expect(fact(dialog, "Key").nextElementSibling).toHaveTextContent(/^Proposed by$/);
      await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
      await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    }
  });

  it("Reject sends the hash of the text shown and the reason", async () => {
    const shown = "c".repeat(64);
    vi.mocked(api.getMemoryById).mockResolvedValueOnce(whole(P, { content_sha256: shown, version: 2 }));
    await show([P]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [], total: 0 });
    await open();
    const reason = screen.getByRole("textbox", { name: "Reason for rejecting" });
    expect(reason).toHaveAccessibleDescription(
      "Optional. Kept on the rejected fact. This tab cannot undo a rejection: an API call puts a rejected fact back in the queue.",
    );
    expect(reason).toHaveAttribute("maxlength", "512");
    await userEvent.type(reason, "  Out of date ");
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        ["deploy_window"],
        "reject",
        { deploy_window: shown },
        "Out of date",
      ),
    );
  });

  it("Accept sends no reason", async () => {
    // The client drops the reason of an acceptance, so this case runs it and reads the request.
    const actual = await vi.importActual<typeof import("../../api")>("../../api");
    vi.mocked(api.decideProposals).mockImplementationOnce(actual.decideProposals);
    const fetchMock = vi.fn(async (_url: string, _init?: RequestInit) => Response.json({ decided: 1, results: [] }));
    vi.stubGlobal("fetch", fetchMock);
    await show([P]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [], total: 0 });
    await open();
    await userEvent.type(screen.getByRole("textbox", { name: "Reason for rejecting" }), "typed, then accepted");
    await userEvent.click(screen.getByRole("button", { name: "Accept reviewed fact" }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Accepted", "ok"));
    const sent = fetchMock.mock.calls.filter(([url]) => url.endsWith("/v1/memory.proposal_decide"));
    expect(sent).toHaveLength(1);
    const { consumer: _every, ...body } = JSON.parse(String(sent[0][1]?.body));
    expect(body).toEqual({
      ...SCOPE,
      memory_keys: ["deploy_window"],
      decision: "accept",
      approved_sha256: { deploy_window: P.content_sha256 },
    });
  });

  it("a decision that fails keeps the review open, with its text and the typed reason", async () => {
    vi.mocked(api.decideProposals).mockRejectedValueOnce(new Error("no answer"));
    await show([P]);
    const dialog = await open();
    await userEvent.type(screen.getByRole("textbox", { name: "Reason for rejecting" }), "Out of date");
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    await waitFor(() => expect(toastError).toHaveBeenCalledWith("Decision failed", expect.any(Error)));
    // Nothing was decided: both decisions are offered again over the same review.
    await waitFor(() => expect(screen.getByRole("button", { name: "Reject" })).toBeEnabled());
    expect(dialog).toBeInTheDocument();
    expect(within(dialog).getByText("The complete proposal text")).toBeInTheDocument();
    expect(screen.getByRole("textbox", { name: "Reason for rejecting" })).toHaveValue("Out of date");
    expect(address()).toBe(`${HOME}&key=deploy_window`);
    // The list holds what it held, so it is not read again.
    expect(api.listProposals).toHaveBeenCalledTimes(1);
    // The second try sends the reason typed before the first.
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [], total: 0 });
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    await screen.findByText("No proposals");
    expect(api.decideProposals).toHaveBeenCalledTimes(2);
    expect(api.decideProposals).toHaveBeenLastCalledWith(
      SCOPE,
      ["deploy_window"],
      "reject",
      { deploy_window: P.content_sha256 },
      "Out of date",
    );
  });

  it("a shared key is decided from its row", async () => {
    // Fails when the review of a key two proposals hold offers no decision, or sends
    // anything but the hash read for the row it opened.
    const other = { ...P, memory_id: "m2", agent: "nightly-agent", content_sha256: "d".repeat(64) };
    await show([P, other]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [P], total: 1 });
    await userEvent.click(screen.getAllByRole("button", { name: "deploy_window" })[1]);
    const dialog = await screen.findByRole("dialog", { name: "Review proposal" });
    await within(dialog).findByText("The complete proposal text");
    expect(api.getMemoryById).toHaveBeenCalledWith("acme", "m2");
    for (const name of ["Reject", "Accept reviewed fact"])
      expect(screen.getByRole("button", { name })).not.toHaveAttribute("aria-disabled");
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        ["deploy_window"],
        "reject",
        { deploy_window: other.content_sha256 },
        "",
      ),
    );
    // The key's other proposal is still listed, and is accepted under its own hash.
    await waitFor(() =>
      expect(screen.getByRole("button", { name: "deploy_window" })).not.toHaveAttribute("aria-disabled"),
    );
    await open();
    await userEvent.click(screen.getByRole("button", { name: "Accept reviewed fact" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenLastCalledWith(
        SCOPE,
        ["deploy_window"],
        "accept",
        { deploy_window: P.content_sha256 },
        "",
      ),
    );
  });

  it("offers no decision on a text whose hash is not the listed one while another proposal holds its key", async () => {
    // Fails when a review sends a hash that names no pending row of a key several proposals
    // hold: the server answers changed, and reading the text again cannot help.
    const other = { ...P, memory_id: "m2", agent: "nightly-agent", content_sha256: "d".repeat(64) };
    vi.mocked(api.getMemoryById).mockImplementation(async (_org, id) =>
      id === "m1" ? whole(P, { content_sha256: "e".repeat(64) }) : whole(other),
    );
    await show([P, other]);
    const dialog = await open();
    for (const name of ["Reject", "Accept reviewed fact"]) {
      const button = within(dialog).getByRole("button", { name });
      expect(button).toHaveAttribute("aria-disabled", "true");
      expect(button).toHaveAccessibleDescription(HASH_NOT_LISTED);
      await userEvent.click(button);
    }
    expect(api.decideProposals).not.toHaveBeenCalled();
  });

  it("decides a sensitive proposal of a key another proposal holds from its review", async () => {
    // Fails when a review compares the hash of a sensitive row, which the list does not serve:
    // with no checkbox, the dashboard could not decide that row at all.
    const high = { ...P, sensitivity: "high" as const, value_preview: "", content_sha256: "" };
    const other = { ...P, memory_id: "m2", agent: "nightly-agent", content_sha256: "d".repeat(64) };
    const read = "e".repeat(64);
    vi.mocked(api.getMemoryById).mockImplementation(async (_org, id) =>
      id === "m1" ? whole(high, { content_sha256: read }) : whole(other),
    );
    await show([high, other]);
    const dialog = await open();
    for (const name of ["Reject", "Accept reviewed fact"])
      expect(within(dialog).getByRole("button", { name })).not.toHaveAttribute("aria-disabled");
    await userEvent.click(within(dialog).getByRole("button", { name: "Reject" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(SCOPE, ["deploy_window"], "reject", { deploy_window: read }, ""),
    );
  });

  it("offers no decision on a text that another listed proposal of its key lists", async () => {
    // Fails when a review sends, for the row it read, the hash the list serves for another
    // row of the key: the server decides that row, or neither.
    const other = { ...P, memory_id: "m2", agent: "nightly-agent", content_sha256: "d".repeat(64) };
    // The full read of the first row answers the hash listed for the second.
    vi.mocked(api.getMemoryById).mockImplementation(async (_org, id) =>
      id === "m1" ? whole(P, { content_sha256: other.content_sha256 }) : whole(other),
    );
    await show([P, other]);
    const dialog = await open();
    for (const name of ["Reject", "Accept reviewed fact"]) {
      const button = within(dialog).getByRole("button", { name });
      expect(button).toHaveAttribute("aria-disabled", "true");
      expect(button).toHaveAccessibleDescription(HASH_LISTED_ELSEWHERE);
      await userEvent.click(button);
    }
    // No reason is typed for a rejection that cannot be sent.
    expect(within(dialog).getByRole("textbox", { name: "Reason for rejecting" })).toBeDisabled();
    expect(api.decideProposals).not.toHaveBeenCalled();
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    // The read of the second row answers its own listed hash, which names it.
    await userEvent.click(screen.getAllByRole("button", { name: "deploy_window" })[1]);
    await within(await screen.findByRole("dialog", { name: "Review proposal" })).findByText(
      "The complete proposal text",
    );
    for (const name of ["Reject", "Accept reviewed fact"])
      expect(screen.getByRole("button", { name })).not.toHaveAttribute("aria-disabled");
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        ["deploy_window"],
        "reject",
        { deploy_window: other.content_sha256 },
        "",
      ),
    );
  });

  it("opening a proposal writes its key to the address and closing drops it", async () => {
    await show([P]);
    const length = window.history.length;
    await open();
    expect(address()).toBe(`${HOME}&key=deploy_window`);
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(address()).toBe(HOME);
    // Closing returns the focus to the row's key.
    await waitFor(() => expect(screen.getByRole("button", { name: "deploy_window" })).toHaveFocus());
    await open();
    await userEvent.click(screen.getByRole("button", { name: "Close" }));
    expect(address()).toBe(HOME);
    // A decision drops it too, and the focus goes to the panel: the decided row leaves.
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [], total: 0 });
    await open();
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    await screen.findByText("No proposals");
    expect(address()).toBe(HOME);
    expect(screen.getByText("No proposals").closest("[tabindex='-1']")).toHaveFocus();
    expect(window.history.length).toBe(length);
  });

  it("the key in the address opens its dialog", async () => {
    showLinked("deploy_window", [P], { proposals: [P], total: 1 });
    const dialog = await screen.findByRole("dialog", { name: "Review proposal" });
    await within(dialog).findByText("The complete proposal text");
    // No row has to be on screen behind it, so the review names the key itself.
    expect(fact(dialog, "Key")).toHaveTextContent(P.memory_key);
    expect(api.listProposals).toHaveBeenCalledWith(SCOPE, expect.objectContaining({ keys: ["deploy_window"] }));
    // One read beside the list's.
    expect(api.listProposals).toHaveBeenCalledTimes(2);
    expect(api.getMemoryById).toHaveBeenCalledWith("acme", "m1");
    expect(address()).toBe(`${HOME}&key=deploy_window`);
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(address()).toBe(HOME);
    // No row opened it: the focus goes to the panel.
    expect(screen.getByRole("table", { name: "Proposals" }).closest("[tabindex='-1']")).toHaveFocus();
  });

  it("Back to an address that names a key opens it, and to one that names none closes it", async () => {
    await show([P]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [P], total: 1 });
    window.history.replaceState(null, "", `${HOME}&key=deploy_window`);
    act(() => void window.dispatchEvent(new PopStateEvent("popstate")));
    await screen.findByRole("dialog", { name: "Review proposal" });
    window.history.replaceState(null, "", HOME);
    act(() => void window.dispatchEvent(new PopStateEvent("popstate")));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  });

  it("a key that is not pending shows the missing notice, and dismissing it drops the key", async () => {
    showLinked("gone_key", [P], { proposals: [], total: 0 });
    const missing = await notice("No pending proposal has this key.");
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(address()).toBe(`${HOME}&key=gone_key`);
    await userEvent.click(within(missing).getByRole("button", { name: "close" }));
    expect(screen.queryByText("No pending proposal has this key.")).toBeNull();
    expect(address()).toBe(HOME);
    // The button pressed leaves with the notice: the focus goes to the panel.
    expect(screen.getByRole("table", { name: "Proposals" }).closest("[tabindex='-1']")).toHaveFocus();
  });

  it("a link to a shared key shows the notice", async () => {
    // Fails when a link that names a key, and no row of it, opens one of the key's proposals.
    const other = { ...P, memory_id: "m2", agent: "cursor" };
    showLinked("deploy_window", [P, other], { proposals: [P, other], total: 2 });
    await notice("2 pending proposals hold this key, so this link opens none of them.");
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(api.getMemoryById).not.toHaveBeenCalled();
  });

  it("a server that ignores the key filter still opens the right row", async () => {
    const asked = { ...P, memory_id: "m2", memory_key: "standup_time" };
    showLinked("standup_time", [P, asked], {
      proposals: [P, asked],
      total: 2,
      ignored_args: ["memory_keys"],
    });
    await screen.findByRole("dialog", { name: "Review proposal" });
    expect(api.getMemoryById).toHaveBeenCalledWith("acme", "m2");
  });

  it("a server that ignores the key filter says the proposal is not among the newest listed", async () => {
    showLinked("old_key", [P], { proposals: [P], total: 140, ignored_args: ["memory_keys"] });
    await notice("This proposal is not among the newest 1 listed.");
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("says a proposal could not be opened, and keeps the key for a reload", async () => {
    const failed = new Error("unreachable");
    showLinked("deploy_window", [P], failed);
    await waitFor(() => expect(toastError).toHaveBeenCalledWith("Couldn't open the proposal", failed, { read: true }));
    expect(address()).toBe(`${HOME}&key=deploy_window`);
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  // The address names key_a, and its read is still out when a click opens a row: another
  // key's, or key_a's own.
  describe.each(["key_b", "key_a"])("with the review of %s opened by a click", (opened) => {
    it.each<[string, Listed | Error]>([
      ["with a match", { proposals: [{ ...P, memory_id: "ma", memory_key: "key_a" }], total: 1 }],
      ["with no match", { proposals: [], total: 0 }],
      ["with a failure", new Error("unreachable")],
    ])("a read of the address's key that answers late %s leaves that review as it is", async (_how, late) => {
      const a = { ...P, memory_id: "ma", memory_key: "key_a" };
      const b = { ...P, memory_id: "mb", memory_key: "key_b" };
      const answer = showLinkedHeld("key_a", [a, b]);
      await screen.findAllByText("key_b");
      const dialog = await open(opened);
      await userEvent.type(screen.getByRole("textbox", { name: "Reason for rejecting" }), "Out of date");
      await answer(late);
      expect(screen.getByRole("dialog", { name: "Review proposal" })).toBe(dialog);
      expect(fact(dialog, "Key")).toHaveTextContent(opened);
      expect(within(dialog).getByText("The complete proposal text")).toBeInTheDocument();
      expect(screen.getByRole("textbox", { name: "Reason for rejecting" })).toHaveValue("Out of date");
      expect(address()).toBe(`${HOME}&key=${opened}`);
      expect(api.getMemoryById).toHaveBeenCalledTimes(1);
      expect(screen.queryByText("No pending proposal has this key.")).toBeNull();
      expect(toastError).not.toHaveBeenCalled();
    });
  });

  it("the table is one tab stop and Enter opens the current row", async () => {
    const second = { ...P, memory_id: "m2", memory_key: "standup_time" };
    await show([P, second]);
    const keys = ["deploy_window", "standup_time"].map((name) => screen.getByRole("button", { name }));
    await waitFor(() => expect(keys.map((k) => k.tabIndex)).toEqual([0, -1]));
    keys[0].focus();
    await userEvent.keyboard("{ArrowDown}");
    expect(keys[1]).toHaveFocus();
    expect(keys.map((k) => k.tabIndex)).toEqual([-1, 0]);
    vi.mocked(api.getMemoryById).mockResolvedValueOnce(whole(second, { value: "Standup is at ten" }));
    await userEvent.keyboard("{Enter}");
    const dialog = await screen.findByRole("dialog", { name: "Review proposal" });
    expect(await within(dialog).findByText("Standup is at ten")).toBeInTheDocument();
  });

  it("the open dialog has no accessibility violation", async () => {
    await show([P]);
    const dialog = await open();
    expect(await axeViolations(dialog)).toEqual([]);
  });
});

/** A second and a third proposal, each under its own key and its own listed hash. */
const SECOND: MemoryProposal = {
  ...P,
  memory_id: "m2",
  memory_key: "standup_time",
  content_sha256: "b".repeat(64),
  actor: "human:bob@example.com",
  value_preview: "Standup is at ten",
};
const THIRD: MemoryProposal = {
  ...P,
  memory_id: "m3",
  memory_key: "rollback_rule",
  content_sha256: "c".repeat(64),
  value_preview: "Roll back before asking",
};

/** Another pending proposal under the key of `P`, with its own listed hash. */
const TWIN: MemoryProposal = { ...P, memory_id: "m4", agent: "nightly-agent", content_sha256: "d".repeat(64) };

/** The checkboxes of the rows under the key of `P`, in the list's order. */
const siblings = () => screen.getAllByRole("checkbox", { name: "Select deploy_window" });

/** Ticks the checkbox of each key. */
async function pick(...keys: string[]) {
  for (const key of keys) await userEvent.click(screen.getByRole("checkbox", { name: `Select ${key}` }));
}

/** Opens the plan of `decision` over the selection. */
async function plan(decision: "Reject" | "Accept"): Promise<HTMLElement> {
  await userEvent.click(screen.getByRole("button", { name: `${decision}…` }));
  return screen.findByRole("dialog", { name: `${decision} proposals` });
}

/** The plan's or the result's item that names `key`. */
function item(dialog: HTMLElement, key: string): HTMLElement {
  return within(dialog).getByText(key).closest("li") as HTMLElement;
}

/** Each id is read whole as its own text under its own hash, as a full read answers. */
function readsWhole() {
  vi.mocked(api.getMemoryById).mockImplementation(async (_org, id) => {
    const p = listed.find((row) => row.memory_id === id) ?? P;
    return whole(p, { content_sha256: `read-of-${id}`, value: `The complete text of ${p.memory_key}` });
  });
}

/** Two hashes a full read answers, each unlike every listed hash. */
const READ_ONE = "d1".repeat(32);
const READ_TWO = "e2".repeat(32);

/** Each id is read whole as its own text under the hash `hashes` names for it. */
function readsHashes(hashes: Record<string, string>) {
  vi.mocked(api.getMemoryById).mockImplementation(async (_org, id) => {
    const p = listed.find((row) => row.memory_id === id) ?? P;
    return whole(p, { content_sha256: hashes[id], value: `The complete text of ${p.memory_key}` });
  });
}

/** The codes a decision can answer, from the server's table; the set this build words in a
 *  checkout without the server. */
async function serverCodes(): Promise<string[]> {
  const source = await repositoryText("server", "memory/domain/proposal_triage.py");
  if (source === null)
    return [
      "not_found",
      "not_proposed",
      "hash_required",
      "changed",
      "ambiguous",
      "not_independent",
      "proposer_unknown",
      "value_refused",
      "checks_required",
    ];
  return [...source.matchAll(/^[A-Z_]+ = "([a-z_]+)"$/gm)].map((m) => m[1]);
}

describe("a batch of proposals", () => {
  it("offers no selection to a role that cannot decide", async () => {
    // Fails when a checkbox shows for a caller whose batch the server would refuse.
    signIn("viewer");
    await show([P, SECOND]);
    expect(screen.queryByRole("checkbox")).toBeNull();
    expect(screen.queryByRole("columnheader", { name: "Select" })).toBeNull();
    expect(screen.getAllByRole("columnheader")).toHaveLength(5);
  });

  it("gives an administrator a checkbox per row that is never a tab stop", async () => {
    // Fails when a row's checkbox is unnamed, takes a tab stop, or Space does not reach it.
    await show([P, SECOND]);
    expect(screen.getByRole("columnheader", { name: "Select" })).toBeInTheDocument();
    const boxes = ["deploy_window", "standup_time"].map((key) =>
      screen.getByRole("checkbox", { name: `Select ${key}` }),
    );
    await waitFor(() => expect(boxes.map((box) => box.tabIndex)).toEqual([-1, -1]));
    screen.getByRole("button", { name: "standup_time" }).focus();
    await userEvent.keyboard(" ");
    expect(boxes[1]).toBeChecked();
    expect(boxes[0]).not.toBeChecked();
    // The selection takes the count's place, in the primitive's words.
    const bar = screen.getByRole("group", { name: "Proposal count and selection" });
    expect(within(bar).getAllByText("1 selected").length).toBeGreaterThan(0);
    expect(within(bar).getByRole("checkbox", { name: "Select all 2 on this page" })).toBeInTheDocument();
    expect(api.getMemoryById).not.toHaveBeenCalled();
  });

  it("a sensitive row takes no checkbox and says why", async () => {
    // Fails when a row the batch cannot name by its listed hash can be selected.
    const high = { ...P, memory_id: "m5", memory_key: "door_code", value_preview: "", sensitivity: "high" as const };
    await show([P, high, SECOND]);
    expect(screen.getAllByRole("checkbox")).toHaveLength(2);
    const row = (name: string) => screen.getByRole("button", { name }).closest("tr") as HTMLElement;
    expect(within(row("door_code")).queryByRole("checkbox")).toBeNull();
    expect(within(row("door_code")).getByText("Sensitive proposals are decided one at a time.")).toBeInTheDocument();
    expect(within(row("standup_time")).queryByText(/one at a time/)).toBeNull();
    // Select all takes the rows that can be in a batch.
    await pick("deploy_window", "standup_time");
    expect(screen.getByRole("checkbox", { name: "Select all 2 on this page" })).toBeChecked();
  });

  it("the sibling of a selected row cannot be selected", async () => {
    // Fails when two rows of one key enter one batch: by a tick, by Space on the row's key
    // or by Select all.
    await show([P, TWIN, SECOND]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [P, TWIN, SECOND], total: 3 });
    expect(siblings()).toHaveLength(2);
    for (const box of siblings()) expect(box).toBeEnabled();
    // Each row of the key says that a batch takes one of them, ticked or not; the row of
    // another key says nothing.
    const first = screen.getAllByRole("button", { name: "deploy_window" })[0];
    expect(screen.getAllByText(ONE_PER_BATCH)).toHaveLength(2);
    await userEvent.click(siblings()[1]);
    expect(siblings()[1]).toBeChecked();
    expect(screen.getAllByText(ONE_PER_BATCH)).toHaveLength(2);
    // The row above holds the same key: its checkbox is described by that line.
    expect(siblings()[0]).toBeDisabled();
    expect(siblings()[0]).toHaveAccessibleDescription(ONE_PER_BATCH);
    expect(within(first.closest("tr") as HTMLElement).getByText(ONE_PER_BATCH)).toBeInTheDocument();
    await userEvent.click(siblings()[0]);
    first.focus();
    await userEvent.keyboard(" ");
    expect(siblings()[0]).not.toBeChecked();
    // Select all takes one row of each key, and keeps the row already selected.
    const all = screen.getByRole("checkbox", { name: "Select all 2 on this page" });
    await userEvent.click(all);
    expect(all).toBeChecked();
    expect(siblings()[0]).not.toBeChecked();
    expect(screen.getByRole("checkbox", { name: "Select standup_time" })).toBeChecked();
    // The plan holds one row of the key, under that row's listed hash.
    const dialog = await plan("Reject");
    expect(within(dialog).getAllByText("deploy_window")).toHaveLength(1);
    await userEvent.click(within(dialog).getByRole("button", { name: "Reject 2 proposals" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        ["deploy_window", "standup_time"],
        "reject",
        { deploy_window: TWIN.content_sha256, standup_time: SECOND.content_sha256 },
        "",
      ),
    );
  });

  it("leaves out of the rejection a row whose hash another listed proposal of its key lists", async () => {
    // Fails when a rejection sends a listed hash that another row of the key lists too: the
    // server may decide that row instead, or neither.
    await show([P, { ...TWIN, content_sha256: P.content_sha256 }, SECOND]);
    await userEvent.click(siblings()[0]);
    await pick("standup_time");
    const dialog = await plan("Reject");
    expect(item(dialog, "deploy_window")).toHaveTextContent(`Left out. ${HASH_LISTED_ELSEWHERE}`);
    await userEvent.click(within(dialog).getByRole("button", { name: "Reject 1 proposal" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        ["standup_time"],
        "reject",
        { standup_time: SECOND.content_sha256 },
        "",
      ),
    );
  });

  it("a Shift-click over the sibling of a selected row leaves it out", async () => {
    // Fails when a range takes both rows of a key.
    await show([P, TWIN, THIRD, SECOND]);
    await userEvent.click(siblings()[0]);
    // A Shift-click. userEvent.setup() would leave a clipboard stub on navigator that a
    // later test of this file cannot replace.
    fireEvent.click(screen.getByRole("checkbox", { name: "Select standup_time" }), { shiftKey: true });
    // The range took the row of another key between the two.
    expect(screen.getByRole("checkbox", { name: "Select rollback_rule" })).toBeChecked();
    expect(screen.getByRole("checkbox", { name: "Select standup_time" })).toBeChecked();
    expect(siblings()[0]).toBeChecked();
    expect(siblings()[1]).not.toBeChecked();
    expect(siblings()[1]).toBeDisabled();
    expect(screen.getAllByText("3 selected").length).toBeGreaterThan(0);
  });

  it("unticking a row gives its sibling's checkbox back", async () => {
    // Fails when a row stays unavailable after the selected row of its key is unticked.
    await show([P, TWIN]);
    await userEvent.click(siblings()[0]);
    expect(siblings()[1]).toBeDisabled();
    await userEvent.click(siblings()[0]);
    expect(siblings()[1]).toBeEnabled();
    expect(siblings()[1]).toHaveAccessibleDescription("");
    await userEvent.click(siblings()[1]);
    expect(siblings()[1]).toBeChecked();
    expect(siblings()[0]).toBeDisabled();
  });

  it("the reject plan lists each preview, starts on Cancel and sends the listed hashes", async () => {
    // Fails when a rejection is bound to anything but the rows as the list showed them.
    await show([P, SECOND, THIRD]);
    await pick("deploy_window", "standup_time");
    const dialog = await plan("Reject");
    expect(within(dialog).getByRole("button", { name: "Cancel" })).toHaveFocus();
    expect(item(dialog, "deploy_window")).toHaveTextContent("Deploys run on Tuesdays");
    expect(item(dialog, "deploy_window")).toHaveTextContent("Release Bot bot");
    expect(item(dialog, "standup_time")).toHaveTextContent("Standup is at ten");
    expect(item(dialog, "standup_time")).toHaveTextContent("bob@example.com");
    expect(within(dialog).queryByText("rollback_rule")).toBeNull();
    expect(
      within(dialog).getByText("This tab cannot undo a rejection: an API call puts a rejected fact back in the queue."),
    ).toBeInTheDocument();
    const reason = within(dialog).getByRole("textbox", { name: "Reason for rejecting" });
    expect(reason).toHaveAccessibleDescription("Optional. Kept on each rejected fact.");
    expect(reason).toHaveAttribute("maxlength", "512");
    await userEvent.type(reason, " Out of date ");
    // The plan makes no read: the preview is what the reviewer read.
    expect(api.getMemoryById).not.toHaveBeenCalled();
    expect(api.decideProposals).not.toHaveBeenCalled();
    await userEvent.click(within(dialog).getByRole("button", { name: "Reject 2 proposals" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        ["deploy_window", "standup_time"],
        "reject",
        { deploy_window: P.content_sha256, standup_time: SECOND.content_sha256 },
        "Out of date",
      ),
    );
    expect(api.decideProposals).toHaveBeenCalledTimes(1);
  });

  it("the accept plan reads each text whole and sends each read's hash", async () => {
    // Fails when an acceptance goes out for a text that was not read whole, or under the
    // listed hash in place of the read's.
    readsWhole();
    await show([P, SECOND, THIRD]);
    await pick("deploy_window", "standup_time");
    const dialog = await plan("Accept");
    expect(within(dialog).getByRole("button", { name: "Cancel" })).toHaveFocus();
    expect(await within(dialog).findByText("The complete text of deploy_window")).toBeInTheDocument();
    expect(await within(dialog).findByText("The complete text of standup_time")).toBeInTheDocument();
    expect(item(dialog, "standup_time")).toHaveTextContent("bob@example.com");
    expect(api.getMemoryById).toHaveBeenCalledTimes(2);
    expect(api.getMemoryById).toHaveBeenCalledWith("acme", "m1");
    expect(api.getMemoryById).toHaveBeenCalledWith("acme", "m2");
    // The plan shows the key, the proposer and the text: no preview, no advice.
    expect(within(dialog).queryByText("Deploys run on Tuesdays")).toBeNull();
    await userEvent.click(within(dialog).getByRole("button", { name: "Accept 2 proposals" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        ["deploy_window", "standup_time"],
        "accept",
        { deploy_window: "read-of-m1", standup_time: "read-of-m2" },
        "",
      ),
    );
  });

  it("holds the acceptance until every text is read", async () => {
    // Fails when Accept can be pressed over a text still loading.
    let answer: (row: MemoryById) => void = () => {};
    await show([P]);
    vi.mocked(api.getMemoryById).mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)));
    await pick("deploy_window");
    const dialog = await plan("Accept");
    expect(within(dialog).getByText("Loading full proposal…")).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Accept 1 proposal" })).toBeDisabled();
    await act(async () => answer(whole(P)));
    await within(dialog).findByText("The complete proposal text");
    expect(within(dialog).getByRole("button", { name: "Accept 1 proposal" })).toBeEnabled();
  });

  it("draws format and bidirectional control characters as code points", async () => {
    // Fails when a text is accepted with characters the reviewer could not see, or in an
    // order other than the stored one.
    vi.mocked(api.getMemoryById).mockResolvedValueOnce(
      whole(P, { value: "Pay \u202Eeeyolpme\u202C the\u200B \u2066vendor\u2069\u{E0041}" }),
    );
    await show([P]);
    await pick("deploy_window");
    const dialog = await plan("Accept");
    const text = await within(dialog).findByText(/^Pay /);
    expect(text).toHaveTextContent("Pay U+202Eeeyolpme");
    for (const mark of ["U+202E", "U+202C", "U+200B", "U+2066", "U+2069", "U+E0041"])
      expect(within(text).getByText(mark)).toBeInTheDocument();
    expect(text.textContent).not.toMatch(/\p{Cf}/u);
  });

  it("Accept is unavailable above 20 selected, and Reject takes them all", async () => {
    // Fails when more texts than a reviewer reads whole can be accepted in one batch.
    const rows = Array.from({ length: 21 }, (_, n) => ({ ...P, memory_id: `m${n}`, memory_key: `fact_${n}` }));
    await show(rows);
    await pick("fact_0");
    await userEvent.click(screen.getByRole("checkbox", { name: "Select all 21 on this page" }));
    const accept = screen.getByRole("button", { name: "Accept…" });
    expect(accept).toHaveAttribute("aria-disabled", "true");
    expect(accept).toHaveAccessibleDescription("Accept at most 20 proposals at a time: each is shown in full.");
    await userEvent.click(accept);
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(api.getMemoryById).not.toHaveBeenCalled();
    expect(screen.getByRole("button", { name: "Reject…" })).not.toHaveAttribute("aria-disabled");
    // One row fewer is a batch a reviewer reads.
    await pick("fact_20");
    expect(screen.getByRole("button", { name: "Accept…" })).not.toHaveAttribute("aria-disabled");
    const dialog = await plan("Reject");
    expect(within(dialog).getByRole("button", { name: "Reject 20 proposals" })).toBeInTheDocument();
    // Twenty-one rows, the fewest past the limit, drawn again at each tick.
  }, 15_000);

  it("more than 20 selected rows disable Get opinions and say why, and the selection is kept", async () => {
    // Fails when a request the server refuses for its size can be opened, when the plan is
    // read for other rows than the ones selected, or when closing the dialog clears them.
    vi.mocked(curatorOpinionsRequest).mockResolvedValue({
      dry_run: true,
      asked: [],
      passed_over: [],
      estimate: { calls: 0, usd: 0, priced: true },
      starts_within_s: 300,
      request_id: "",
      state: "",
    });
    const rows = Array.from({ length: 21 }, (_, n) => ({ ...P, memory_id: `m${n}`, memory_key: `fact_${n}` }));
    await show(rows);
    await pick("fact_0");
    await userEvent.click(screen.getByRole("checkbox", { name: "Select all 21 on this page" }));
    const ask = screen.getByRole("button", { name: "Get opinions…" });
    expect(ask).toHaveAttribute("aria-disabled", "true");
    expect(ask).toHaveAccessibleDescription("Ask about at most 20 proposals at a time.");
    await userEvent.click(ask);
    expect(curatorOpinionsRequest).not.toHaveBeenCalled();
    // One row fewer is a request the server takes: the plan is read for the rows selected.
    await pick("fact_20");
    await userEvent.click(screen.getByRole("button", { name: "Get opinions…" }));
    const dialog = await screen.findByRole("dialog", { name: "Get opinions" });
    await waitFor(() => expect(curatorOpinionsRequest).toHaveBeenCalledTimes(1));
    expect(vi.mocked(curatorOpinionsRequest).mock.calls[0][0]).toEqual(SCOPE);
    expect(vi.mocked(curatorOpinionsRequest).mock.calls[0][1]).toMatchObject({
      memoryIds: rows.slice(0, 20).map((p) => p.memory_id),
      dryRun: true,
    });
    // Escape closes the dialog and leaves the rows selected; nothing more is sent.
    await userEvent.keyboard("{Escape}");
    await waitFor(() => expect(dialog).not.toBeInTheDocument());
    expect(screen.getAllByRole("checkbox", { checked: true }).length).toBeGreaterThanOrEqual(20);
    expect(screen.getByRole("button", { name: "Get opinions…" })).toBeInTheDocument();
    expect(curatorOpinionsRequest).toHaveBeenCalledTimes(1);
    // Twenty-one rows, the fewest past the limit, drawn again at each tick.
  }, 15_000);

  it("a service administrator selects and rejects, with Accept unavailable", async () => {
    // Fails when the batch offers an acceptance the server refuses to a service account.
    useStore.setState({
      whoami: { authenticated: true, subject: "agent", roles: ["admin"], is_service_account: true },
    });
    await show([P]);
    await pick("deploy_window");
    const accept = screen.getByRole("button", { name: "Accept…" });
    expect(accept).toHaveAttribute("aria-disabled", "true");
    expect(accept).toHaveAccessibleDescription("Acceptance needs an authenticated human administrator.");
    expect(screen.getByRole("button", { name: "Reject…" })).not.toHaveAttribute("aria-disabled");
  });

  it("marks a contradicted proposal in the accept plan", async () => {
    // Fails when a reviewer accepts a fact without seeing that it lands in Conflicts.
    await show([P, { ...SECOND, conflict_with: ["m9"] }]);
    await pick("deploy_window", "standup_time");
    const dialog = await plan("Accept");
    await within(dialog).findAllByText("The complete proposal text");
    expect(within(item(dialog, "standup_time")).getByText("Lands in Conflicts when accepted")).toBeInTheDocument();
    expect(within(item(dialog, "deploy_window")).queryByText("Lands in Conflicts when accepted")).toBeNull();
  });

  it("leaves an unreadable text out of the acceptance, names it and counts it out", async () => {
    // Fails when a text the reviewer could not read is sent, or is dropped without a word.
    vi.mocked(api.getMemoryById).mockImplementation(async (_org, id) => {
      if (id === "m2") throw new Error("unreachable");
      if (id === "m3") return whole(THIRD, { found: false });
      return whole(P);
    });
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 1,
      results: [{ memory_key: "deploy_window", decided: true, status: "active", reason: "", code: "" }],
    });
    await show([P, SECOND, THIRD]);
    await pick("deploy_window", "standup_time", "rollback_rule");
    const dialog = await plan("Accept");
    await within(dialog).findByText("The complete proposal text");
    expect(item(dialog, "standup_time")).toHaveTextContent("Left out. Could not read the full proposal.");
    expect(item(dialog, "rollback_rule")).toHaveTextContent("Left out. This proposal is no longer available.");
    await userEvent.click(within(dialog).getByRole("button", { name: "Accept 1 proposal" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        ["deploy_window"],
        "accept",
        { deploy_window: P.content_sha256 },
        "",
      ),
    );
    // The result counts what was sent.
    expect(await within(dialog).findByText("Accepted 1 of 1")).toBeInTheDocument();
  });

  it("accepts one proposal of a key that another listed proposal holds, under its read", async () => {
    // Fails when an acceptance from a row of a shared key leaves it out or sends another hash.
    await show([P, TWIN]);
    await userEvent.click(siblings()[0]);
    const dialog = await plan("Accept");
    await within(dialog).findByText("The complete proposal text");
    await userEvent.click(within(dialog).getByRole("button", { name: "Accept 1 proposal" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        ["deploy_window"],
        "accept",
        { deploy_window: P.content_sha256 },
        "",
      ),
    );
  });

  it("leaves out of the acceptance a text whose hash is not the listed one while another proposal holds its key", async () => {
    // Fails when an acceptance sends a hash that names no pending row of the key.
    readsHashes({ m1: READ_ONE });
    await show([P, TWIN]);
    await userEvent.click(siblings()[0]);
    const dialog = await plan("Accept");
    await waitFor(() => expect(item(dialog, "deploy_window")).toHaveTextContent(`Left out. ${HASH_NOT_LISTED}`));
  });

  it("leaves out of the acceptance a text that another listed proposal of its key lists", async () => {
    // Fails when an acceptance sends, for a row it read, the hash the list serves for an
    // unselected row of the key: the server accepts that row, or neither.
    vi.mocked(api.getMemoryById).mockImplementation(async (_org, id) =>
      id === "m1" ? whole(P, { content_sha256: TWIN.content_sha256 }) : whole(SECOND, { value: "Standup is at ten" }),
    );
    await show([P, TWIN, SECOND]);
    await userEvent.click(siblings()[0]);
    await pick("standup_time");
    const dialog = await plan("Accept");
    await within(dialog).findByText("Standup is at ten");
    expect(item(dialog, "deploy_window")).toHaveTextContent(`Left out. ${HASH_LISTED_ELSEWHERE}`);
    await userEvent.click(within(dialog).getByRole("button", { name: "Accept 1 proposal" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        ["standup_time"],
        "accept",
        { standup_time: SECOND.content_sha256 },
        "",
      ),
    );
  });

  it("the result lists each undecided row with its words, and decided rows leave the selection", async () => {
    // Fails when a row the server left pending is reported as decided, or reported without
    // the reason.
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 1,
      results: [
        { memory_key: "deploy_window", decided: true, status: "rejected", reason: "", code: "" },
        {
          memory_key: "standup_time",
          decided: false,
          status: "proposed",
          reason: "the text changed since it was read; read it again",
          code: "changed",
        },
        {
          memory_key: "rollback_rule",
          decided: false,
          status: "active",
          reason: "not a proposal (status active)",
          code: "not_proposed",
          // The proposal's own row, as accepted by someone else.
          memory_id: THIRD.memory_id,
        },
      ],
    });
    const before = useStore.getState().reviewDecisions;
    await show([P, SECOND, THIRD]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [SECOND], total: 1 });
    await pick("deploy_window", "standup_time", "rollback_rule");
    const dialog = await plan("Reject");
    await userEvent.click(within(dialog).getByRole("button", { name: "Reject 3 proposals" }));
    expect(await within(dialog).findByText("Rejected 1 of 3")).toHaveAttribute("role", "status");
    expect(item(dialog, "standup_time")).toHaveTextContent("Changed since you read it. Read it again.");
    expect(item(dialog, "rollback_rule")).toHaveTextContent("Already accepted.");
    expect(within(dialog).queryByText("deploy_window")).toBeNull();
    // The plan is spent: Close alone, which has the focus.
    expect(within(dialog).queryByRole("button", { name: "Cancel" })).toBeNull();
    expect(within(dialog).queryByRole("button", { name: /^Reject/ })).toBeNull();
    const close = within(dialog).getAllByRole("button", { name: "Close" }).at(-1) as HTMLElement;
    await waitFor(() => expect(close).toHaveFocus());
    // The sidebar counts again and the list is read again behind the result.
    expect(useStore.getState().reviewDecisions).toBe(before + 1);
    await waitFor(() => expect(api.listProposals).toHaveBeenCalledTimes(2));
    await userEvent.click(close);
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    // The row still pending stays selected, and the focus is back on the button pressed.
    expect(screen.getByRole("checkbox", { name: "Select standup_time" })).toBeChecked();
    expect(screen.getAllByText("1 selected").length).toBeGreaterThan(0);
    await waitFor(() => expect(screen.getByRole("button", { name: "Reject…" })).toHaveFocus());
    expect(api.decideProposals).toHaveBeenCalledTimes(1);
  });

  /** A decided key's result, with the citations the server's check after the decision
   *  found and did not find. */
  const acceptedWith = (key: string, found: number, missed: number): ProposalDecision => ({
    memory_key: key,
    decided: true,
    status: "active",
    reason: "",
    code: "",
    citation_check: { checked: true, verdict_counts: { found, not_in_cited_revision: missed, unchecked: 0 } },
  });
  const MISSED = "Citations not found";

  it("the result lists each accepted key with a citation not found", async () => {
    // Fails when a batch's acceptances say nothing of a citation the server did not find,
    // when a key whose citations were all found gets a row, or when a missing citation is
    // listed among the keys left undecided.
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 2,
      results: [
        acceptedWith("deploy_window", 2, 1),
        acceptedWith("standup_time", 3, 0),
        {
          memory_key: "rollback_rule",
          decided: false,
          status: "proposed",
          reason: "the text changed since it was read; read it again",
          code: "changed",
          citation_check: null,
        },
      ],
    });
    await show([P, SECOND, THIRD]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [THIRD], total: 1 });
    await pick("deploy_window", "standup_time", "rollback_rule");
    const dialog = await plan("Accept");
    await waitFor(() => expect(within(dialog).getAllByText("The complete proposal text")).toHaveLength(3));
    await userEvent.click(within(dialog).getByRole("button", { name: "Accept 3 proposals" }));
    expect(await within(dialog).findByText("Accepted 2 of 3")).toHaveAttribute("role", "status");
    const rows = (name: string) =>
      within(within(dialog).getByRole("list", { name }))
        .getAllByRole("listitem")
        .map((row) => row.textContent);
    expect(rows(MISSED)).toEqual(["deploy_window1 of its 3 citations was not found."]);
    expect(rows("Not decided")).toEqual(["rollback_ruleChanged since you read it. Read it again."]);
    expect(within(dialog).queryByText("standup_time")).toBeNull();
    // A keyboard reaches the second list, and Close still takes the focus.
    expect(within(dialog).getByRole("list", { name: MISSED })).toHaveAttribute("tabindex", "0");
    const close = within(dialog).getAllByRole("button", { name: "Close" }).at(-1) as HTMLElement;
    await waitFor(() => expect(close).toHaveFocus());
    expect(await axeViolations(dialog)).toEqual([]);
  });

  it("a result with nothing missing, and a rejection's, draw no such list", async () => {
    // Fails when an acceptance whose citations were all found, or that cites nothing, grows
    // a second list, or when a rejection's result claims anything about citations.
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 2,
      results: [
        acceptedWith("deploy_window", 3, 0),
        { memory_key: "standup_time", decided: true, status: "active", reason: "", code: "", citation_check: null },
      ],
    });
    await show([P, SECOND]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [], total: 0 });
    await pick("deploy_window", "standup_time");
    const accept = await plan("Accept");
    await waitFor(() => expect(within(accept).getAllByText("The complete proposal text")).toHaveLength(2));
    await userEvent.click(within(accept).getByRole("button", { name: "Accept 2 proposals" }));
    expect(await within(accept).findByText("Accepted 2 of 2")).toBeInTheDocument();
    expect(within(accept).queryByRole("list")).toBeNull();
    cleanup();
    window.history.replaceState(null, "", HOME);

    // A rejection's rows hold no check; one that did would still draw no list.
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 2,
      results: [
        { ...acceptedWith("deploy_window", 2, 1), status: "rejected" },
        { memory_key: "standup_time", decided: true, status: "rejected", reason: "", code: "", citation_check: null },
      ],
    });
    await show([P, SECOND]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [], total: 0 });
    await pick("deploy_window", "standup_time");
    const reject = await plan("Reject");
    await userEvent.click(within(reject).getByRole("button", { name: "Reject 2 proposals" }));
    expect(await within(reject).findByText("Rejected 2 of 2")).toBeInTheDocument();
    expect(within(reject).queryByRole("list")).toBeNull();
  });

  it("a decided row leaves the selection before the list is read again", async () => {
    // Fails when a decided row stays selected until the list catches up, where a second
    // batch would send it.
    let answer: (v: Listed) => void = () => {};
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 1,
      results: [
        { memory_key: "deploy_window", decided: true, status: "rejected", reason: "", code: "" },
        { memory_key: "standup_time", decided: false, status: "proposed", reason: "changed", code: "changed" },
      ],
    });
    await show([P, SECOND]);
    vi.mocked(api.listProposals).mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)));
    await pick("deploy_window", "standup_time");
    const dialog = await plan("Reject");
    await userEvent.click(within(dialog).getByRole("button", { name: "Reject 2 proposals" }));
    await within(dialog).findByText("Rejected 1 of 2");
    // Behind the open result, so read past the dialog's hiding of the page.
    expect(screen.getByRole("checkbox", { name: "Select deploy_window", hidden: true })).not.toBeChecked();
    expect(screen.getByRole("checkbox", { name: "Select standup_time", hidden: true })).toBeChecked();
    await act(async () => answer({ proposals: [SECOND], total: 1 }));
  });

  it("closing a result that decided every row puts the focus on the panel", async () => {
    // Fails when the focus is left on a toolbar button that went with the selection.
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 2,
      results: [
        { memory_key: "deploy_window", decided: true, status: "active", reason: "", code: "" },
        { memory_key: "standup_time", decided: true, status: "conflicted", reason: "", code: "" },
      ],
    });
    await show([P, SECOND]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [], total: 0 });
    await pick("deploy_window", "standup_time");
    const dialog = await plan("Accept");
    await within(dialog).findAllByText("The complete proposal text");
    await userEvent.click(within(dialog).getByRole("button", { name: "Accept 2 proposals" }));
    expect(await within(dialog).findByText("Accepted 2 of 2")).toBeInTheDocument();
    expect(within(dialog).queryByRole("list")).toBeNull();
    await userEvent.click(within(dialog).getAllByRole("button", { name: "Close" }).at(-1) as HTMLElement);
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(await screen.findByText("No proposals")).toBeInTheDocument();
    await waitFor(() => expect(screen.getByText("No proposals").closest("[tabindex='-1']")).toHaveFocus());
  });

  it.each<[string, () => Promise<void>]>([
    [
      "Enter on Clear",
      async () => {
        screen.getByRole("button", { name: "Clear selection" }).focus();
        await userEvent.keyboard("{Enter}");
      },
    ],
    [
      "Escape from Reject…",
      async () => {
        screen.getByRole("button", { name: "Reject…" }).focus();
        await userEvent.keyboard("{Escape}");
      },
    ],
    [
      "Space on the ticked Select all",
      async () => {
        screen.getByRole("checkbox", { name: "Select all 2 on this page" }).focus();
        await userEvent.keyboard(" ");
      },
    ],
  ])("%s empties the selection and puts the focus on the panel", async (_how, empty) => {
    // Fails when the focus falls to the page as the selection bar leaves, or lands on the
    // order toggle the bar brings back.
    await show([P, SECOND]);
    await pick("deploy_window", "standup_time");
    await empty();
    await waitFor(() => expect(screen.queryByRole("button", { name: "Clear selection" })).toBeNull());
    expect(screen.getByRole("checkbox", { name: "Select deploy_window" })).not.toBeChecked();
    const bar = screen.getByRole("group", { name: "Proposal count and selection" });
    expect(bar.closest("[tabindex='-1']")).toHaveFocus();
  });

  it("says a proposal was decided only when the result names its own row", async () => {
    // Fails when a proposal that is gone is reported as accepted or rejected because
    // another row, such as another agent's fact, holds its key.
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 0,
      results: [
        {
          memory_key: "deploy_window",
          decided: false,
          status: "active",
          reason: "not a proposal (status active)",
          code: "not_proposed",
          memory_id: "m9",
        },
        {
          memory_key: "standup_time",
          decided: false,
          status: "rejected",
          reason: "not a proposal (status rejected)",
          code: "not_proposed",
          memory_id: "",
        },
        {
          memory_key: "rollback_rule",
          decided: false,
          status: "conflicted",
          reason: "not a proposal (status conflicted)",
          code: "not_proposed",
          memory_id: "m3",
        },
      ],
    });
    await show([P, SECOND, THIRD]);
    await pick("deploy_window", "standup_time", "rollback_rule");
    const dialog = await plan("Reject");
    await userEvent.click(within(dialog).getByRole("button", { name: "Reject 3 proposals" }));
    await within(dialog).findByText("Rejected 0 of 3");
    for (const key of ["deploy_window", "standup_time"]) {
      expect(item(dialog, key)).toHaveTextContent("Not a pending proposal.");
      expect(item(dialog, key)).not.toHaveTextContent("Already");
    }
    expect(item(dialog, "rollback_rule")).toHaveTextContent("Already accepted.");
  });

  it("shows the reason sentence of a server a release behind, and of a code it does not know", async () => {
    // Fails when an answer without a code, or with one this build has no words for, shows
    // nothing or the wrong words.
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 0,
      results: [
        { memory_key: "deploy_window", decided: false, status: "active", reason: "not a proposal (status active)" },
        {
          memory_key: "standup_time",
          decided: false,
          status: "proposed",
          reason: "words only a later server knows",
          code: "from_a_later_server",
        },
      ],
    });
    await show([P, SECOND]);
    await pick("deploy_window", "standup_time");
    const dialog = await plan("Reject");
    await userEvent.click(within(dialog).getByRole("button", { name: "Reject 2 proposals" }));
    expect(await within(dialog).findByText("Rejected 0 of 2")).toBeInTheDocument();
    expect(item(dialog, "deploy_window")).toHaveTextContent("not a proposal (status active)");
    expect(item(dialog, "standup_time")).toHaveTextContent("words only a later server knows");
  });

  it("words every code the server can answer", async () => {
    // Fails when the server gains a code the dashboard shows by the server's sentence.
    const codes = await serverCodes();
    expect(codes).toContain("value_refused");
    expect(codes.length).toBeGreaterThanOrEqual(8);
    const rows = codes.map((code, n) => ({ ...P, memory_id: `m${n}`, memory_key: `key_${code}` }));
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 0,
      results: codes.map((code, n) => ({
        memory_key: `key_${code}`,
        decided: false,
        status: "rejected",
        reason: `the server's sentence for ${code}`,
        code,
        memory_id: `m${n}`,
      })),
    });
    await show(rows);
    await pick(...rows.map((row) => row.memory_key));
    const dialog = await plan("Reject");
    await userEvent.click(within(dialog).getByRole("button", { name: `Reject ${codes.length} proposals` }));
    await within(dialog).findByText(`Rejected 0 of ${codes.length}`);
    for (const code of codes) expect(item(dialog, `key_${code}`)).not.toHaveTextContent("the server's sentence");
    expect(item(dialog, "key_value_refused")).toHaveTextContent(
      "An earlier deletion refuses this text. Delete the proposal.",
    );
    expect(item(dialog, "key_not_proposed")).toHaveTextContent("Already rejected.");
    expect(item(dialog, "key_not_independent")).toHaveTextContent(
      "You proposed this, and this namespace requires independent review. Another administrator accepts it.",
    );
  });

  it("a batch that gets no answer keeps the plan open for another try", async () => {
    // Fails when a failed call closes the plan, or drops the typed reason.
    vi.mocked(api.decideProposals).mockRejectedValueOnce(new Error("no answer"));
    await show([P, SECOND]);
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [], total: 0 });
    await pick("deploy_window", "standup_time");
    const dialog = await plan("Reject");
    await userEvent.type(within(dialog).getByRole("textbox", { name: "Reason for rejecting" }), "Out of date");
    await userEvent.click(within(dialog).getByRole("button", { name: "Reject 2 proposals" }));
    await waitFor(() => expect(toastError).toHaveBeenCalledWith("Decision failed", expect.any(Error)));
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Reject 2 proposals" })).toBeEnabled());
    expect(within(dialog).getByRole("status")).toBeEmptyDOMElement();
    expect(within(dialog).getByRole("textbox", { name: "Reason for rejecting" })).toHaveValue("Out of date");
    // Nothing is known to be decided, so the list is not read again.
    expect(api.listProposals).toHaveBeenCalledTimes(1);
    await userEvent.click(within(dialog).getByRole("button", { name: "Reject 2 proposals" }));
    await waitFor(() => expect(api.decideProposals).toHaveBeenCalledTimes(2));
    expect(vi.mocked(api.decideProposals).mock.calls[1][4]).toBe("Out of date");
  });

  it("Cancel sends nothing and keeps the selection", async () => {
    // Fails when leaving a plan decides, or clears what the reviewer picked.
    await show([P, SECOND]);
    await pick("deploy_window", "standup_time");
    const dialog = await plan("Reject");
    await userEvent.type(within(dialog).getByRole("textbox", { name: "Reason for rejecting" }), "Out of date");
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(api.decideProposals).not.toHaveBeenCalled();
    expect(screen.getByRole("checkbox", { name: "Select deploy_window" })).toBeChecked();
    await waitFor(() => expect(screen.getByRole("button", { name: "Reject…" })).toHaveFocus());
    // The next plan starts empty: a reason typed into one is not carried to another.
    const again = await plan("Reject");
    expect(within(again).getByRole("textbox", { name: "Reason for rejecting" })).toHaveValue("");
  });

  it("a row decided from its own review leaves the selection", async () => {
    // Fails when a row rejected from its review stays selected for the next batch.
    let answer: (v: Listed) => void = () => {};
    await show([P, SECOND]);
    vi.mocked(api.listProposals).mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)));
    await pick("deploy_window", "standup_time");
    await open();
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    // Before the list is read again.
    await waitFor(() => expect(screen.getByRole("checkbox", { name: "Select deploy_window" })).not.toBeChecked());
    expect(screen.getByRole("checkbox", { name: "Select standup_time" })).toBeChecked();
    await act(async () => answer({ proposals: [SECOND], total: 1 }));
  });

  it("a selected row the other order does not list leaves the selection", async () => {
    // Fails when a row ticked while the other end of the queue is read stays selected once
    // that end's rows replace it, so a batch could name a row that is not on screen.
    const oldestRead = held();
    await show([P, SECOND], 140);
    vi.mocked(api.listProposals).mockImplementationOnce(() => oldestRead.answer);
    const bar = screen.getByRole("group", { name: "Proposal count and selection" });
    await userEvent.click(within(bar).getByRole("button", { name: "Oldest first" }));
    await pick("deploy_window", "standup_time");
    expect(within(bar).getAllByText("2 selected").length).toBeGreaterThan(0);
    await oldestRead.settle({ proposals: [SECOND, THIRD], total: 140 });
    // The row both ends list stays selected, among the rows now on screen.
    expect(within(bar).getAllByText("1 selected").length).toBeGreaterThan(0);
    expect(screen.getByRole("checkbox", { name: "Select standup_time" })).toBeChecked();
    expect(screen.getByRole("checkbox", { name: "Select rollback_rule" })).not.toBeChecked();
    expect(screen.getByRole("checkbox", { name: "Select all 2 on this page" })).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Clear selection" }));
    expect(await within(bar).findByText("the oldest 2 of 140 proposals")).toBeInTheDocument();
    expect(within(bar).getByRole("button", { name: "Oldest first" })).toHaveAttribute("aria-pressed", "true");
  });

  it("the plan shows the hash each decision will send", async () => {
    // Fails when a row of a plan does not show its decision, its key and its hash, when the
    // whole hash is out of a keyboard's reach, or when the copy control copies the cut hash.
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.assign(navigator, { clipboard: { writeText } });
    readsHashes({ m1: READ_ONE, m2: READ_TWO });
    await show([P, SECOND]);
    await pick("deploy_window", "standup_time");
    const shown = [
      { decision: "Reject", hashes: { deploy_window: P.content_sha256, standup_time: SECOND.content_sha256 } },
      { decision: "Accept", hashes: { deploy_window: READ_ONE, standup_time: READ_TWO } },
    ] as const;
    for (const { decision, hashes } of shown) {
      const dialog = await plan(decision);
      for (const [key, hash] of Object.entries(hashes)) {
        const cut = await within(dialog).findByText(hash.slice(0, 12));
        const row = item(dialog, key);
        expect(row).toContainElement(cut);
        expect(within(row).getByText(decision)).toBeInTheDocument();
        expect(row).toHaveTextContent(`Hash ${hash.slice(0, 12)}`);
        expect(row).not.toHaveTextContent(hash);
        // The whole hash is the tip of the cut one, on focus.
        const target = cut.closest<HTMLElement>("[role='note']");
        act(() => target?.focus());
        expect(await screen.findByRole("tooltip")).toHaveTextContent(hash);
        act(() => target?.blur());
        await waitFor(() => expect(screen.queryByRole("tooltip")).toBeNull());
        const copy = within(row).getByRole("button", { name: `Copy the hash of ${key}` });
        await act(async () => {
          fireEvent.click(copy);
        });
        expect(writeText).toHaveBeenLastCalledWith(hash);
        // The control answers in place: a toast would open under the dialog.
        expect(copy).toHaveTextContent("Copied");
        expect(toast).not.toHaveBeenCalled();
      }
      await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
      await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    }
  });

  it("an accept row shows the hash of the full read and a reject row the listed hash", async () => {
    // Fails when the accept plan shows the listed hash, or the reject plan makes a read.
    readsHashes({ m1: READ_ONE });
    await show([P]);
    await pick("deploy_window");
    const reject = await plan("Reject");
    expect(item(reject, "deploy_window")).toHaveTextContent(`Hash ${P.content_sha256.slice(0, 12)}`);
    expect(api.getMemoryById).not.toHaveBeenCalled();
    await userEvent.click(within(reject).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    const accept = await plan("Accept");
    await within(accept).findByText("The complete text of deploy_window");
    expect(item(accept, "deploy_window")).toHaveTextContent(`Hash ${READ_ONE.slice(0, 12)}`);
    expect(item(accept, "deploy_window")).not.toHaveTextContent(P.content_sha256.slice(0, 12));
    expect(api.getMemoryById).toHaveBeenCalledTimes(1);
  });

  it("a row whose read is out shows no hash", async () => {
    // Fails when an accept row shows the listed hash, or any hash, before its read answers.
    let answer: (row: MemoryById) => void = () => {};
    await show([P]);
    vi.mocked(api.getMemoryById).mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)));
    await pick("deploy_window");
    const dialog = await plan("Accept");
    const row = item(dialog, "deploy_window");
    expect(row).toHaveTextContent("Loading full proposal…");
    expect(row).not.toHaveTextContent("Hash");
    expect(within(row).queryByRole("button", { name: /^Copy the hash of/ })).toBeNull();
    await act(async () => answer(whole(P, { content_sha256: READ_ONE })));
    expect(await within(row).findByText(READ_ONE.slice(0, 12))).toBeInTheDocument();
  });

  it("a row whose read failed shows no hash and is left out of the apply", async () => {
    // Fails when a row the plan could not read shows a hash or a copy control, is counted
    // on the button, or is named in the call.
    vi.mocked(api.getMemoryById).mockImplementation(async (_org, id) => {
      if (id === "m2") throw new Error("unreachable");
      return whole(id === "m3" ? THIRD : P, { content_sha256: id === "m3" ? READ_TWO : READ_ONE });
    });
    await show([P, SECOND, THIRD]);
    await pick("deploy_window", "standup_time", "rollback_rule");
    const dialog = await plan("Accept");
    await within(dialog).findAllByText("The complete proposal text");
    const failed = item(dialog, "standup_time");
    expect(failed).toHaveTextContent("Left out. Could not read the full proposal.");
    expect(failed).not.toHaveTextContent("Hash");
    expect(within(failed).queryByRole("button")).toBeNull();
    expect(within(dialog).getAllByRole("button", { name: /^Copy the hash of/ })).toHaveLength(2);
    await userEvent.click(within(dialog).getByRole("button", { name: "Accept 2 proposals" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        ["deploy_window", "rollback_rule"],
        "accept",
        { deploy_window: READ_ONE, rollback_rule: READ_TWO },
        "",
      ),
    );
  });

  it("a reject row with no listed hash is left out and says why", async () => {
    // Fails when a rejection names a key under no hash, or drops the row without a word.
    const unhashed = { ...P, content_sha256: "" };
    const why = "Left out. The list served no hash for this proposal. Decide it from its review.";
    await show([unhashed, SECOND]);
    await pick("deploy_window", "standup_time");
    const dialog = await plan("Reject");
    const row = item(dialog, "deploy_window");
    expect(row).toHaveTextContent(why);
    expect(row).not.toHaveTextContent("Hash");
    expect(within(row).queryByRole("button")).toBeNull();
    await userEvent.click(within(dialog).getByRole("button", { name: "Reject 1 proposal" }));
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        ["standup_time"],
        "reject",
        { standup_time: SECOND.content_sha256 },
        "",
      ),
    );
  });

  it("a plan whose every row is left out sends nothing, and each row says so", async () => {
    // Fails when a plan with no hash to send can be applied.
    await show([{ ...P, content_sha256: "" }, SECOND]);
    await pick("deploy_window");
    const dialog = await plan("Reject");
    expect(item(dialog, "deploy_window")).toHaveTextContent("Left out. The list served no hash for this proposal.");
    const send = within(dialog).getByRole("button", { name: "Reject 0 proposals" });
    expect(send).toBeDisabled();
    await userEvent.click(send);
    expect(api.decideProposals).not.toHaveBeenCalled();
  });

  it("apply sends the hashes the plan showed", async () => {
    // Fails when applying reads a text again, or sends a hash other than the one drawn in
    // its row: every read after a row's first answers another hash.
    const reads = new Map<string, number>();
    vi.mocked(api.getMemoryById).mockImplementation(async (_org, id) => {
      const nth = reads.get(id) ?? 0;
      reads.set(id, nth + 1);
      const p = listed.find((row) => row.memory_id === id) ?? P;
      return whole(p, { content_sha256: nth === 0 ? { m1: READ_ONE, m2: READ_TWO }[id] : "f".repeat(64) });
    });
    await show([P, SECOND]);
    await pick("deploy_window", "standup_time");
    const dialog = await plan("Accept");
    await within(dialog).findAllByText("The complete proposal text");
    const drawn = Object.fromEntries(
      ["deploy_window", "standup_time"].map((key) => [
        key,
        within(item(dialog, key)).getByText(/^[0-9a-f]{12}$/).textContent ?? "",
      ]),
    );
    expect(drawn).toEqual({ deploy_window: READ_ONE.slice(0, 12), standup_time: READ_TWO.slice(0, 12) });
    await userEvent.click(within(dialog).getByRole("button", { name: "Accept 2 proposals" }));
    await waitFor(() => expect(api.decideProposals).toHaveBeenCalledTimes(1));
    const [, keys, , sent = {}] = vi.mocked(api.decideProposals).mock.calls[0];
    expect(keys).toEqual(Object.keys(drawn));
    for (const key of keys) expect(sent[key]?.slice(0, 12)).toBe(drawn[key]);
    expect(sent).toEqual({ deploy_window: READ_ONE, standup_time: READ_TWO });
    expect(api.getMemoryById).toHaveBeenCalledTimes(2);
  });

  it("the open plan has no accessibility violation", async () => {
    // Fails on an unnamed control or list, or a field whose hint is not tied to it.
    readsWhole();
    await show([P, { ...SECOND, conflict_with: ["m9"] }]);
    await pick("deploy_window", "standup_time");
    const reject = await plan("Reject");
    expect(within(reject).getAllByRole("button", { name: /^Copy the hash of/ })).toHaveLength(2);
    expect(await axeViolations(reject)).toEqual([]);
    await userEvent.click(within(reject).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    const accept = await plan("Accept");
    await within(accept).findByText("The complete text of standup_time");
    expect(within(accept).getAllByRole("button", { name: /^Copy the hash of/ })).toHaveLength(2);
    expect(await axeViolations(accept)).toEqual([]);
    // The result, too.
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 1,
      results: [
        { memory_key: "deploy_window", decided: true, status: "active", reason: "", code: "" },
        { memory_key: "standup_time", decided: false, status: "proposed", reason: "changed", code: "changed" },
      ],
    });
    await userEvent.click(within(accept).getByRole("button", { name: "Accept 2 proposals" }));
    await within(accept).findByText("Accepted 1 of 2");
    expect(await axeViolations(accept)).toEqual([]);
  });
});

describe("the review's suite checks", () => {
  it("are read for the hash the review shows, and sit between the text and the reason", async () => {
    // Fails when the panel reads for the hash the list served, which an edit since leaves
    // behind, or is drawn away from the text it is about.
    const currentHash = "b".repeat(64);
    vi.mocked(api.getMemoryById).mockResolvedValueOnce(whole(COVERED, { content_sha256: currentHash }));
    await show([COVERED]);
    const dialog = await open();
    const panel = await within(dialog).findByRole("region", { name: "Suite checks" });
    expect(await within(panel).findByText("No regression suite covers this key.")).toBeInTheDocument();
    expect(vi.mocked(readSuiteResults).mock.calls.map((call) => call.slice(0, 3))).toEqual([
      [SCOPE, { memoryKey: P.memory_key }, currentHash],
    ]);
    const after = (a: Element, b: Element) => !!(a.compareDocumentPosition(b) & Node.DOCUMENT_POSITION_FOLLOWING);
    expect(after(within(dialog).getByText("The complete proposal text"), panel)).toBe(true);
    expect(after(panel, within(dialog).getByRole("textbox", { name: "Reason for rejecting" }))).toBe(true);
    expect(await axeViolations(dialog)).toEqual([]);
  });

  it("a failed read of the checks leaves both decisions as they are", async () => {
    // Fails when the review cannot be decided because its checks could not be read.
    vi.mocked(readSuiteResults).mockRejectedValueOnce(new api.ApiError({ status: 500, message: "boom" }));
    await show([COVERED]);
    const dialog = await open();
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(/^Couldn't load the suite checks: /);
    expect(within(dialog).getByRole("button", { name: "Reject" })).not.toHaveAttribute("aria-disabled");
    const accept = within(dialog).getByRole("button", { name: "Accept reviewed fact" });
    expect(accept).not.toHaveAttribute("aria-disabled");
    await userEvent.click(accept);
    await waitFor(() => expect(api.decideProposals).toHaveBeenCalledTimes(1));
  });

  /** What a required suite's results answer for the text under review: one case failed. */
  const REQUIRED: SuiteResults = {
    covered: true,
    suite: "finance",
    revision: 5,
    required: true,
    state: "failed",
    passed: 1,
    failed: 1,
    unavailable: 0,
    runner: "process:sa:suite-runner",
    config: { model: "scripted" },
    recorded_at: "2026-03-04T10:00:00.000Z",
    earlier: 0,
    earlier_failed: 0,
    cases: [
      { case_id: "refund-window", kind: "expect", baseline: "pass", candidate: "fail", change: "regressed" },
      { case_id: "old-refund-window", kind: "must_not_state", baseline: "pass", candidate: "pass", change: "same" },
    ],
    kinds: { expect: 1, decline: 0, must_not_state: 1 },
  };
  const HELD: MemoryProposal = { ...P, checks: checks({ state: "failed", passed: 1, failed: 1, required: true }) };

  it("Accept says why it is unavailable, in the panel's words, and the comparison still opens", async () => {
    // Fails when a required suite's failed checks leave Accept available, when the reason
    // is not the panel's own first line, or when the hold closes the comparison or the
    // rejection.
    vi.mocked(readSuiteResults).mockResolvedValueOnce(REQUIRED);
    vi.mocked(getSuiteAt).mockResolvedValueOnce({
      found: true,
      revision: 5,
      memory_keys: [P.memory_key],
      memory_key_prefixes: [],
      cases: [
        {
          case_id: "refund-window",
          kind: "expect",
          prompt: "How long does a customer have to ask for a refund?",
          expectation: "Thirty days from delivery.",
          withdrawn: "",
          origin: [],
        },
      ],
      written_by: "human:olga",
      written_at: "2026-03-04T10:00:00.000Z",
    });
    await show([HELD]);
    const dialog = await open();
    const panel = await within(dialog).findByRole("region", { name: "Suite checks" });
    expect(await within(panel).findByText("1 failed")).toBeInTheDocument();
    const accept = within(dialog).getByRole("button", { name: "Accept reviewed fact" });
    await waitFor(() => expect(accept).toHaveAttribute("aria-disabled", "true"));
    expect(accept).toHaveAccessibleDescription("A required suite's checks are not satisfied: 1 failed");
    await userEvent.click(accept);
    expect(api.decideProposals).not.toHaveBeenCalled();
    // The comparison opens case by case.
    const toggle = within(panel).getByRole("button", { name: "refund-window" });
    await userEvent.click(toggle);
    expect(toggle).toHaveAttribute("aria-expanded", "true");
    expect(within(panel).getByText("Thirty days from delivery.")).toBeInTheDocument();
    expect(await axeViolations(dialog)).toEqual([]);
    // A rejection reads no checks.
    const reject = within(dialog).getByRole("button", { name: "Reject" });
    expect(reject).not.toHaveAttribute("aria-disabled");
    await userEvent.click(reject);
    await waitFor(() => expect(api.decideProposals).toHaveBeenCalledTimes(1));
    expect(vi.mocked(api.decideProposals).mock.calls[0][2]).toBe("reject");
  });

  it("Accept is available when a required suite's checks are satisfied", async () => {
    // Fails when a required suite holds an accept its results allow.
    vi.mocked(readSuiteResults).mockResolvedValueOnce({ ...REQUIRED, state: "satisfied", passed: 2, failed: 0 });
    await show([{ ...P, checks: checks({ required: true }) }]);
    const dialog = await open();
    await within(dialog).findByText("2 of 2 passed · revision 5");
    expect(within(dialog).getByRole("button", { name: "Accept reviewed fact" })).not.toHaveAttribute("aria-disabled");
  });

  it("Accept stays available when the checks read fails", async () => {
    // Fails when the row's listed state, and not the review's own read, holds Accept: the
    // server decides an accept the page could not check, and answers it with its reason.
    vi.mocked(readSuiteResults).mockRejectedValueOnce(new api.ApiError({ status: 500, message: "boom" }));
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 0,
      results: [
        {
          memory_key: P.memory_key,
          decided: false,
          status: "proposed",
          reason: "suite finance (revision 5) is required: 1 case failed for this content",
          code: "checks_required",
          memory_id: P.memory_id,
        },
      ],
    });
    await show([HELD]);
    const dialog = await open();
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(/^Couldn't load the suite checks: /);
    const accept = within(dialog).getByRole("button", { name: "Accept reviewed fact" });
    expect(accept).not.toHaveAttribute("aria-disabled");
    await userEvent.click(accept);
    await waitFor(() => expect(api.decideProposals).toHaveBeenCalledTimes(1));
    expect(vi.mocked(api.decideProposals).mock.calls[0][2]).toBe("accept");
  });

  it("a review that draws no panel is not held by what the review before it read", async () => {
    // Fails when the failed checks one review read under a required suite keep Accept
    // unavailable in the next review, of the same text under a key no suite covers.
    vi.mocked(readSuiteResults).mockResolvedValueOnce(REQUIRED);
    const uncovered: MemoryProposal = { ...SECOND, content_sha256: P.content_sha256 };
    await show([HELD, uncovered]);
    const first = await open();
    const held = within(first).getByRole("button", { name: "Accept reviewed fact" });
    await waitFor(() => expect(held).toHaveAttribute("aria-disabled", "true"));
    await userEvent.click(within(first).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    const second = await open(uncovered.memory_key);
    expect(within(second).queryByRole("region", { name: "Suite checks" })).toBeNull();
    const accept = within(second).getByRole("button", { name: "Accept reviewed fact" });
    expect(accept).not.toHaveAttribute("aria-disabled");
    await userEvent.click(accept);
    await waitFor(() => expect(api.decideProposals).toHaveBeenCalledTimes(1));
    expect(vi.mocked(api.decideProposals).mock.calls[0].slice(1, 3)).toEqual([[uncovered.memory_key], "accept"]);
  });

  it("are not read for a proposal the review could not show", async () => {
    // Fails when checks are asked for, or drawn, under a text that is not on screen.
    vi.mocked(api.getMemoryById).mockResolvedValueOnce(whole(COVERED, { found: false }));
    await show([COVERED]);
    await userEvent.click(screen.getAllByRole("button", { name: P.memory_key })[0]);
    const dialog = await screen.findByRole("dialog", { name: "Review proposal" });
    await within(dialog).findByText("This proposal is no longer available. Refresh the list.");
    expect(within(dialog).queryByRole("region", { name: "Suite checks" })).toBeNull();
    expect(readSuiteResults).not.toHaveBeenCalled();
  });

  it("are not read for a row that lists no checks", async () => {
    // Fails when the review asks for the results of a key the list says no suite covers,
    // or of a row whose checks the server could not read.
    await show([P]);
    const dialog = await open();
    expect(within(dialog).queryByRole("region", { name: "Suite checks" })).toBeNull();
    expect(readSuiteResults).not.toHaveBeenCalled();
  });

  it("a viewer reads the row's state line in the dialog and no panel call is made", async () => {
    // Fails when a role below admin gets a role line, a refused call or nothing in place
    // of the state the list served on the row.
    signIn("viewer");
    await show([{ ...P, checks: checks({ state: "failed", passed: 3, failed: 1 }) }]);
    const dialog = await open();
    const panel = within(dialog).getByRole("region", { name: "Suite checks" });
    expect(panel).toHaveTextContent(/^Suite checks1 failedSuite finance, revision 5$/);
    expect(readSuiteResults).not.toHaveBeenCalled();
    expect(await axeViolations(dialog)).toEqual([]);
  });
});

describe("the Suite checks column", () => {
  /** The cells of the row under `key`, by the name of their column. */
  function cell(key: string, column: string): HTMLElement {
    const at = screen.getAllByRole("columnheader").findIndex((th) => th.textContent === column);
    if (at < 0) throw new Error(`no ${column} column`);
    const row = screen.getByRole("button", { name: key }).closest("tr") as HTMLElement;
    return within(row).getAllByRole("cell")[at];
  }

  /** The state Click UI's class names the badge that draws `text` with. */
  function badgeState(text: string): string {
    const badge = screen.getByText(text).closest("[class*='typestate']");
    return /typestate_[a-z]+-([a-z]+)/.exec(badge?.className ?? "")?.[1] ?? "";
  }

  /** A row under `key` with `state`, or with no checks. */
  const row = (key: string, state: SuiteChecks | null): MemoryProposal => ({
    ...P,
    memory_id: key,
    memory_key: key,
    checks: state,
  });

  // One case per state the server lists. Fails when a state is drawn in other words, as
  // colour alone, or a pass as a success.
  it.each([
    ["satisfied", checks(), "4 of 4 passed", "neutral"],
    ["failed", checks({ state: "failed", passed: 3, failed: 1 }), "1 failed", "danger"],
    ["missing with no result set", checks({ state: "missing", passed: 0 }), "No results yet", "warning"],
    [
      "missing with a case that could not run",
      checks({ state: "missing", passed: 3, unavailable: 1 }),
      "1 could not run",
      "warning",
    ],
    ["outdated", checks({ state: "outdated", passed: 0 }), "Results outdated", "warning"],
    // A state a later server sends shows under the server's word for it.
    ["a state this build does not hold", checks({ state: "waived", passed: 0 }), "waived", "neutral"],
  ])("draws %s", async (_name, state, text, badge) => {
    await show([row("billing/plans/pro", state)]);
    expect(cell("billing/plans/pro", "Suite checks")).toHaveTextContent(new RegExp(`^Suite checks${text}$`));
    expect(badgeState(text)).toBe(badge);
  });

  it("says which checks a suite requires", async () => {
    // Fails when a required suite's cell reads like one that holds no accept.
    await show([
      row("billing/plans/pro", checks({ state: "missing", passed: 0, required: true })),
      row("billing/plans/team", checks({ state: "missing", passed: 0 })),
    ]);
    expect(cell("billing/plans/pro", "Suite checks")).toHaveTextContent(/^Suite checksNo results yet · required$/);
    expect(cell("billing/plans/team", "Suite checks")).toHaveTextContent(/^Suite checksNo results yet$/);
  });

  it("stands beside Graded runs, and a row no suite covers has an empty cell", async () => {
    // Fails when the column is drawn elsewhere, has no header, or a key no suite covers
    // shows a state.
    await show([row("billing/plans/pro", checks()), row("lesson_deploy", null)]);
    const headers = screen.getAllByRole("columnheader").map((th) => th.textContent);
    expect(headers.slice(-3)).toEqual(["Graded runs", "Suite checks", "Written"]);
    expect(cell("billing/plans/pro", "Graded runs")).toHaveTextContent("4 passed · 0 failed");
    // The table repeats the column's name in each cell for a narrow screen; nothing follows it.
    expect(cell("lesson_deploy", "Suite checks")).toHaveTextContent(/^Suite checks$/);
    expect(await axeViolations(screen.getByRole("table", { name: "Proposals" }))).toEqual([]);
  });

  it("draws no Suite checks column when no listed row has checks", async () => {
    // Fails when a namespace with no suite, or a server a release behind, gets a sixth
    // column of empty cells.
    const { checks: _none, ...older } = row("standup_time", null);
    await show([row("lesson_deploy", null), older]);
    expect(screen.queryByRole("columnheader", { name: "Suite checks" })).toBeNull();
    signIn("viewer");
    cleanup();
    resetNamespaceRoleCache();
    await show([P]);
    expect(screen.getAllByRole("columnheader")).toHaveLength(5);
  });

  it("says the checks are unavailable when the server could not read them", async () => {
    // Fails when an unread state is drawn as no suite, as a state, or in a badge.
    await show([row("billing/plans/pro", null), row("lesson_deploy", null)], 2, [
      "memory.proposals: usage_unread (RuntimeError)",
      "memory.proposals: checks_unread (RuntimeError)",
    ]);
    for (const key of ["billing/plans/pro", "lesson_deploy"]) {
      const unread = cell(key, "Suite checks");
      expect(unread).toHaveTextContent(/^Suite checksChecks unavailable$/);
      expect(unread.querySelector("[class*='typestate']")).toBeNull();
    }
    // Another degradation of the answer draws no column.
    cleanup();
    await show([row("lesson_deploy", null)], 1, ["memory.proposals: usage_unread (RuntimeError)"]);
    expect(screen.queryByRole("columnheader", { name: "Suite checks" })).toBeNull();
  });
});

describe("a proposal's citations", () => {
  /** A proposal's own check: two quotes found and one whose document changed since. */
  const OWN: ProposalCitationCheck = {
    checked: true,
    verdict_counts: { found: 2, not_in_cited_revision: 0, unchecked: 1 },
    reason_counts: { superseded: 1 },
    documents: [
      { key: "handbook/returns.md", revision: 3, verdict: "found", reason: "" },
      { key: "handbook/<b>refunds</b>.md", revision: 2, verdict: "unchecked", reason: "superseded" },
    ],
  };
  /** What a page's check answers for a proposal it did not reach. */
  const UNREACHED: ProposalCitationCheck = { checked: false, reason: "over_budget" };
  /** `P` as a list row whose citations the page's check did not reach. */
  const CITING: MemoryProposal = { ...P, citation_check: UNREACHED };
  const OWN_LINE = "2 found, 1 unchecked (the document changed since)";

  /** Renders the panel over `rows`; a read by key answers what `keyed` returns for it. */
  async function showCiting(rows: MemoryProposal[], keyed: (key: string) => Promise<Listed>) {
    listed = rows;
    vi.mocked(api.listProposals).mockImplementation((_id, opts) =>
      opts?.keys ? keyed(opts.keys[0]) : Promise.resolve({ proposals: rows, total: rows.length }),
    );
    render(<ProposalsPanel />);
    await screen.findAllByText(rows[0].memory_key);
  }

  /** The reads by key the panel sent, each as the keys it named. */
  const keyReads = () =>
    vi
      .mocked(api.listProposals)
      .mock.calls.map(([, opts]) => opts?.keys)
      .filter((keys) => keys !== undefined);

  it("the review dialog reads the proposal by key and shows its own counts", async () => {
    // Fails when the dialog shows the list row's state, or sends no read by key.
    const row = { ...CITING, advice: "accept" as const, advice_reasons: [READY] };
    await showCiting([row], async () => ({ proposals: [{ ...row, citation_check: OWN }], total: 1 }));
    // The row says what the page's check did, under the advice it leaves as it is.
    const line = screen.getByTestId("proposal-citations");
    expect(line).toHaveTextContent(/^Citations: not checked on this page$/);
    expect(screen.getByText("Ready to accept").compareDocumentPosition(line)).toBe(Node.DOCUMENT_POSITION_FOLLOWING);
    expect(screen.getByRole("checkbox", { name: "Select deploy_window" })).toBeInTheDocument();
    expect(keyReads()).toEqual([]);
    const dialog = await open();
    expect(keyReads()).toEqual([["deploy_window"]]);
    const citations = fact(dialog, "Citations");
    await within(citations).findByText(OWN_LINE);
    expect(citations).not.toHaveTextContent("not checked");
    expect(within(citations).getByText(FOUND_NOTE)).toBeInTheDocument();
    // After the advice, as in the row.
    expect(fact(dialog, "Advice").compareDocumentPosition(citations)).toBe(Node.DOCUMENT_POSITION_FOLLOWING);
    // Each cited document the reader can read: its key as text, its revision and how it reads.
    const [found, changed] = within(citations).getAllByRole("listitem");
    expect(found).toHaveTextContent(/^handbook\/returns\.mdrevision 3found$/);
    expect(changed).toHaveTextContent("handbook/<b>refunds</b>.mdrevision 2unchecked (the document changed since)");
    expect(changed.querySelector("b")).toBeNull();
    expect(within(citations).queryByText("A document you cannot read is counted and not named.")).toBeNull();
    expect(await axeViolations(dialog)).toEqual([]);
  });

  it("a review opened from the address sends no second read", async () => {
    // Fails when the review asks again for what the read that found the proposal answered.
    const own = { ...P, citation_check: OWN };
    showLinked("deploy_window", [CITING], { proposals: [own], total: 1 });
    const dialog = await screen.findByRole("dialog", { name: "Review proposal" });
    await within(dialog).findByText("The complete proposal text");
    expect(fact(dialog, "Citations")).toHaveTextContent(OWN_LINE);
    expect(keyReads()).toEqual([["deploy_window"]]);
  });

  it("a failed citation read says so and leaves Accept available", async () => {
    // Fails when a read that failed shows a count or a zero, or holds the decision.
    await showCiting([CITING], async () => {
      throw new Error("unreachable");
    });
    const dialog = await open();
    const citations = fact(dialog, "Citations");
    await within(citations).findByText("could not be read. Close and open the review again.");
    expect(citations.textContent).not.toMatch(/\d/);
    expect(within(dialog).getByRole("button", { name: "Accept reviewed fact" })).toBeEnabled();
    expect(within(dialog).getByRole("button", { name: "Reject" })).toBeEnabled();
    await userEvent.click(within(dialog).getByRole("button", { name: "Accept reviewed fact" }));
    await waitFor(() => expect(api.decideProposals).toHaveBeenCalledTimes(1));
  });

  it("a proposal with too many citations to check alone says so and shows no count", async () => {
    // Fails when the review of a proposal no check can take shows the row's words for a
    // page, a count or a zero.
    await showCiting([CITING], async () => ({ proposals: [CITING], total: 1 }));
    const dialog = await open();
    const citations = fact(dialog, "Citations");
    await within(citations).findByText("not checked. Too many citations to check at once.");
    expect(citations.textContent).not.toMatch(/\d/);
    expect(within(citations).queryByText(FOUND_NOTE)).toBeNull();
  });

  it.each<[string, Listed]>([
    ["ran no check", { proposals: [{ ...P, citation_check: { checked: false, reason: "unavailable" } }], total: 1 }],
    ["lists the proposal no more", { proposals: [], total: 0 }],
  ])("a read by key that %s says the citations could not be read", async (_how, answer) => {
    // Fails when a check the server could not run is worded as too many citations, or a
    // proposal decided meanwhile keeps the row's state.
    await showCiting([CITING], async () => answer);
    const dialog = await open();
    await within(fact(dialog, "Citations")).findByText("could not be read. Close and open the review again.");
  });

  it("a document's line counts its quotes not found at the write and names another namespace", async () => {
    // Fails when a document one of whose quotes was not found reads as found alone, or a
    // document of another namespace is listed by a bare key.
    const partly: ProposalCitationCheck = {
      checked: true,
      verdict_counts: { found: 2, not_in_cited_revision: 1, unchecked: 0 },
      reason_counts: {},
      documents: [
        { namespace: "team", key: "runbooks/deploys.md", revision: 4, verdict: "found", reason: "", missed: 1 },
        { namespace: "handbook", key: "returns.md", revision: 3, verdict: "found", reason: "", missed: 0 },
      ],
    };
    await showCiting([CITING], async () => ({ proposals: [{ ...P, citation_check: partly }], total: 1 }));
    const citations = fact(await open(), "Citations");
    await within(citations).findByText("2 found, 1 not in the cited revision");
    const [own, other] = within(citations).getAllByRole("listitem");
    expect(own).toHaveTextContent(/^runbooks\/deploys\.mdrevision 4found, 1 not in the cited revision$/);
    expect(other).toHaveTextContent(/^returns\.mdin namespace handbookrevision 3found$/);
  });

  it("a document the reader cannot read is counted and not named", async () => {
    // Fails when the count of an unreadable document is dropped, or the review does not
    // say why the documents listed are fewer than the citations counted.
    const hidden: ProposalCitationCheck = {
      checked: true,
      verdict_counts: { found: 1, not_in_cited_revision: 0, unchecked: 1 },
      reason_counts: { unreadable: 1 },
      documents: [{ key: "handbook/returns.md", revision: 3, verdict: "found", reason: "" }],
    };
    await showCiting([CITING], async () => ({ proposals: [{ ...P, citation_check: hidden }], total: 1 }));
    const citations = fact(await open(), "Citations");
    await within(citations).findByText("1 found, 1 unchecked (you cannot read the document)");
    expect(within(citations).getAllByRole("listitem")).toHaveLength(1);
    expect(within(citations).getByText("A document you cannot read is counted and not named.")).toBeInTheDocument();
  });

  it("a row without citations sends no by-key read", async () => {
    // Fails when a namespace whose proposals cite nothing makes a request it did not make,
    // or draws a Citations line or row.
    const older = { ...SECOND };
    await showCiting([{ ...P, citation_check: null }, older], async () => ({ proposals: [], total: 0 }));
    expect(screen.queryByTestId("proposal-citations")).toBeNull();
    for (const key of [P.memory_key, SECOND.memory_key]) {
      const dialog = await open(key);
      expect(within(dialog).queryByText("Citations", { selector: "dt" })).toBeNull();
      await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
      await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    }
    expect(keyReads()).toEqual([]);
  });

  it("an answer for a review that was closed is dropped", async () => {
    // Fails when the counts of a review closed before its read answered are drawn in the
    // review opened after it.
    const second: MemoryProposal = { ...SECOND, citation_check: UNREACHED };
    const reads = new Map<string, (answer: Listed) => void>();
    await showCiting([CITING, second], (key) => new Promise<Listed>((resolve) => void reads.set(key, resolve)));
    const first = await open();
    // While the read is out the row says so, in a live region, and shows no count.
    expect(within(fact(first, "Citations")).getByRole("status")).toHaveTextContent(/^reading…$/);
    await userEvent.click(within(first).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    const dialog = await open(second.memory_key);
    await act(async () => reads.get(P.memory_key)?.({ proposals: [{ ...P, citation_check: OWN }], total: 1 }));
    expect(fact(dialog, "Key")).toHaveTextContent(second.memory_key);
    expect(fact(dialog, "Citations")).toHaveTextContent(/^reading…$/);
    const own: ProposalCitationCheck = { checked: true, verdict_counts: { found: 4 } };
    await act(async () =>
      reads.get(second.memory_key)?.({ proposals: [{ ...second, citation_check: own }], total: 1 }),
    );
    expect(within(fact(dialog, "Citations")).getByRole("status")).toHaveTextContent(/^4 found$/);
    // The text read beside the citations is still on screen.
    expect(within(dialog).getByText("The complete proposal text")).toBeInTheDocument();
  });

  it.each<[string, Listed | Error]>([
    ["a failure", new Error("unreachable")],
    ["older counts", { proposals: [{ ...P, citation_check: OWN }], total: 1 }],
  ])("%s that answers late for an earlier opening of the same row is dropped", async (_what, late) => {
    // Fails when a row opened, closed and opened again shows what its first opening read,
    // which answers after the second's: the list keeps one object for the row.
    const reads: { resolve: (answer: Listed) => void; reject: (e: Error) => void }[] = [];
    await showCiting([CITING], () => new Promise<Listed>((resolve, reject) => void reads.push({ resolve, reject })));
    const first = await open();
    await userEvent.click(within(first).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    const dialog = await open();
    expect(reads).toHaveLength(2);
    const own: ProposalCitationCheck = { checked: true, verdict_counts: { found: 4 } };
    await act(async () => reads[1].resolve({ proposals: [{ ...P, citation_check: own }], total: 1 }));
    const line = within(fact(dialog, "Citations")).getByRole("status");
    expect(line).toHaveTextContent(/^4 found$/);
    await act(async () => (late instanceof Error ? reads[0].reject(late) : reads[0].resolve(late)));
    expect(line).toHaveTextContent(/^4 found$/);
    expect(within(fact(dialog, "Citations")).queryAllByRole("listitem")).toHaveLength(0);
  });

  it("a text read that fails late for an earlier opening of the same row is dropped", async () => {
    // Fails when the failure of the first opening's read replaces the text the second
    // opening read, and holds both decisions.
    const reads: { resolve: (row: MemoryById) => void; reject: (e: Error) => void }[] = [];
    vi.mocked(api.getMemoryById).mockImplementation(
      () => new Promise<MemoryById>((resolve, reject) => void reads.push({ resolve, reject })),
    );
    await show([P]);
    await userEvent.click(screen.getByRole("button", { name: P.memory_key }));
    const first = await screen.findByRole("dialog", { name: "Review proposal" });
    await userEvent.click(within(first).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    await userEvent.click(screen.getByRole("button", { name: P.memory_key }));
    const dialog = await screen.findByRole("dialog", { name: "Review proposal" });
    expect(reads).toHaveLength(2);
    await act(async () => reads[1].resolve(whole(P)));
    expect(within(dialog).getByText("The complete proposal text")).toBeInTheDocument();
    await act(async () => reads[0].reject(new Error("unreachable")));
    expect(within(dialog).getByText("The complete proposal text")).toBeInTheDocument();
    expect(within(dialog).queryByRole("alert")).toBeNull();
    expect(within(dialog).getByRole("button", { name: "Accept reviewed fact" })).toBeEnabled();
  });
});

describe("more pages of proposals", () => {
  const row = (n: number): MemoryProposal => ({ ...P, memory_id: `m${n}`, memory_key: `key_${n}` });
  const bar = () => screen.getByRole("group", { name: "Proposal count and selection" });
  const more = () => screen.getByRole("button", { name: "Load more" });
  const keys = () => screen.getAllByRole("button", { name: /^key_\d+$/ }).map((b) => b.textContent);
  const CUT = "More proposals wait. This deployment lists only the first page for now.";
  const opinion = (memory_id: string, title = "Does not fit, the server says"): CuratorOpinion => ({
    memory_id,
    verdict: { code: "does_not_fit", title },
    reason: { code: "not_durable", title: "True for one task only" },
  });
  const line = (key: string) =>
    within(screen.getByRole("button", { name: key }).closest("tr") as HTMLElement).queryByTestId("proposal-opinion");

  /** Renders the panel over a first page of `rows` that counts `total` and carries `cursor`. */
  async function firstPage(rows: MemoryProposal[], total: number, cursor: string) {
    listed = rows;
    vi.mocked(api.listProposals).mockResolvedValueOnce({ proposals: rows, total, next_cursor: cursor });
    render(<ProposalsPanel />);
    await screen.findAllByText(rows[0].memory_key);
  }

  /** Answers the next list read with `rows`, which the read by id then serves too. */
  function nextPage(rows: MemoryProposal[], cursor = "", over: Partial<Listed> = {}) {
    listed = [...listed, ...rows];
    vi.mocked(api.listProposals).mockResolvedValueOnce({
      proposals: rows,
      total: rows.length,
      ...(cursor ? { next_cursor: cursor } : {}),
      ...over,
    });
  }

  it("a proposal of a selected row's key that Load more appends cannot be selected", async () => {
    // Fails when the one-row-per-key rule compares only the rows of the first page.
    await firstPage([row(1), row(2)], 3, "c1");
    await userEvent.click(screen.getByRole("checkbox", { name: "Select key_1" }));
    nextPage([{ ...row(3), memory_key: "key_1", content_sha256: "d".repeat(64) }]);
    await userEvent.click(more());
    await waitFor(() => expect(screen.getAllByRole("checkbox", { name: "Select key_1" })).toHaveLength(2));
    const [ticked, sibling] = screen.getAllByRole("checkbox", { name: "Select key_1" });
    expect(ticked).toBeChecked();
    expect(sibling).toBeDisabled();
    expect(sibling).toHaveAccessibleDescription(ONE_PER_BATCH);
  });

  it("a review compares the hash it read with the rows Load more appended", async () => {
    // Fails when a review checks the hash it would send against the first page alone.
    const sibling = { ...row(3), memory_key: "key_1", content_sha256: "d".repeat(64) };
    vi.mocked(api.getMemoryById).mockImplementation(async (_org, id) =>
      id === "m1" ? whole(row(1), { content_sha256: sibling.content_sha256 }) : whole(sibling),
    );
    await firstPage([row(1), row(2)], 3, "c1");
    nextPage([sibling]);
    await userEvent.click(more());
    await waitFor(() => expect(screen.getAllByRole("button", { name: "key_1" })).toHaveLength(2));
    const dialog = await open("key_1");
    for (const name of ["Reject", "Accept reviewed fact"]) {
      const button = within(dialog).getByRole("button", { name });
      expect(button).toHaveAttribute("aria-disabled", "true");
      expect(button).toHaveAccessibleDescription(HASH_LISTED_ELSEWHERE);
    }
  });

  it("Load more appends the next page", async () => {
    // Fails when the next page replaces the rows, is asked with another cursor or order
    // than the list's, when the count stops saying that more wait, when the button stays
    // after the queue ended, or when the focus it held goes anywhere but the first row the
    // last page added.
    await firstPage([row(1), row(2)], 5, "c1");
    expect(within(bar()).getByText("the newest 2 of 5 proposals")).toBeInTheDocument();

    // A read that fails keeps the rows and the button, and says so in a toast.
    vi.mocked(api.listProposals).mockRejectedValueOnce(new Error("no answer"));
    await userEvent.click(more());
    await waitFor(() => expect(toastError).toHaveBeenCalledTimes(1));
    expect(vi.mocked(toastError).mock.calls[0][0]).toBe("Couldn't load more proposals");
    expect(keys()).toEqual(["key_1", "key_2"]);
    expect(more()).not.toHaveAttribute("aria-busy");

    nextPage([row(3), row(4)], "c2");
    await userEvent.click(more());
    await screen.findByText("key_4");
    expect(vi.mocked(api.listProposals).mock.calls.at(-1)?.[1]).toMatchObject({ order: "newest", cursor: "c1" });
    expect(keys()).toEqual(["key_1", "key_2", "key_3", "key_4"]);
    expect(within(bar()).getByText("the newest 4 of 5 proposals")).toBeInTheDocument();

    // Past the count the first answer read, the toolbar says that more wait.
    nextPage([row(5), row(6)], "c3");
    await userEvent.click(more());
    await screen.findByText("key_6");
    expect(vi.mocked(api.listProposals).mock.calls.at(-1)?.[1]).toMatchObject({ cursor: "c2" });
    expect(within(bar()).getByText("the newest 6 proposals, more below")).toBeInTheDocument();

    // The last page: the button leaves, the focus it held goes to the first row the page
    // added, and the count is the rows read.
    nextPage([row(7), row(8)]);
    await userEvent.click(more());
    await screen.findByText("key_8");
    expect(screen.queryByRole("button", { name: "Load more" })).toBeNull();
    expect(within(bar()).getByText("8 proposals")).toBeInTheDocument();
    expect(document.activeElement).toBe(screen.getByRole("button", { name: "key_7" }));
  });

  it("the button is busy while the next page is out", async () => {
    // Fails when a second press sends a second read of the same page.
    await firstPage([row(1)], 3, "c1");
    const page = held();
    vi.mocked(api.listProposals).mockImplementationOnce(() => page.answer);
    await userEvent.click(more());
    expect(more()).toHaveAttribute("aria-busy", "true");
    await userEvent.click(more());
    expect(api.listProposals).toHaveBeenCalledTimes(2);
    await page.settle({ proposals: [row(2)], total: 2, next_cursor: "c2" });
    expect(keys()).toEqual(["key_1", "key_2"]);
    expect(more()).not.toHaveAttribute("aria-busy");
  });

  it("an ignored cursor shows the cut notice and appends nothing", async () => {
    // Fails when the first page a server a release behind answered for a cursor is listed
    // a second time, or when the button stays to ask for it again.
    await firstPage([row(1), row(2)], 5, "c1");
    nextPage([], "", { proposals: [row(1), row(2)], total: 5, ignored_args: ["cursor"] });
    await userEvent.click(more());
    const line = await notice(CUT);
    expect(bar()).toContainElement(line);
    expect(keys()).toEqual(["key_1", "key_2"]);
    expect(screen.queryByRole("button", { name: "Load more" })).toBeNull();
    expect(within(bar()).getByText("the newest 2 of 5 proposals")).toBeInTheDocument();

    // The first page read again takes the notice away.
    nextPage([], "", { proposals: [row(1), row(2)], total: 2 });
    await userEvent.click(screen.getByRole("button", { name: "Oldest first" }));
    await waitFor(() => expect(screen.queryByText(CUT)).toBeNull());
  });

  it("a decision reads the first page again", async () => {
    // Fails when the read after a decision sends the cursor, or keeps the appended rows.
    await firstPage([row(1), row(2)], 4, "c1");
    nextPage([row(3), row(4)]);
    await userEvent.click(more());
    await screen.findByText("key_4");

    vi.mocked(api.listProposals).mockResolvedValueOnce({ proposals: [row(2), row(3)], total: 3, next_cursor: "c9" });
    await open("key_1");
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    await waitFor(() => expect(keys()).toEqual(["key_2", "key_3"]));
    const asked = vi.mocked(api.listProposals).mock.calls.at(-1)?.[1];
    expect(asked).toMatchObject({ order: "newest" });
    expect(asked).not.toHaveProperty("cursor");
    // The first page's own cursor is the one Load more sends next.
    expect(within(bar()).getByText("the newest 2 of 3 proposals")).toBeInTheDocument();
    nextPage([row(4)]);
    await userEvent.click(more());
    await screen.findByText("key_4");
    expect(vi.mocked(api.listProposals).mock.calls.at(-1)?.[1]).toMatchObject({ cursor: "c9" });
  });

  it("the opinions of a second page are read in their own call", async () => {
    // Fails when the read after Load more names every listed row, which passes the 100
    // ids one call takes, or when its answer replaces the first page's lines.
    vi.mocked(curatorStatus)
      .mockResolvedValueOnce({ opinions: { items: [opinion("m1")] } })
      .mockResolvedValueOnce({ opinions: { items: [opinion("m3")] } });
    await firstPage([row(1), row(2)], 4, "c1");
    await waitFor(() => expect(line("key_1")).not.toBeNull());
    expect(vi.mocked(curatorStatus).mock.calls[0][1]).toMatchObject({ memoryIds: ["m1", "m2"] });

    nextPage([row(3), row(4)]);
    await userEvent.click(more());
    await waitFor(() => expect(line("key_3")).not.toBeNull());
    expect(curatorStatus).toHaveBeenCalledTimes(2);
    expect(vi.mocked(curatorStatus).mock.calls[1][1]).toMatchObject({
      sections: ["opinions"],
      memoryIds: ["m3", "m4"],
    });
    expect(line("key_1")).not.toBeNull();
    expect(line("key_2")).toBeNull();
    expect(line("key_4")).toBeNull();
  });

  it("a second page's opinions read that fails offers Retry, which reads the rows listed", async () => {
    // Fails when the read after Load more fails in silence, its rows left without their
    // opinions until the tab is opened again, or when the line names a request: none is
    // known here.
    vi.mocked(curatorStatus)
      .mockResolvedValueOnce({ opinions: { items: [opinion("m1")] } })
      .mockRejectedValueOnce(new Error("no answer"))
      .mockResolvedValue({ opinions: { items: [opinion("m1"), opinion("m3")] } });
    await firstPage([row(1), row(2)], 3, "c1");
    await waitFor(() => expect(line("key_1")).not.toBeNull());
    nextPage([row(3)]);
    await userEvent.click(more());
    const state = screen.getByTestId("opinions-request-state");
    await waitFor(() => expect(state).toHaveTextContent(/^Couldn't load the model's opinions: no answer$/));
    expect(line("key_1")).not.toBeNull();
    expect(line("key_3")).toBeNull();

    // Retry leaves when the read answers: the panel has taken the focus it held.
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(state.closest("[tabindex='-1']")).toHaveFocus();
    await waitFor(() => expect(line("key_3")).not.toBeNull());
    expect(curatorStatus).toHaveBeenCalledTimes(3);
    expect(vi.mocked(curatorStatus).mock.calls[2][1]).toMatchObject({ memoryIds: ["m1", "m2", "m3"] });
    expect(state).toBeEmptyDOMElement();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(state.closest("[tabindex='-1']")).toHaveFocus();
  });

  it("a first page's opinions read that answers after a second page's failed keeps the failure on the line", async () => {
    // Fails when a read that was out while another failed takes the failure off the line:
    // its answer names none of the rows the failed read named, and nothing reads them.
    type Answer = Awaited<ReturnType<typeof curatorStatus>>;
    let answer: (said: Answer) => void = () => {};
    vi.mocked(curatorStatus)
      .mockImplementationOnce(() => new Promise<Answer>((resolve) => (answer = resolve)))
      .mockRejectedValueOnce(new Error("no answer"));
    await firstPage([row(1), row(2)], 3, "c1");
    await waitFor(() => expect(curatorStatus).toHaveBeenCalledTimes(1));
    nextPage([row(3)]);
    await userEvent.click(more());
    const state = screen.getByTestId("opinions-request-state");
    await waitFor(() => expect(state).toHaveTextContent(/^Couldn't load the model's opinions: no answer$/));
    const retry = screen.getByRole("button", { name: "Retry" });

    await act(async () => answer({ opinions: { items: [opinion("m1")] } }));
    expect(line("key_1")).not.toBeNull();
    expect(state).toHaveTextContent(/^Couldn't load the model's opinions: no answer$/);
    expect(screen.getByRole("button", { name: "Retry" })).toBe(retry);
  });

  it("a Retry that answers after the read of a later page failed keeps the failure on the line", async () => {
    // Fails when a Retry that was out while the read after Load more failed takes the
    // failure off the line: the rows that page added stay without their opinions, and
    // nothing on the tab reads them.
    type Answer = Awaited<ReturnType<typeof curatorStatus>>;
    let answer: (said: Answer) => void = () => {};
    vi.mocked(curatorStatus)
      .mockResolvedValueOnce({ opinions: { items: [opinion("m1")] } })
      .mockRejectedValueOnce(new Error("no answer"))
      .mockImplementationOnce(() => new Promise<Answer>((resolve) => (answer = resolve)))
      .mockRejectedValueOnce(new Error("still none"))
      .mockResolvedValue({ opinions: { items: [opinion("m1"), opinion("m3"), opinion("m4")] } });
    await firstPage([row(1), row(2)], 4, "c1");
    await waitFor(() => expect(line("key_1")).not.toBeNull());
    nextPage([row(3)], "c2");
    await userEvent.click(more());
    const state = screen.getByTestId("opinions-request-state");
    await waitFor(() => expect(state).toHaveTextContent(/^Couldn't load the model's opinions: no answer$/));

    // Retry is out with the three rows listed when the next page's read fails.
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(curatorStatus).toHaveBeenCalledTimes(3));
    nextPage([row(4)]);
    await userEvent.click(more());
    await waitFor(() => expect(curatorStatus).toHaveBeenCalledTimes(4));
    await act(async () => answer({ opinions: { items: [opinion("m1"), opinion("m3")] } }));
    expect(line("key_3")).not.toBeNull();
    expect(line("key_4")).toBeNull();
    expect(state).toHaveTextContent(/^Couldn't load the model's opinions: no answer$/);

    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(line("key_4")).not.toBeNull());
    expect(vi.mocked(curatorStatus).mock.lastCall?.[1]).toMatchObject({ memoryIds: ["m1", "m2", "m3", "m4"] });
    expect(state).toBeEmptyDOMElement();
  });

  it.each<[string, Listed | Error]>([
    ["fails", new Error("no answer")],
    ["answers", { proposals: [row(3)], total: 1 }],
  ])("a Load more read that %s after the panel left the page does nothing", async (_how, late) => {
    // Fails when a panel that left the page keeps its Load more read: the read reports its
    // failure on the view shown after it, or reads the opinions of rows nothing lists.
    let settle: () => void = () => {};
    const page = new Promise<Listed>((resolve, reject) => {
      settle = () => (late instanceof Error ? reject(late) : resolve(late));
    });
    await firstPage([row(1), row(2)], 3, "c1");
    await waitFor(() => expect(curatorStatus).toHaveBeenCalledTimes(1));
    vi.mocked(api.listProposals).mockReturnValueOnce(page);
    await userEvent.click(more());

    cleanup();
    await act(async () => {
      settle();
      await page.catch(() => {});
    });
    expect(toastError).not.toHaveBeenCalled();
    expect(curatorStatus).toHaveBeenCalledTimes(1);
  });

  type Opinions = Awaited<ReturnType<typeof curatorStatus>>;
  it.each<[string, Opinions | Error]>([
    ["fails", new Error("no answer")],
    ["answers", { opinions: { items: [opinion("m3", "Fits, the server said before")] } }],
  ])("an appended page's opinions read that %s after a decision changes no line", async (_how, late) => {
    // Fails when the first page read again leaves the opinions read of a page appended
    // before the last one out: its answer clears or replaces the line of a row that the
    // decision moved onto the first page.
    let settle: () => void = () => {};
    const second = new Promise<Opinions>((resolve, reject) => {
      settle = () => (late instanceof Error ? reject(late) : resolve(late));
    });
    // The read for the second page stays out; a read that names m3 after it answers for m3.
    vi.mocked(curatorStatus).mockImplementation((_scope, asked) =>
      asked.memoryIds?.join() === "m3,m4"
        ? second
        : Promise.resolve({ opinions: { items: asked.memoryIds?.includes("m3") ? [opinion("m3")] : [] } }),
    );
    await firstPage([row(1), row(2)], 6, "c1");
    nextPage([row(3), row(4)], "c2");
    await userEvent.click(more());
    await screen.findByText("key_4");
    nextPage([row(5), row(6)]);
    await userEvent.click(more());
    await screen.findByText("key_6");

    vi.mocked(api.listProposals).mockResolvedValueOnce({ proposals: [row(2), row(3)], total: 5, next_cursor: "c9" });
    await open("key_1");
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    await waitFor(() => expect(line("key_3")).not.toBeNull());

    await act(async () => {
      settle();
      await second.catch(() => {});
    });
    expect(line("key_3")).toHaveTextContent(/^Model opinion: Does not fit, the server says$/);
  });
});

describe("a request for opinions on the Proposals tab", () => {
  const POLL_MS = 15_000;
  const request = (over: Partial<CuratorRequest> = {}): CuratorRequest => ({
    request_id: "curq-1700000000",
    state: "queued",
    filed_at: new Date(Date.now() - 60_000).toISOString(),
    asked: 1,
    answered: 0,
    calls: 0,
    usd: 0,
    model: "",
    model_title: "",
    ...over,
  });
  const opinion: CuratorOpinion = {
    memory_id: "m1",
    verdict: { code: "fits", title: "Fits, the server says" },
    reason: { code: "in_scope", title: "In the guide's scope" },
  };
  const stateLine = () => screen.getByTestId("opinions-request-state");
  const rowLine = () =>
    within(screen.getByRole("button", { name: P.memory_key }).closest("tr") as HTMLElement).queryByTestId(
      "proposal-opinion",
    );
  /** Lets `ms` of the tab's clock pass, and what the timers then started settle. */
  const pass = (ms: number) => act(async () => void (await vi.advanceTimersByTimeAsync(ms)));
  const PLAN = {
    dry_run: true,
    asked: [{ memory_id: "m1", memory_key: P.memory_key }],
    passed_over: [],
    estimate: { calls: 1, usd: 0.0014, priced: true },
    starts_within_s: 300,
    request_id: "",
    state: "",
  };

  afterEach(() => vi.useRealTimers());

  it("the opinions appear when the request is done, and the tab then reads no more", async () => {
    // Fails when the tab waits for a reload to show a request's opinions, reads them in a
    // call of its own, or keeps reading once the request ended.
    vi.useFakeTimers({ shouldAdvanceTime: true });
    vi.mocked(curatorStatus)
      .mockResolvedValueOnce({ opinions: { items: [], request: request() } })
      .mockResolvedValueOnce({ opinions: { items: [], request: request({ state: "running" }) } })
      .mockResolvedValue({
        opinions: { items: [opinion], request: request({ state: "done", answered: 1, calls: 1 }) },
      });
    await show([P]);
    await waitFor(() => expect(stateLine()).toHaveTextContent("Opinions requested at"));
    expect(stateLine()).toHaveAttribute("role", "status");
    expect(rowLine()).toBeNull();

    await pass(POLL_MS);
    expect(curatorStatus).toHaveBeenCalledTimes(2);
    expect(stateLine()).toHaveTextContent("The model is reading 1 proposal.");
    await pass(POLL_MS);
    expect(curatorStatus).toHaveBeenCalledTimes(3);
    // The read that says done is the one that brings the opinions.
    expect(vi.mocked(curatorStatus).mock.calls[2][1]).toMatchObject({ sections: ["opinions"], memoryIds: ["m1"] });
    expect(stateLine()).toHaveTextContent("1 of 1 proposal got an opinion, $0.0000 for 1 model call.");
    expect(rowLine()).toHaveTextContent("Model opinion: Fits, the server says");
    await pass(POLL_MS * 8);
    expect(curatorStatus).toHaveBeenCalledTimes(3);
  });

  describe("with a second page listed", () => {
    const row = (n: number): MemoryProposal => ({ ...P, memory_id: `m${n}`, memory_key: `key_${n}` });
    const lineAt = (key: string) =>
      within(screen.getByRole("button", { name: key }).closest("tr") as HTMLElement).queryByTestId("proposal-opinion");
    const idsOf = (call: number) => vi.mocked(curatorStatus).mock.calls[call][1].memoryIds;

    /** Renders the panel over `first`, then appends `second` with Load more. */
    async function twoPages(first: MemoryProposal[], second: MemoryProposal[]) {
      listed = [...first, ...second];
      vi.mocked(api.listProposals)
        .mockResolvedValueOnce({ proposals: first, total: listed.length, next_cursor: "c1" })
        .mockResolvedValueOnce({ proposals: second, total: second.length });
      render(<ProposalsPanel />);
      await screen.findByText(first[0].memory_key);
      await userEvent.click(screen.getByRole("button", { name: "Load more" }));
      await screen.findByText(second[0].memory_key);
    }

    it("an open request is polled with one read, and the read that ends it reads every other page", async () => {
      // Fails when a tick reads the opinions of every listed row while the request is open,
      // or when the rows past the first read's 100 never get the opinions of a request that
      // ended.
      vi.useFakeTimers({ shouldAdvanceTime: true });
      let state: CuratorRequest["state"] = "running";
      vi.mocked(curatorStatus).mockImplementation(async (_scope, asked) => ({
        opinions: {
          items:
            state === "done"
              ? ["m1", "m101"]
                  .filter((id) => asked.memoryIds?.includes(id))
                  .map((id) => ({ ...opinion, memory_id: id }))
              : [],
          request: request({ state, asked: 2, answered: state === "done" ? 2 : 0 }),
        },
      }));
      const first = Array.from({ length: 100 }, (_, n) => row(n + 1));
      await twoPages(first, [row(101)]);
      await waitFor(() => expect(curatorStatus).toHaveBeenCalledTimes(2));
      expect(stateLine()).toHaveTextContent("The model is reading 2 proposals.");

      // A tick while the request runs: one read, of the first 100 rows.
      await pass(POLL_MS);
      expect(curatorStatus).toHaveBeenCalledTimes(3);
      expect(idsOf(2)).toHaveLength(100);
      expect(idsOf(2)?.[0]).toBe("m1");

      // The read that says done is followed by one read for the rows after it.
      state = "done";
      await pass(POLL_MS);
      expect(curatorStatus).toHaveBeenCalledTimes(5);
      expect(idsOf(3)).toHaveLength(100);
      expect(idsOf(4)).toEqual(["m101"]);
      expect(stateLine()).toHaveTextContent("2 of 2 proposals got an opinion.");
      expect(lineAt("key_1")).toHaveTextContent("Model opinion: Fits, the server says");
      expect(lineAt("key_101")).toHaveTextContent("Model opinion: Fits, the server says");
      await pass(POLL_MS * 8);
      expect(curatorStatus).toHaveBeenCalledTimes(5);
      // 101 rows are drawn: more than the default time on a loaded machine.
    }, 60_000);

    it("a read past the first 100 rows that fails keeps their opinions and offers Retry, which reads every page", async () => {
      // Fails when a failed read after a request ended deletes the opinions its rows held,
      // leaves the tab without Retry, or when Retry reads the first 100 rows alone.
      vi.useFakeTimers({ shouldAdvanceTime: true });
      let state: CuratorRequest["state"] = "running";
      let fails = false;
      let title = "Fits, the server said before";
      vi.mocked(curatorStatus).mockImplementation(async (_scope, asked) => {
        const later = asked.memoryIds?.[0] === "m101";
        if (later && fails) throw new Error("no answer");
        return {
          opinions: {
            items: later ? [{ ...opinion, memory_id: "m101", verdict: { code: "fits", title } }] : [],
            request: request({ state, asked: 2, answered: state === "done" ? 2 : 0 }),
          },
        };
      });
      const first = Array.from({ length: 100 }, (_, n) => row(n + 1));
      await twoPages(first, [row(101)]);
      // Row 101 holds the opinion of an earlier pass.
      await waitFor(() => expect(lineAt("key_101")).toHaveTextContent("Model opinion: Fits, the server said before"));
      expect(curatorStatus).toHaveBeenCalledTimes(2);

      // The request ends, and the read for the row after the first 100 fails.
      state = "done";
      fails = true;
      await pass(POLL_MS);
      expect(curatorStatus).toHaveBeenCalledTimes(4);
      expect(idsOf(3)).toEqual(["m101"]);
      expect(lineAt("key_101")).toHaveTextContent("Model opinion: Fits, the server said before");
      expect(stateLine().textContent).toBe(
        "2 of 2 proposals got an opinion. Couldn't load the model's opinions: no answer",
      );

      // Retry reads the first 100 rows and the row after them, whose answer lands.
      fails = false;
      title = "Fits, the server says";
      await userEvent.click(screen.getByRole("button", { name: "Retry" }));
      await waitFor(() => expect(lineAt("key_101")).toHaveTextContent("Model opinion: Fits, the server says"));
      expect(curatorStatus).toHaveBeenCalledTimes(6);
      expect(idsOf(4)).toHaveLength(100);
      expect(idsOf(5)).toEqual(["m101"]);
      expect(stateLine().textContent).toBe("2 of 2 proposals got an opinion.");
      expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
      // 101 rows are drawn: more than the default time on a loaded machine.
    }, 60_000);

    it("Retry reads a page past the first 100 rows again while a request is open", async () => {
      // Fails when Retry, under a request that is queued or running, reads the first 100
      // rows alone and takes the failure off the line with the page's rows still unread.
      vi.useFakeTimers({ shouldAdvanceTime: true });
      let fails = true;
      vi.mocked(curatorStatus).mockImplementation(async (_scope, asked) => {
        const later = asked.memoryIds?.[0] === "m101";
        if (later && fails) throw new Error("no answer");
        return {
          opinions: {
            items: later ? [{ ...opinion, memory_id: "m101" }] : [],
            request: request({ state: "running", asked: 2 }),
          },
        };
      });
      const first = Array.from({ length: 100 }, (_, n) => row(n + 1));
      await twoPages(first, [row(101)]);
      await waitFor(() =>
        expect(stateLine().textContent).toBe(
          "The model is reading 2 proposals. Couldn't load the model's opinions: no answer",
        ),
      );
      expect(curatorStatus).toHaveBeenCalledTimes(2);
      expect(lineAt("key_101")).toBeNull();

      fails = false;
      await userEvent.click(screen.getByRole("button", { name: "Retry" }));
      await waitFor(() => expect(lineAt("key_101")).toHaveTextContent("Model opinion: Fits, the server says"));
      expect(curatorStatus).toHaveBeenCalledTimes(4);
      expect(idsOf(2)).toHaveLength(100);
      expect(idsOf(3)).toEqual(["m101"]);
      expect(stateLine().textContent).toBe("The model is reading 2 proposals.");
      expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();

      // With no failure on the line, a tick reads the first 100 rows alone again.
      await pass(POLL_MS);
      expect(curatorStatus).toHaveBeenCalledTimes(5);
      expect(idsOf(4)).toHaveLength(100);
      // 101 rows are drawn: more than the default time on a loaded machine.
    }, 60_000);

    it("after a failure a tick under an open request reads every page, and a page that keeps failing keeps the line in place", async () => {
      // Fails when a tick after a failed read names the first 100 rows alone, or when their
      // answer takes the failure off the line before the page that failed is read again:
      // the failure and Retry leave and come back at every tick.
      vi.useFakeTimers({ shouldAdvanceTime: true });
      let fails = true;
      // Each failure the server answers carries its own request id.
      let answers = 0;
      // The reads of row 101 that are out: each answers, or fails, when the test settles it.
      const out: (() => void)[] = [];
      const settle = () => act(async () => out.shift()?.());
      vi.mocked(curatorStatus).mockImplementation(async (_scope, asked) => {
        const later = asked.memoryIds?.[0] === "m101";
        if (later) await new Promise<void>((done) => void out.push(done));
        if (later && fails) throw new ApiError({ status: 503, message: "no answer", requestId: `r${++answers}` });
        return {
          opinions: {
            items: later ? [{ ...opinion, memory_id: "m101" }] : [],
            request: request({ state: "running", asked: 2 }),
          },
        };
      });
      const first = Array.from({ length: 100 }, (_, n) => row(n + 1));
      await twoPages(first, [row(101)]);
      await waitFor(() => expect(out).toHaveLength(1));
      await settle();
      const refused = new ApiError({ status: 503, message: "no answer", requestId: "r1" });
      const unread = `The model is reading 2 proposals. Couldn't load the model's opinions: ${errorLine(refused, { read: true })}`;
      expect(unread).toContain("Request id r1.");
      expect(stateLine().textContent).toBe(unread);
      const retry = screen.getByRole("button", { name: "Retry" });
      expect(curatorStatus).toHaveBeenCalledTimes(2);

      // A tick reads both slices. The first rows answer while the page is still out, and
      // the page then fails again, under another request id: the same words, which a
      // screen reader is not told again, and the same button throughout.
      await pass(POLL_MS);
      expect(curatorStatus).toHaveBeenCalledTimes(4);
      expect(idsOf(2)).toHaveLength(100);
      expect(idsOf(3)).toEqual(["m101"]);
      expect(stateLine().textContent).toBe(unread);
      expect(screen.getByRole("button", { name: "Retry" })).toBe(retry);
      await settle();
      expect(answers).toBe(2);
      expect(stateLine().textContent).toBe(unread);
      expect(screen.getByRole("button", { name: "Retry" })).toBe(retry);

      // The failure leaves the line when the page answers too, not with the first rows,
      // and the tick after that reads the first 100 rows alone.
      fails = false;
      await pass(POLL_MS);
      expect(curatorStatus).toHaveBeenCalledTimes(6);
      expect(screen.getByRole("button", { name: "Retry" })).toBe(retry);
      await settle();
      expect(lineAt("key_101")).toHaveTextContent("Model opinion: Fits, the server says");
      expect(stateLine().textContent).toBe("The model is reading 2 proposals.");
      expect(retry).not.toBeInTheDocument();
      await pass(POLL_MS);
      expect(curatorStatus).toHaveBeenCalledTimes(7);
      expect(idsOf(6)).toHaveLength(100);
      // 101 rows are drawn: more than the default time on a loaded machine.
    }, 60_000);

    it("the read for a page Load more added leaves the request line to the poll", async () => {
      // Fails when a request that ended between two ticks is read as done from the appended
      // page's read: the poll stops there, and the rows listed before it never get their
      // opinions.
      vi.useFakeTimers({ shouldAdvanceTime: true });
      const done = request({ state: "done", asked: 2, answered: 2, calls: 2 });
      vi.mocked(curatorStatus)
        .mockResolvedValueOnce({ opinions: { items: [], request: request({ state: "running", asked: 2 }) } })
        .mockResolvedValueOnce({ opinions: { items: [{ ...opinion, memory_id: "m3" }], request: done } })
        .mockResolvedValue({ opinions: { items: [opinion, { ...opinion, memory_id: "m3" }], request: done } });
      await twoPages([row(1), row(2)], [row(3)]);
      await waitFor(() => expect(lineAt("key_3")).not.toBeNull());
      expect(stateLine()).toHaveTextContent("The model is reading 2 proposals.");
      expect(lineAt("key_1")).toBeNull();

      await pass(POLL_MS);
      expect(curatorStatus).toHaveBeenCalledTimes(3);
      expect(idsOf(2)).toEqual(["m1", "m2", "m3"]);
      expect(stateLine()).toHaveTextContent("2 of 2 proposals got an opinion, $0.0000 for 2 model calls.");
      expect(lineAt("key_1")).not.toBeNull();
    });

    it("a Load more read that answers after a read asked later leaves that read's opinion on the row", async () => {
      // Fails when the answer of the read Load more started replaces what a read asked
      // after it brought: the row loses the opinion of a request that ended, and with the
      // poll stopped nothing reads the row again.
      vi.useFakeTimers({ shouldAdvanceTime: true });
      type Answer = Awaited<ReturnType<typeof curatorStatus>>;
      let state: CuratorRequest["state"] = "running";
      const said = (items: CuratorOpinion[]): Answer => ({
        opinions: { items, request: request({ state, answered: state === "done" ? 1 : 0 }) },
      });
      // The reads of row 101 that are out, in the order they were asked.
      const out: ((answer: Answer) => void)[] = [];
      vi.mocked(curatorStatus).mockImplementation((_scope, asked) =>
        asked.memoryIds?.[0] === "m101"
          ? new Promise<Answer>((resolve) => void out.push(resolve))
          : Promise.resolve(said([])),
      );
      const first = Array.from({ length: 100 }, (_, n) => row(n + 1));
      await twoPages(first, [row(101)]);
      await waitFor(() => expect(out).toHaveLength(1));
      // What the server read for Load more's call, while the request ran.
      const early = said([]);

      // The request ends: the tick's read of the first 100 rows is followed by one of row
      // 101, which answers with its opinion while the read Load more started is still out.
      state = "done";
      await pass(POLL_MS);
      expect(out).toHaveLength(2);
      await act(async () => out[1](said([{ ...opinion, memory_id: "m101" }])));
      expect(lineAt("key_101")).toHaveTextContent("Model opinion: Fits, the server says");

      // The read asked first answers last.
      await act(async () => out[0](early));
      expect(lineAt("key_101")).toHaveTextContent("Model opinion: Fits, the server says");
      // The request ended, so no tick reads the row again.
      const made = vi.mocked(curatorStatus).mock.calls.length;
      await pass(POLL_MS * 4);
      expect(curatorStatus).toHaveBeenCalledTimes(made);
      // 101 rows are drawn: more than the default time on a loaded machine.
    }, 60_000);
  });

  it("a read that fails keeps the line, and Retry reads again", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    vi.mocked(curatorStatus)
      .mockResolvedValueOnce({ opinions: { items: [], request: request({ state: "running" }) } })
      .mockRejectedValueOnce(new Error("no answer"))
      .mockResolvedValue({ opinions: { items: [], request: request({ state: "abandoned" }) } });
    await show([P]);
    await waitFor(() => expect(stateLine()).toHaveTextContent("The model is reading 1 proposal."));
    await pass(POLL_MS);
    expect(stateLine().textContent).toBe(
      "The model is reading 1 proposal. Couldn't load the model's opinions: no answer",
    );
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(stateLine()).toHaveTextContent("The request stopped before it finished."));
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(stateLine().closest("[tabindex='-1']")).toHaveFocus();
    expect(curatorStatus).toHaveBeenCalledTimes(3);
  });

  it("Retry that leaves at a tick hands a focus it held to the panel, and takes none from a row", async () => {
    // Fails when the reads of a tick answer and Retry, which held the focus, leaves it on
    // the page, or when the line clearing moves a focus that was on a row.
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const running = { opinions: { items: [], request: request({ state: "running" }) } };
    vi.mocked(curatorStatus)
      .mockResolvedValueOnce(running)
      .mockRejectedValueOnce(new Error("no answer"))
      .mockResolvedValueOnce(running)
      .mockRejectedValueOnce(new Error("no answer"))
      .mockResolvedValue(running);
    await show([P]);
    await waitFor(() => expect(stateLine()).toHaveTextContent("The model is reading 1 proposal."));
    const panel = stateLine().closest("[tabindex='-1']");
    await pass(POLL_MS);
    act(() => screen.getByRole("button", { name: "Retry" }).focus());
    expect(screen.getByRole("button", { name: "Retry" })).toHaveFocus();
    await pass(POLL_MS);
    expect(curatorStatus).toHaveBeenCalledTimes(3);
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(panel).toHaveFocus();

    // The next failure, with the focus on the row's key: it stays there when Retry leaves.
    await pass(POLL_MS);
    expect(screen.getByRole("button", { name: "Retry" })).toBeInTheDocument();
    const key = screen.getByRole("button", { name: P.memory_key });
    act(() => key.focus());
    await pass(POLL_MS);
    expect(curatorStatus).toHaveBeenCalledTimes(5);
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(key).toHaveFocus();
  });

  it("a sent request shows as queued at once", async () => {
    // Fails when the line waits for the next poll after "Ask the model".
    vi.mocked(curatorStatus)
      .mockResolvedValueOnce({ opinions: { items: [], request: null } })
      .mockResolvedValue({ opinions: { items: [], request: request() } });
    vi.mocked(curatorOpinionsRequest)
      .mockResolvedValueOnce(PLAN)
      .mockResolvedValueOnce({ ...PLAN, dry_run: false, request_id: "curq-1700000000", state: "queued" });
    await show([P]);
    await waitFor(() => expect(curatorStatus).toHaveBeenCalledTimes(1));
    expect(stateLine()).toBeEmptyDOMElement();
    await userEvent.click(screen.getByRole("checkbox", { name: `Select ${P.memory_key}` }));
    await userEvent.click(screen.getByRole("button", { name: "Get opinions…" }));
    const dialog = await screen.findByRole("dialog", { name: "Get opinions" });
    await userEvent.click(await within(dialog).findByRole("button", { name: "Ask the model" }));
    await waitFor(() => expect(stateLine()).toHaveTextContent("Opinions requested at"));
    expect(curatorStatus).toHaveBeenCalledTimes(2);
  });

  it("a server that sends no request draws no line, and a role without the report reads nothing", async () => {
    // Fails when the tab polls with no request open, or calls an op the role cannot.
    vi.useFakeTimers({ shouldAdvanceTime: true });
    await show([P]);
    await waitFor(() => expect(curatorStatus).toHaveBeenCalledTimes(1));
    await pass(POLL_MS * 4);
    expect(stateLine()).toBeEmptyDOMElement();
    expect(curatorStatus).toHaveBeenCalledTimes(1);

    cleanup();
    vi.mocked(curatorStatus).mockClear();
    signIn("writer");
    await show([P]);
    await pass(POLL_MS * 4);
    expect(stateLine()).toBeEmptyDOMElement();
    expect(curatorStatus).not.toHaveBeenCalled();
  });

  it("the review dialog asks about the proposal under review", async () => {
    // Fails when the request names another row of the key, or when asking closes the review.
    vi.mocked(curatorOpinionsRequest).mockResolvedValue(PLAN);
    const twin: MemoryProposal = { ...P, memory_id: "m9", content_sha256: "b".repeat(64) };
    await show([P, twin]);
    const review = await open();
    await userEvent.click(within(review).getByRole("button", { name: "Get an opinion" }));
    const dialog = await screen.findByRole("dialog", { name: "Get opinions" });
    await waitFor(() => expect(curatorOpinionsRequest).toHaveBeenCalledTimes(1));
    expect(vi.mocked(curatorOpinionsRequest).mock.calls[0][0]).toEqual(SCOPE);
    expect(vi.mocked(curatorOpinionsRequest).mock.calls[0][1]).toMatchObject({ memoryIds: ["m1"], dryRun: true });
    // Cancel closes the request alone: the review is open under it, with its text.
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(dialog).not.toBeInTheDocument());
    expect(review).toBeInTheDocument();
    expect(within(review).getByText("The complete proposal text")).toBeInTheDocument();
    expect(curatorOpinionsRequest).toHaveBeenCalledTimes(1);
  });

  it("Get an opinion is unavailable for a sensitive row, and for a role that cannot ask", async () => {
    // Fails when the review opens a request the server passes over or refuses.
    const high: MemoryProposal = { ...P, value_preview: "", sensitivity: "high" };
    await show([high]);
    let ask = within(await open()).getByRole("button", { name: "Get an opinion" });
    expect(ask).toHaveAttribute("aria-disabled", "true");
    expect(ask).toHaveAccessibleDescription("A sensitive proposal is not sent to a model.");
    await userEvent.click(ask);

    cleanup();
    window.history.replaceState(null, "", HOME);
    signIn("viewer");
    await show([P]);
    ask = within(await open()).getByRole("button", { name: "Get an opinion" });
    expect(ask).toHaveAttribute("aria-disabled", "true");
    expect(ask).toHaveAccessibleDescription("Needs admin on team. An admin of it can grant that.");
    await userEvent.click(ask);
    expect(screen.queryByRole("dialog", { name: "Get opinions" })).toBeNull();
    expect(curatorOpinionsRequest).not.toHaveBeenCalled();
  });
});

describe("the session memories waiting for the caller's review", () => {
  const MINE = "Waiting for my review";
  const MINE_EMPTY = "No memories from your sessions are waiting for review";
  const ATTESTS =
    "Keeping it here records you as its reviewer, so views of verified memories include it. A keep through your coding agent does not.";
  const NEEDS_ADMIN = "Needs admin on team. An admin of it can grant that.";
  const SELF_HINT = "You proposed this, so another administrator accepts it.";
  /** A session memory the agent's service account captured, waiting for review. */
  const CAPTURE: MemoryProposal = {
    ...P,
    memory_id: "c1",
    memory_key: "test_runner",
    content_sha256: "f".repeat(64),
    actor: "process:sa:agent",
    value_preview: "Tests run with pytest -n 4",
    source: { source_class: "extracted", kind: "conversation", refs: [], state: "none" },
  };
  /** The namespace.get answer the panel reads when it opens. */
  const ownIs = (own: boolean) => vi.mocked(api.getNamespace).mockResolvedValue({ own } as never);
  const mineSwitch = () => screen.queryByRole("switch", { name: MINE });
  /** What each list read of the panel asked for `mine`, in order. */
  const askedMine = () => vi.mocked(api.listProposals).mock.calls.map(([, opts]) => opts?.mine);
  /** The list row of `key`. */
  const rowOf = (key: string) => screen.getByRole("button", { name: key }).closest("tr") as HTMLElement;
  /** Whether the focused `button` shows the tooltip that a keep records the caller as reviewer. */
  async function tipOf(button: HTMLElement): Promise<string | null> {
    act(() => button.focus());
    // Past the moment a focus opens a tip.
    await act(async () => {
      await new Promise((r) => setTimeout(r, 50));
    });
    return screen.queryByRole("tooltip")?.textContent ?? null;
  }

  it("an administrator in a namespace that is their own opens on Mine, read once", async () => {
    // Fails when the person behind an agent sign-up, or the single user, opens on every
    // proposal, or when the list is read again once the namespace read answers.
    ownIs(true);
    await show([CAPTURE]);
    expect(api.getNamespace).toHaveBeenCalledTimes(1);
    expect(vi.mocked(api.getNamespace).mock.calls[0][0]).toEqual(SCOPE);
    expect(askedMine()).toEqual([true]);
    expect(mineSwitch()).toBeChecked();
    expect(await axeViolations(screen.getByRole("group", { name: "Proposal count and selection" }))).toEqual([]);
    const dialog = await open(CAPTURE.memory_key);
    expect(within(dialog).getByRole("button", { name: "Drop" })).not.toHaveAttribute("aria-disabled");
    expect(within(dialog).getByRole("button", { name: "Keep" })).not.toHaveAttribute("aria-disabled");
  });

  it("an administrator of a namespace that is not their own opens on every proposal, as before", async () => {
    // Fails when a shared namespace's administrator gets the switch, or a list read with it.
    await show([P]);
    expect(askedMine()).toEqual([false]);
    expect(mineSwitch()).toBeNull();
    const dialog = await open();
    expect(within(dialog).getByRole("button", { name: "Reject" })).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Accept reviewed fact" })).toBeInTheDocument();
    cleanup();
    window.history.replaceState(null, "", HOME);

    // A namespace read that fails counts as not own.
    vi.mocked(api.getNamespace).mockRejectedValue(new Error("no answer"));
    await show([P]);
    expect(askedMine()).toEqual([false, false]);
    expect(mineSwitch()).toBeNull();
  });

  it("a writer elsewhere opens on Mine, decides nothing there, and can list every proposal", async () => {
    // Fails when a writer of a shared namespace opens on proposals it cannot decide, is
    // offered a decision the server refuses, or cannot leave Mine.
    signIn("writer");
    await show([CAPTURE]);
    expect(askedMine()).toEqual([true]);
    expect(mineSwitch()).toBeChecked();
    expect(screen.queryByRole("checkbox", { name: `Select ${CAPTURE.memory_key}` })).toBeNull();

    listed = [CAPTURE, P];
    vi.mocked(api.listProposals).mockResolvedValueOnce({ proposals: [P], total: 1 });
    await userEvent.click(screen.getByRole("switch", { name: MINE }));
    await screen.findAllByText(P.memory_key);
    expect(askedMine()).toEqual([true, false]);
    expect(mineSwitch()).not.toBeChecked();
    const dialog = await open();
    for (const name of ["Reject", "Accept reviewed fact"]) {
      const decision = within(dialog).getByRole("button", { name });
      expect(decision).toHaveAttribute("aria-disabled", "true");
      expect(decision).toHaveAccessibleDescription(NEEDS_ADMIN);
    }
  });

  it("a writer in its own namespace keeps a session memory it wrote, which records no reviewer", async () => {
    // Fails when a writer cannot decide where the server lets it, when the review says
    // another administrator accepts it, or when the keep says it records a reviewer.
    signIn("writer");
    ownIs(true);
    const written = { ...CAPTURE, actor: "human:alice" };
    await show([written]);
    expect(askedMine()).toEqual([true]);
    const dialog = await open(CAPTURE.memory_key);
    expect(within(dialog).queryByText(SELF_HINT)).toBeNull();
    const keep = within(dialog).getByRole("button", { name: "Keep" });
    expect(keep).not.toHaveAttribute("aria-disabled");
    expect(await tipOf(keep)).toBeNull();
    await userEvent.click(keep);
    await waitFor(() =>
      expect(api.decideProposals).toHaveBeenCalledWith(
        SCOPE,
        [CAPTURE.memory_key],
        "accept",
        { [CAPTURE.memory_key]: CAPTURE.content_sha256 },
        "",
      ),
    );
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Kept", "ok"));
  });

  it("a keep with a citation not found says Kept and the key", async () => {
    // Fails when the toast of a keep under Mine speaks of accepting, or names no memory once
    // its review is closed.
    signIn("writer");
    ownIs(true);
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 1,
      results: [
        {
          memory_key: CAPTURE.memory_key,
          decided: true,
          status: "active",
          reason: "",
          citation_check: { checked: true, verdict_counts: { found: 0, not_in_cited_revision: 1, unchecked: 0 } },
        },
      ],
    });
    await show([{ ...CAPTURE, actor: "human:alice" }]);
    const dialog = await open(CAPTURE.memory_key);
    await userEvent.click(within(dialog).getByRole("button", { name: "Keep" }));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(`Kept ${CAPTURE.memory_key}. Its citation was not found.`, "info", {
        stays: true,
      }),
    );
  });

  it("a writer in its own namespace keeps from a plan in the words of memories", async () => {
    // Fails when the batch of a writer in its own namespace is not offered, or speaks of
    // accepting proposals.
    signIn("writer");
    ownIs(true);
    await show([CAPTURE]);
    await pick(CAPTURE.memory_key);
    expect(screen.getByRole("button", { name: "Drop…" })).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Keep…" }));
    const dialog = await screen.findByRole("dialog", { name: "Keep memories" });
    expect(within(dialog).getByText("Read each complete memory before keeping it.")).toBeInTheDocument();
    await within(dialog).findByText("The complete proposal text");
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 1,
      results: [{ memory_key: CAPTURE.memory_key, decided: true, status: "active", reason: "", code: "" }],
    });
    await userEvent.click(within(dialog).getByRole("button", { name: "Keep 1 memory" }));
    expect(await within(dialog).findByText("Kept 1 of 1")).toBeInTheDocument();
  });

  it("an empty Mine says so in the words of memories and keeps the switch", async () => {
    // Fails when the empty state hides the one control that lists the other proposals.
    signIn("writer");
    ownIs(true);
    vi.mocked(api.listProposals).mockResolvedValueOnce({ proposals: [], total: 0 });
    render(<ProposalsPanel />);
    expect(await screen.findByText(MINE_EMPTY)).toBeInTheDocument();
    expect(screen.queryByText("No proposals")).toBeNull();
    listed = [P];
    vi.mocked(api.listProposals).mockResolvedValueOnce({ proposals: [P], total: 1 });
    await userEvent.click(screen.getByRole("switch", { name: MINE }));
    expect(await screen.findByText("Deploys run on Tuesdays")).toBeInTheDocument();
    expect(screen.queryByText(MINE_EMPTY)).toBeNull();
  });

  it("a keep that records the caller as the reviewer says so", async () => {
    // Fails when an administrator's keep of another writer's session memory, or a keep
    // with sign-in off, gives no word that it attests, or when an administrator's keep of
    // their own session memory says it does.
    ownIs(true);
    const theirs = { ...CAPTURE, memory_id: "c2", memory_key: "lint_rule", actor: "human:alice" };
    await show([CAPTURE, theirs]);
    let dialog = await open(CAPTURE.memory_key);
    expect(await tipOf(within(dialog).getByRole("button", { name: "Keep" }))).toBe(ATTESTS);
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(dialog).not.toBeInTheDocument());
    dialog = await open(theirs.memory_key);
    expect(within(dialog).queryByText(SELF_HINT)).toBeNull();
    expect(await tipOf(within(dialog).getByRole("button", { name: "Keep" }))).toBeNull();
    cleanup();
    window.history.replaceState(null, "", HOME);

    // With sign-in off the single user's every keep attests, a session memory or not.
    useStore.setState({ whoami: { authenticated: false, subject: "you" } });
    vi.mocked(api.isSingleUser).mockReturnValue(true);
    await show([P]);
    dialog = await open();
    expect(await tipOf(within(dialog).getByRole("button", { name: "Keep" }))).toBe(ATTESTS);
  });

  it("says what keeping a session memory replaces, in its row, its review and the plan, Mine or not", async () => {
    // Fails when a row the server names replacements for does not say what a keep replaces,
    // loses the count past those named, or words a pinned memory as replaced.
    const replacing: MemoryProposal = {
      ...CAPTURE,
      replaces: [
        { memory_id: "old1", value_preview: "Tests run with pytest", by_edit: false },
        { memory_id: "old2", value_preview: "Never run tests in parallel", by_edit: true },
        { memory_id: "old3", value_preview: "", by_edit: false },
      ],
      replaces_total: 5,
    };
    const lines = [
      'Keeping this replaces: "Tests run with pytest"',
      'Keeping this leaves "Never run tests in parallel" beside it, flagged as a conflict: it is pinned, locked or a definition.',
      "Keeping this replaces: a sensitive memory",
      "+2 more",
    ];
    const said = (root: HTMLElement) =>
      within(within(root).getByRole("list", { name: "What keeping it replaces" }))
        .getAllByRole("listitem")
        .map((li) => li.textContent);
    ownIs(true);
    await show([replacing, P]);
    expect(said(rowOf(CAPTURE.memory_key))).toEqual(lines);
    // A proposal that replaces nothing says nothing of it.
    expect(within(rowOf(P.memory_key)).queryByRole("list", { name: "What keeping it replaces" })).toBeNull();
    expect(await axeViolations(rowOf(CAPTURE.memory_key))).toEqual([]);

    listed = [replacing, P];
    vi.mocked(api.listProposals).mockResolvedValueOnce({ proposals: [replacing, P], total: 2 });
    await userEvent.click(screen.getByRole("switch", { name: MINE }));
    await waitFor(() => expect(askedMine()).toEqual([true, false]));
    await waitFor(() => expect(said(rowOf(CAPTURE.memory_key))).toEqual(lines));
    const dialog = await open(CAPTURE.memory_key);
    expect(said(dialog)).toEqual(lines);
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(dialog).not.toBeInTheDocument());

    await pick(CAPTURE.memory_key);
    const accept = await plan("Accept");
    await within(accept).findByText("The complete proposal text");
    expect(said(item(accept, CAPTURE.memory_key))).toEqual(lines);
  });

  it("says which keeps record a memory as the keeper's decision, in its review and the plan", async () => {
    // Fails when a keep that turns the assistant's words, or an idea nobody decided, into the
    // person's decision says nothing of it, or when a keep that records no such thing (a
    // session memory a user said, or any keep where the namespace is not the caller's own)
    // says it does.
    const DECIDES = "Keeping this records it as your decision.";
    const undecided: MemoryProposal = { ...CAPTURE, stage: "undecided", said_by: "user" };
    const assistantSaid: MemoryProposal = {
      ...CAPTURE,
      memory_id: "c2",
      memory_key: "lint_rule",
      content_sha256: "e".repeat(64),
      stage: "decided",
      said_by: "assistant",
    };
    const userSaid: MemoryProposal = {
      ...CAPTURE,
      memory_id: "c3",
      memory_key: "ci_cache",
      content_sha256: "d".repeat(64),
      stage: "decided",
      said_by: "user",
    };
    ownIs(true);
    await show([undecided, assistantSaid, userSaid]);
    let dialog = await open(undecided.memory_key);
    expect(within(dialog).getByText(DECIDES)).toBeInTheDocument();
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(dialog).not.toBeInTheDocument());
    dialog = await open(userSaid.memory_key);
    expect(within(dialog).queryByText(DECIDES)).toBeNull();
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(dialog).not.toBeInTheDocument());

    await pick(undecided.memory_key, assistantSaid.memory_key, userSaid.memory_key);
    await userEvent.click(screen.getByRole("button", { name: "Keep…" }));
    const keep = await screen.findByRole("dialog", { name: "Keep memories" });
    await within(keep).findAllByText("The complete proposal text");
    expect(within(item(keep, undecided.memory_key)).getByText(DECIDES)).toBeInTheDocument();
    expect(within(item(keep, assistantSaid.memory_key)).getByText(DECIDES)).toBeInTheDocument();
    expect(within(item(keep, userSaid.memory_key)).queryByText(DECIDES)).toBeNull();
    cleanup();
    window.history.replaceState(null, "", HOME);

    // Where the namespace is not the caller's own, a keep leaves who said it as it is.
    ownIs(false);
    await show([undecided]);
    dialog = await open(undecided.memory_key);
    expect(within(dialog).queryByText(DECIDES)).toBeNull();
  });

  it("marks a proposal in the accept plan by the memories an accept flags", async () => {
    // Fails when the plan reads `conflict_with` where the server counted what an accept
    // flags: a peer that retired since is flagged by nothing.
    await show([
      { ...P, conflict_with: ["m9"], flagged_total: 0 },
      { ...SECOND, conflict_with: [], flagged_total: 2 },
    ]);
    await pick("deploy_window", "standup_time");
    const dialog = await plan("Accept");
    await within(dialog).findAllByText("The complete proposal text");
    expect(within(item(dialog, "standup_time")).getByText("Lands in Conflicts when accepted")).toBeInTheDocument();
    expect(within(item(dialog, "deploy_window")).queryByText("Lands in Conflicts when accepted")).toBeNull();
  });

  it("words the codes of a decision a writer may not make", async () => {
    // Fails when not_writer or not_rejected falls back to the server's sentence.
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 0,
      results: [
        { memory_key: "deploy_window", decided: false, status: "proposed", reason: "not yours", code: "not_writer" },
        { memory_key: "standup_time", decided: false, status: "proposed", reason: "not dropped", code: "not_rejected" },
      ],
    });
    // The reads after the first, which each decision makes, list the same rows.
    vi.mocked(api.listProposals).mockResolvedValue({ proposals: [P, SECOND], total: 2 });
    await show([P, SECOND]);
    await pick("deploy_window", "standup_time");
    const dialog = await plan("Reject");
    await userEvent.click(within(dialog).getByRole("button", { name: "Reject 2 proposals" }));
    expect(await within(dialog).findByText("Rejected 0 of 2")).toBeInTheDocument();
    expect(item(dialog, "deploy_window")).toHaveTextContent(
      "Only its writer decides this here; an administrator decides the rest.",
    );
    expect(item(dialog, "standup_time")).toHaveTextContent("Not dropped, so there is nothing to bring back.");
    await userEvent.click(within(dialog).getAllByRole("button", { name: "Close" }).at(-1) as HTMLElement);
    await waitFor(() => expect(dialog).not.toBeInTheDocument());

    // A review's decision says the same.
    vi.mocked(api.decideProposals).mockResolvedValueOnce({
      decided: 0,
      results: [
        { memory_key: "deploy_window", decided: false, status: "proposed", reason: "not yours", code: "not_writer" },
      ],
    });
    await open();
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        "Not decided: Only its writer decides this here; an administrator decides the rest.",
        "info",
      ),
    );
  });

  it("a server a release behind lists every proposal: the switch goes off and says why", async () => {
    // Fails when a list that is not the caller's waiting memories shows under Mine.
    ownIs(true);
    listed = [P];
    vi.mocked(api.listProposals)
      .mockResolvedValueOnce({ proposals: [P], total: 1, ignored_args: ["mine"] })
      .mockResolvedValueOnce({ proposals: [P], total: 1 });
    render(<ProposalsPanel />);
    expect(
      await screen.findByText("Waiting for my review is not available on this deployment yet."),
    ).toBeInTheDocument();
    await screen.findAllByText(P.memory_key);
    expect(askedMine()).toEqual([true, false]);
    expect(mineSwitch()).not.toBeChecked();
    // Mine words no decision once the switch is off.
    const dialog = await open();
    expect(within(dialog).getByRole("button", { name: "Accept reviewed fact" })).toBeInTheDocument();
  });

  it("Load more reads the next page of Mine", async () => {
    // Fails when the next page is asked without the `mine` its cursor is bound to.
    signIn("writer");
    ownIs(true);
    const next = { ...CAPTURE, memory_id: "c2", memory_key: "lint_rule" };
    listed = [CAPTURE, next];
    vi.mocked(api.listProposals)
      .mockResolvedValueOnce({ proposals: [CAPTURE], total: 2, next_cursor: "c1" })
      .mockResolvedValueOnce({ proposals: [next], total: 1 });
    render(<ProposalsPanel />);
    await screen.findAllByText(CAPTURE.memory_key);
    await userEvent.click(screen.getByRole("button", { name: "Load more" }));
    await screen.findAllByText(next.memory_key);
    expect(vi.mocked(api.listProposals).mock.calls[1][1]).toMatchObject({ mine: true, cursor: "c1" });
  });
});

describe("an undecided proposal's labels", () => {
  // The server's legend for a page whose proposals carry both labels.
  const LEGEND =
    "undecided: put forward, never decided; said=assistant: said by the assistant, adopted by no user turn; lines marked undecided are not rules: ask the user before acting on one.";
  const rowOf = (key: string) => screen.getByRole("button", { name: key }).closest("tr") as HTMLElement;

  it("labels each undecided row and its review, and says once under the list what the labels mean", async () => {
    // Fails when a proposal nobody decided reads like any other, when said=assistant shows on
    // a row a user said or on a decided row, or when the legend is missing or repeated.
    const assistant: MemoryProposal = { ...P, stage: "undecided", said_by: "assistant" };
    const user: MemoryProposal = { ...SECOND, stage: "undecided", said_by: "user" };
    const decided: MemoryProposal = { ...THIRD, stage: "decided", said_by: "assistant" };
    listed = [assistant, user, decided];
    vi.mocked(api.listProposals).mockResolvedValueOnce({ proposals: listed, total: 3, legend: LEGEND });
    render(<ProposalsPanel />);
    await screen.findAllByText(P.memory_key);

    expect(within(rowOf(P.memory_key)).getByText("Undecided")).toBeInTheDocument();
    expect(within(rowOf(P.memory_key)).getByText("said=assistant")).toBeInTheDocument();
    expect(within(rowOf(SECOND.memory_key)).getByText("Undecided")).toBeInTheDocument();
    expect(within(rowOf(SECOND.memory_key)).queryByText("said=assistant")).toBeNull();
    expect(within(rowOf(THIRD.memory_key)).queryByText(/Undecided|said=assistant/)).toBeNull();
    expect(screen.getAllByText(LEGEND)).toHaveLength(1);
    expect(screen.getByRole("table", { name: "Proposals" })).not.toHaveTextContent(LEGEND);
    expect(await axeViolations(rowOf(P.memory_key))).toEqual([]);

    let dialog = await open();
    expect(within(fact(dialog, "Stage")).getByText("Undecided")).toBeInTheDocument();
    expect(within(fact(dialog, "Stage")).getByText("said=assistant")).toBeInTheDocument();
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(dialog).not.toBeInTheDocument());
    dialog = await open(THIRD.memory_key);
    expect(within(dialog).queryByText("Stage", { selector: "dt" })).toBeNull();
  });

  it("a page with no label, and a server a release behind, show no label and no legend", async () => {
    // Fails when a legend shows over rows that carry no label.
    await show([P, SECOND]);
    expect(screen.queryByText("Undecided")).toBeNull();
    expect(screen.queryByText(/never decided/)).toBeNull();
  });

  it("Load more joins the next page's legend to the list's, each part once", async () => {
    // Fails when a later page's legend replaces the one the rows above need, or repeats it.
    const first: MemoryProposal = { ...P, stage: "undecided", said_by: "user" };
    const later: MemoryProposal = { ...SECOND, stage: "undecided", said_by: "assistant" };
    const firstLegend =
      "undecided: put forward, never decided; lines marked undecided are not rules: ask the user before acting on one.";
    listed = [first, later];
    vi.mocked(api.listProposals)
      .mockResolvedValueOnce({ proposals: [first], total: 2, next_cursor: "c1", legend: firstLegend })
      .mockResolvedValueOnce({ proposals: [later], total: 1, legend: LEGEND });
    render(<ProposalsPanel />);
    expect(await screen.findByText(firstLegend)).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Load more" }));
    await screen.findAllByText(SECOND.memory_key);
    expect(
      screen.getByText(
        "undecided: put forward, never decided; lines marked undecided are not rules: ask the user before acting on one; said=assistant: said by the assistant, adopted by no user turn.",
      ),
    ).toBeInTheDocument();
  });
});
