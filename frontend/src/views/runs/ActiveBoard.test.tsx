import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ActiveRun, MyNamespaceEntry, RunActiveRequest, RunActiveResponse, RunGetResponse } from "../../api";
import { useStore } from "../../lib/state";
import { axeViolations } from "../../test/axe";
import { act, cleanup, render, screen, waitFor, within } from "../../test/rtl";
import {
  ActiveBoard,
  boardRequest,
  COMPARE_CAP,
  maintainersSee,
  NO_OTHER_TASK_RUN,
  noneOfYours,
  PICK_REPOSITORY,
  PR_NEEDS_NEWER,
  SELECT_TO_COMPARE,
} from "./ActiveBoard";
import { COMPARE_HIDDEN, COMPARE_TASK, READING_TASK } from "./BoardRow";

// The Active board lists every run of the namespaces the viewer reads with one run.active
// read: the viewer's own first by repository, other people's folded under them, the runs
// closed in the last hour at the end. Every filter is a field of that read.

vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return {
    ...actual,
    listMine: vi.fn(async () => []),
    isAuthDisabled: () => false,
    activeRuns: vi.fn(),
    getRun: vi.fn(),
  };
});
vi.mock("../../lib/questions", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../lib/questions")>();
  return { ...actual, openQuestion: vi.fn() };
});
vi.mock("../../components/Toast", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../components/Toast")>()),
  toast: vi.fn(),
}));
import { ApiError, activeRuns, getRun } from "../../api";
import { toast } from "../../components/Toast";
import { openQuestion } from "../../lib/questions";

const member = (namespace: string, role: MyNamespaceEntry["role"] = "writer"): MyNamespaceEntry => ({
  namespace,
  role,
  status: "active",
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
  kind: "memory",
});

const run = (over: Partial<ActiveRun> = {}): ActiveRun => ({
  run_id: "cc-1",
  namespace: "team",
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
  ...over,
});

const answer = (runs: ActiveRun[], over: Partial<RunActiveResponse> = {}): RunActiveResponse => ({
  runs,
  truncated: false,
  namespaces_read: ["team"],
  repos_read: [],
  presence_scope: "maintainers",
  generated_at: "2026-12-15T12:00:00Z",
  ignored_args: [],
  ...over,
});

const asked = (): RunActiveRequest[] => vi.mocked(activeRuns).mock.calls.map(([, req]) => req);

function seed(rows: MyNamespaceEntry[] | null = [member("team"), member("ops")], settled = true) {
  useStore.setState({
    authed: true,
    identity: { org: "dev", namespace: "team", agent: "loom-ui" },
    whoami: { authenticated: true, subject: "maya@example.com", org: "dev", roles: [], namespaces: [] },
    myNamespaces: rows,
    membershipSettled: settled,
  });
}

const onOpenRun = vi.fn();
const onShowHistory = vi.fn();
const show = () => render(<ActiveBoard onOpenRun={onOpenRun} onShowHistory={onShowHistory} />);

async function pick(label: string, value: string) {
  await userEvent.click(screen.getByRole("button", { name: label }));
  // Click UI's Select items carry no option role; they are addressed by value.
  await userEvent.click(document.querySelector<HTMLElement>(`[cui-select-item][data-value="${value}"]`)!);
}

describe("the Active board", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    localStorage.clear();
    seed();
  });
  afterEach(() => {
    cleanup();
    vi.useRealTimers();
    useStore.setState({ identity: null, whoami: null, myNamespaces: null, membershipSettled: false });
  });

  // Fails when the board reads one namespace at a time, or reads the same set again when the
  // selected namespace changes.
  it("asks run.active once for every namespace the viewer reads, and not again on a switch", async () => {
    vi.mocked(activeRuns).mockResolvedValue(answer([run()]));
    show();
    await screen.findByRole("button", { name: "rename the invoice total" });
    expect(activeRuns).toHaveBeenCalledTimes(1);
    expect(vi.mocked(activeRuns).mock.calls[0][0]).toBe("dev");
    expect(asked()[0]).toEqual({
      namespaces: ["ops", "team"],
      my_repos: true,
      with_intents: true,
      closed_within_seconds: 3600,
      limit: 200,
    });
    act(() => useStore.setState({ identity: { org: "dev", namespace: "ops", agent: "loom-ui" } }));
    await act(async () => {});
    expect(activeRuns).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("button", { name: "rename the invoice total" })).toBeInTheDocument();
  });

  // Fails when a surface reads before the membership list settles, or for a role-less user.
  it("sends nothing before the membership read settles, and nothing for a role-less user", async () => {
    seed(null, false);
    const page = show();
    expect(screen.getByRole("status", { name: "Loading active runs" })).toBeInTheDocument();
    expect(activeRuns).not.toHaveBeenCalled();
    page.unmount();
    seed([], true);
    show();
    expect(await screen.findByText("No namespace you read holds runs")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Connect an agent" })).toHaveAttribute("aria-disabled", "true");
    expect(activeRuns).not.toHaveBeenCalled();
  });

  // Fails when the viewer's runs are not first by repository, or other people's are open
  // while the viewer has runs of their own.
  it("puts the viewer's runs first by repository and folds other people's", async () => {
    vi.mocked(activeRuns).mockResolvedValue(
      answer([
        run(),
        run({ run_id: "cc-2", repo: "acme/web", repo_id: "1111111111", goal: "fix the web footer" }),
        run({ run_id: "cx-3", own: false, actor: "human:sam@example.com", goal: "split the parser" }),
      ]),
    );
    show();
    expect(await screen.findByRole("heading", { level: 2, name: "acme/api" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { level: 2, name: "acme/web" })).toBeInTheDocument();
    const fold = screen.getByRole("button", { name: "Other people on acme/api (1)" });
    expect(fold).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByRole("button", { name: "split the parser" })).toBeNull();
    await userEvent.click(fold);
    expect(fold).toHaveAttribute("aria-expanded", "true");
    expect(screen.getByRole("button", { name: "split the parser" })).toBeInTheDocument();
  });

  // Fails when a viewer with no run of their own sees a board that reads as empty.
  it("opens other people's runs when the viewer has none, and says so", async () => {
    vi.mocked(activeRuns).mockResolvedValue(
      answer([
        run({ own: false, actor: "human:sam@example.com" }),
        run({ run_id: "cx-2", own: false, actor: "human:ana@example.com", goal: "split the parser" }),
      ]),
    );
    show();
    expect(await screen.findByText(noneOfYours(2))).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Other people on acme/api (2)" })).toHaveAttribute(
      "aria-expanded",
      "true",
    );
    expect(screen.getByRole("button", { name: "split the parser" })).toBeInTheDocument();
  });

  // Fails when a run closed in the last hour sits among the open ones, or the fold of every
  // closed run is named after one way of closing.
  it("keeps the runs closed in the last hour in a folded Closed group", async () => {
    vi.mocked(activeRuns).mockResolvedValue(
      answer([
        run(),
        run({ run_id: "cc-9", state: "completed", goal: "ship the release notes" }),
        run({ run_id: "cc-8", state: "failed", goal: "bump the parser" }),
      ]),
    );
    show();
    const fold = await screen.findByRole("button", { name: "Closed (2)" });
    expect(fold).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByRole("button", { name: "ship the release notes" })).toBeNull();
  });

  // Fails when a row opens nothing, or the run of another namespace opens in the selected one.
  it("opens a row's run in its own namespace", async () => {
    const theirs = run({ namespace: "ops" });
    vi.mocked(activeRuns).mockResolvedValue(answer([theirs]));
    show();
    await userEvent.click(await screen.findByRole("button", { name: "rename the invoice total" }));
    expect(onOpenRun).toHaveBeenCalledWith("ops", "cc-1", theirs);
  });

  // Fails when a presence row offers a detail the server withholds, or Compare.
  it("a presence row says whose run it is and opens no detail", async () => {
    vi.mocked(activeRuns).mockResolvedValue(
      answer([
        run({ own: true }),
        run({
          run_id: "cx-7",
          own: false,
          presence_only: true,
          namespace: "platform",
          actor: "human:sam@example.com",
          client: "codex",
          branch: "feat/parser",
          goal: undefined,
          intents: { paths: 1, sample: ["src/parser.py"], overlaps: [] },
        }),
      ]),
    );
    show();
    await userEvent.click(await screen.findByRole("button", { name: "Other people on acme/api (1)" }));
    const open = screen.getByRole("button", { name: /codex run on feat\/parser/ });
    expect(screen.getByText("src/parser.py")).toBeInTheDocument();
    const box = screen.getByRole("checkbox", { name: "Compare run cx-7" });
    expect(box).toHaveAttribute("aria-disabled", "true");
    expect(box).toHaveAccessibleDescription(COMPARE_HIDDEN);
    await userEvent.click(box);
    expect(box).not.toBeChecked();
    await userEvent.hover(box);
    expect(await screen.findAllByText(COMPARE_HIDDEN)).not.toHaveLength(0);
    await userEvent.click(open);
    expect(await screen.findByText(/Details hidden: ask .* for read on platform/)).toBeInTheDocument();
    expect(onOpenRun).not.toHaveBeenCalled();
  });

  // Fails when a filter is applied to the rows read rather than sent to the server.
  it("sends each filter as a field of the read", async () => {
    vi.mocked(activeRuns).mockResolvedValue(
      answer([run(), run({ run_id: "cx-3", own: false, actor: "human:sam@example.com", client: "codex" })]),
    );
    show();
    await screen.findByRole("button", { name: "rename the invoice total" });
    await pick("Person", "me");
    await waitFor(() => expect(asked().at(-1)).toMatchObject({ mine: true }));
    await pick("Person", "human:sam@example.com");
    await waitFor(() => expect(asked().at(-1)).toMatchObject({ actors: ["human:sam@example.com"] }));
    expect(asked().at(-1)).not.toHaveProperty("mine");
    await pick("Client", "codex");
    await waitFor(() => expect(asked().at(-1)).toMatchObject({ clients: ["codex"] }));
    await pick("State", "stuck");
    await waitFor(() => expect(asked().at(-1)).toMatchObject({ states: ["stuck"] }));
    await pick("Repository", "0123456789");
    await waitFor(() => expect(asked().at(-1)).toMatchObject({ repos: ["0123456789"], my_repos: true }));
  });

  // Fails when a filter that matches no run reads as an empty board.
  it("says a filter found no run, and Clear filters reads every run again", async () => {
    vi.mocked(activeRuns).mockImplementation(async (_org, req) => answer(req.states ? [] : [run()]));
    show();
    await screen.findByRole("button", { name: "rename the invoice total" });
    await pick("State", "stuck");
    await userEvent.click(await screen.findByRole("button", { name: "Clear filters" }));
    await screen.findByRole("button", { name: "rename the invoice total" });
    expect(asked().at(-1)).not.toHaveProperty("states");
  });

  // Fails when a PR number is sent with no repository to find it in.
  it("asks for a repository before a PR number when more than one is in view", async () => {
    vi.mocked(activeRuns).mockResolvedValue(
      answer([run(), run({ run_id: "cc-2", repo: "acme/web", repo_id: "1111111111", goal: "fix the web footer" })]),
    );
    show();
    await screen.findByRole("button", { name: "rename the invoice total" });
    const field = screen.getByRole("textbox", { name: "Pull request" });
    expect(field).toHaveAttribute("aria-disabled", "true");
    expect(field).toHaveAccessibleDescription(PICK_REPOSITORY);
    await userEvent.type(field, "812");
    expect(field).toHaveValue("");
    await pick("Repository", "1111111111");
    expect(field).not.toHaveAttribute("aria-disabled");
    vi.mocked(activeRuns).mockResolvedValue(answer([run({ run_id: "cc-2", pr_numbers: [812] })]));
    await userEvent.type(field, "8a12");
    expect(field).toHaveValue("812");
    await waitFor(() =>
      expect(asked().at(-1)).toEqual({
        namespaces: ["ops", "team"],
        repos: ["1111111111"],
        pr_number: 812,
        closed_within_seconds: 2_592_000,
        limit: 200,
        with_intents: true,
      }),
    );
    expect(await screen.findByText("PR #812")).toBeInTheDocument();
  });

  // A run's PR opens its review brief by the run's repository, above the row's open button.
  it("opens a run's PR by its repository, without opening the run", async () => {
    const onOpenPr = vi.fn();
    vi.mocked(activeRuns).mockResolvedValue(answer([run({ pr_numbers: [812] })]));
    render(<ActiveBoard onOpenRun={onOpenRun} onShowHistory={onShowHistory} onOpenPr={onOpenPr} />);
    const link = await screen.findByRole("button", { name: "PR #812" });
    expect(link).toHaveClass("list-row-control");
    await userEvent.click(link);
    expect(onOpenPr).toHaveBeenCalledWith("acme/api", 812);
    expect(onOpenRun).not.toHaveBeenCalled();
  });

  // Fails when a server that ignores pr_number has its every run shown as the PR's.
  it("lists no run for a PR the server could not filter by", async () => {
    vi.mocked(activeRuns).mockImplementation(async (_org, req) =>
      answer([run()], req.pr_number ? { ignored_args: ["pr_number"] } : {}),
    );
    show();
    await screen.findByRole("button", { name: "rename the invoice total" });
    await userEvent.type(screen.getByRole("textbox", { name: "Pull request" }), "812");
    expect(await screen.findByText(PR_NEEDS_NEWER)).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "rename the invoice total" })).toBeNull();
  });

  // Fails when a server a release behind, which refuses a pull request's 30-day window,
  // leaves the last filter's runs on screen as the PR's.
  it("lists no run for a PR the server refuses to look up, and says it needs a newer server", async () => {
    vi.mocked(activeRuns).mockImplementation(async (_org, req) => {
      if (req.pr_number)
        throw new ApiError({
          status: 422,
          code: "VALIDATION_ERROR",
          message: "closed_within_seconds above 86400 needs task_id",
        });
      return answer([run()]);
    });
    vi.useFakeTimers({ shouldAdvanceTime: true });
    show();
    await screen.findByRole("button", { name: "rename the invoice total" });
    await userEvent.type(screen.getByRole("textbox", { name: "Pull request" }), "812");
    expect(await screen.findByText(PR_NEEDS_NEWER)).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "rename the invoice total" })).toBeNull();
    expect(screen.queryByText("1 run")).toBeNull();
    // It answers the same on every tick: the board stops asking.
    const sent = vi.mocked(activeRuns).mock.calls.length;
    await act(async () => {
      await vi.advanceTimersByTimeAsync(60_000);
    });
    expect(activeRuns).toHaveBeenCalledTimes(sent);
  });

  // Fails when a failed read for a new filter leaves the last filter's rows under it.
  it("shows the error for a filter whose read failed, never the rows of the one before", async () => {
    vi.mocked(activeRuns).mockImplementation(async (_org, req) => {
      if (req.states) throw new ApiError({ status: 500, code: "", message: "boom" });
      return answer([run()]);
    });
    show();
    await screen.findByRole("button", { name: "rename the invoice total" });
    await pick("State", "stuck");
    expect(await screen.findByRole("button", { name: "Retry" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "rename the invoice total" })).toBeNull();
    expect(screen.queryByText("1 run")).toBeNull();
    await pick("State", "*");
    await screen.findByRole("button", { name: "rename the invoice total" });
  });

  // Fails when a PR no readable run worked on reads as an empty fleet.
  it("says no readable run is linked to the PR", async () => {
    vi.mocked(activeRuns).mockImplementation(async (_org, req) => answer(req.pr_number ? [] : [run()]));
    show();
    await screen.findByRole("button", { name: "rename the invoice total" });
    await userEvent.type(screen.getByRole("textbox", { name: "Pull request" }), "812");
    expect(await screen.findByText(/No run you can read is linked/)).toBeInTheDocument();
  });

  // Fails when a server without the op shows an error rather than the way to the list, or is
  // asked again on every tick.
  it("sends a server without run.active to History, and asks it once", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    vi.mocked(activeRuns).mockRejectedValue(new ApiError({ status: 404, code: "", message: "" }));
    show();
    expect(await screen.findByText("Active runs need a newer server")).toBeInTheDocument();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(60_000);
    });
    expect(activeRuns).toHaveBeenCalledTimes(1);
    await userEvent.click(screen.getByRole("button", { name: "Show history" }));
    expect(onShowHistory).toHaveBeenCalledTimes(1);
  });

  // Fails when one poll that reached a replica a release behind stops the board's polling for
  // good while its rows stay on screen.
  it("keeps polling over its rows after one poll finds no run.active", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    vi.mocked(activeRuns)
      .mockResolvedValueOnce(answer([run()]))
      .mockRejectedValueOnce(new ApiError({ status: 404, code: "", message: "" }))
      .mockResolvedValue(answer([run({ goal: "rename the invoice amount" })]));
    show();
    await screen.findByRole("button", { name: "rename the invoice total" });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(15_000);
    });
    await waitFor(() => expect(activeRuns).toHaveBeenCalledTimes(2));
    expect(screen.getByRole("button", { name: "rename the invoice total" })).toBeInTheDocument();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(15_000);
    });
    expect(await screen.findByRole("button", { name: "rename the invoice amount" })).toBeInTheDocument();
    expect(activeRuns).toHaveBeenCalledTimes(3);
  });

  it("offers Retry on a failed read", async () => {
    vi.mocked(activeRuns).mockRejectedValueOnce(new ApiError({ status: 500, code: "", message: "boom" }));
    vi.mocked(activeRuns).mockResolvedValue(answer([run()]));
    show();
    await userEvent.click(await screen.findByRole("button", { name: "Retry" }));
    await screen.findByRole("button", { name: "rename the invoice total" });
  });

  // Fails when a poll swaps the error state for the skeleton and back: its Retry would be a
  // new node every tick, and the keyboard's focus would drop to the page.
  it("keeps the error state and its focused Retry while the board reads again", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const boom = new ApiError({ status: 500, code: "", message: "boom" });
    let fail: (e: unknown) => void = () => {};
    vi.mocked(activeRuns)
      .mockRejectedValueOnce(boom)
      .mockImplementation(
        () =>
          new Promise((_, reject) => {
            fail = reject;
          }),
      );
    show();
    const retry = await screen.findByRole("button", { name: "Retry" });
    act(() => retry.focus());
    await act(async () => {
      await vi.advanceTimersByTimeAsync(15_000);
    });
    await waitFor(() => expect(activeRuns).toHaveBeenCalledTimes(2));
    // The poll's read is out: the state stays, marked busy.
    expect(retry).toHaveFocus();
    expect(document.getElementById("runs-board")).toHaveAttribute("aria-busy", "true");
    await act(async () => fail(boom));
    expect(retry).toBeInTheDocument();
    expect(retry).toHaveFocus();
  });

  // Fails when a viewer is offered a connect that their role refuses.
  it("with no run offers a writer Connect and tells a viewer the role it needs", async () => {
    vi.mocked(activeRuns).mockResolvedValue(answer([]));
    const page = show();
    expect(await screen.findByText("No active runs")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Connect/ })).not.toHaveAttribute("aria-disabled");
    page.unmount();
    seed([member("team", "viewer")]);
    show();
    expect(await screen.findByText("No active runs")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Connect an agent" })).toHaveAttribute("aria-disabled", "true");
  });

  // Fails when the board says who maintains a repository from a count, or under another scope.
  it("says maintainers see runs outside the viewer's namespaces, for a repository the viewer only reads", async () => {
    const repos_read = [{ repo: "acme/api", repo_id: "0123456789", audience: "reader" as const, cause: "" }];
    vi.mocked(activeRuns).mockResolvedValue(answer([run()], { repos_read }));
    const page = show();
    expect(await screen.findByText(maintainersSee("acme/api"))).toBeInTheDocument();
    page.unmount();
    vi.mocked(activeRuns).mockResolvedValue(answer([run()], { repos_read, presence_scope: "readers" }));
    show();
    await screen.findByRole("button", { name: "rename the invoice total" });
    expect(screen.queryByText(maintainersSee("acme/api"))).toBeNull();
  });

  // Fails when the sentence shows only beside rows: a repository the viewer only reads, with no
  // run in view, would read as nobody else working there.
  it("says maintainers see runs outside the viewer's namespaces beside an empty or filtered board", async () => {
    const repos_read = [{ repo: "acme/api", repo_id: "0123456789", audience: "reader" as const, cause: "" }];
    vi.mocked(activeRuns).mockResolvedValue(answer([], { repos_read }));
    show();
    expect(await screen.findByText("No active runs")).toBeInTheDocument();
    expect(screen.getByText(maintainersSee("acme/api"))).toBeInTheDocument();
    await pick("Repository", "0123456789");
    expect(await screen.findByRole("button", { name: "Clear filters" })).toBeInTheDocument();
    expect(screen.getByText(maintainersSee("acme/api"))).toBeInTheDocument();
  });

  // Fails when the open questions invite the viewer to answer another person's, or open none.
  it("opens the oldest open question of the viewer's run, and only counts another's", async () => {
    vi.mocked(activeRuns).mockResolvedValue(
      answer([
        run({
          open_questions: 2,
          oldest_question: { question_id: "q-1", inbox: "questions-team", namespace: "team" },
        }),
        run({ run_id: "cx-2", own: false, actor: "human:sam@example.com", goal: "split the parser" }),
        run({
          run_id: "cx-3",
          own: false,
          actor: "human:sam@example.com",
          goal: "move the queue",
          open_questions: 1,
          oldest_question: { question_id: "q-9", inbox: "questions-ops", namespace: "ops" },
        }),
        run({ run_id: "cc-4", goal: "tidy the docs", open_questions: 3 }),
      ]),
    );
    show();
    await userEvent.click(await screen.findByRole("button", { name: "Answer 2 open questions" }));
    expect(openQuestion).toHaveBeenCalledWith("team", "questions-team", "q-1", "Runs");
    expect(screen.getByText("3 open questions")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Other people on acme/api (2)" }));
    expect(screen.getByRole("button", { name: "1 open question" })).toBeInTheDocument();
  });

  // Fails when several overlaps are not one control, or one overlap's sentence is not its name.
  it("names one overlap in its badge and lists several behind a button", async () => {
    const overlap = {
      kind: "same_path" as const,
      direction: "" as const,
      path: "src/billing.py",
      symbol: "",
      hidden: true,
      presence_only: false,
    };
    vi.mocked(activeRuns).mockResolvedValue(
      answer([
        run({ intents: { paths: 1, sample: [], overlaps: [overlap] } }),
        run({
          run_id: "cc-2",
          goal: "fix the footer",
          intents: { paths: 2, sample: [], overlaps: [overlap, { ...overlap, path: "src/tax.py" }] },
        }),
      ]),
    );
    show();
    expect(await screen.findByText("Overlap: src/billing.py with another run (details hidden)")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "2 overlaps" }));
    expect(await screen.findByText("Overlap: src/tax.py with another run (details hidden)")).toBeInTheDocument();
  });

  // Fails when Compare opens with one run, or a fifth run can be picked.
  it("compares two to four runs it can read", async () => {
    const runs = ["cc-1", "cc-2", "cc-3", "cc-4", "cc-5"].map((id, i) => run({ run_id: id, goal: `goal ${i}` }));
    vi.mocked(activeRuns).mockResolvedValue(answer(runs));
    vi.mocked(getRun).mockImplementation(
      async (_id, runId) => ({ found: true, run: { run_id: runId, status: "active" } }) as RunGetResponse,
    );
    show();
    await screen.findByRole("button", { name: "goal 0" });
    await userEvent.click(screen.getByRole("checkbox", { name: "Compare run cc-1" }));
    const compare = screen.getByRole("button", { name: "Compare" });
    expect(compare).toHaveAttribute("aria-disabled", "true");
    await userEvent.hover(compare);
    expect(await screen.findAllByText(SELECT_TO_COMPARE)).not.toHaveLength(0);
    for (const id of ["cc-2", "cc-3", "cc-4"])
      await userEvent.click(screen.getByRole("checkbox", { name: `Compare run ${id}` }));
    expect(screen.getByRole("status")).toHaveTextContent(COMPARE_CAP);
    expect(screen.getByRole("checkbox", { name: "Compare run cc-5" })).toBeDisabled();
    await userEvent.click(screen.getByRole("button", { name: "Compare" }));
    const dialog = await screen.findByRole("dialog", { name: "Compare runs" });
    await waitFor(() => expect(getRun).toHaveBeenCalledTimes(4));
    expect(vi.mocked(getRun).mock.calls.map(([id, runId]) => [id.namespace, runId])).toEqual([
      ["team", "cc-1"],
      ["team", "cc-2"],
      ["team", "cc-3"],
      ["team", "cc-4"],
    ]);
    expect(within(dialog).getByText(/^A: cc-1/)).toBeInTheDocument();
  });

  // Fails when a task's runs are compared beyond the cap without saying so.
  it("compares the four most recently active runs of a task, and says how many it holds", async () => {
    vi.mocked(activeRuns).mockImplementation(async (_org, req) =>
      req.task_id
        ? answer(
            [1, 2, 3, 4, 5, 6].map((n) =>
              run({ run_id: `t-${n}`, task_id: "T-1", last_activity_at: `2026-12-15T11:0${n}:00Z` }),
            ),
          )
        : answer([run({ task_id: "T-1" })]),
    );
    vi.mocked(getRun).mockImplementation(
      async (_id, runId) => ({ found: true, run: { run_id: runId, status: "active" } }) as RunGetResponse,
    );
    show();
    await userEvent.click(await screen.findByRole("button", { name: COMPARE_TASK }));
    const dialog = await screen.findByRole("dialog", { name: "Compare runs" });
    expect(within(dialog).getByText("Showing 4 of 6 runs of this task")).toBeInTheDocument();
    expect(asked().at(-1)).toEqual({
      namespaces: ["team", "ops"],
      task_id: "T-1",
      closed_within_seconds: 2_592_000,
      limit: 50,
    });
    expect(within(dialog).getByText(/^A: t-6/)).toBeInTheDocument();
  });

  // Fails when a second click reads the task again and opens Compare twice, or an answer that
  // lands after an org switch opens Compare over the new org's board.
  it("reads a task's runs once at a time, and drops an answer for the org left", async () => {
    let answerTask: (out: RunActiveResponse) => void = () => {};
    const taskRuns = answer([1, 2].map((n) => run({ run_id: `t-${n}`, task_id: "T-1" })));
    vi.mocked(activeRuns).mockImplementation((_org, req) =>
      req.task_id
        ? new Promise((resolve) => {
            answerTask = resolve;
          })
        : Promise.resolve(answer([run({ task_id: "T-1" })])),
    );
    vi.mocked(getRun).mockImplementation(
      async (_id, runId) => ({ found: true, run: { run_id: runId, status: "active" } }) as RunGetResponse,
    );
    show();
    await userEvent.click(await screen.findByRole("button", { name: COMPARE_TASK }));
    const reading = screen.getByRole("button", { name: READING_TASK });
    expect(reading).toHaveAttribute("aria-disabled", "true");
    await userEvent.click(reading);
    expect(asked().filter((r) => r.task_id)).toHaveLength(1);
    act(() => useStore.setState({ identity: { org: "acme", namespace: "team", agent: "loom-ui" } }));
    await act(async () => answerTask(taskRuns));
    expect(screen.queryByRole("dialog", { name: "Compare runs" })).toBeNull();
    expect(getRun).not.toHaveBeenCalled();
  });

  // Fails when Compare opens on the row's own run alone.
  it("says a task with no other run to read has nothing to compare", async () => {
    vi.mocked(activeRuns).mockResolvedValue(answer([run({ task_id: "T-1" })]));
    show();
    await userEvent.click(await screen.findByRole("button", { name: COMPARE_TASK }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith(NO_OTHER_TASK_RUN, "info"));
    expect(screen.queryByRole("dialog", { name: "Compare runs" })).toBeNull();
    expect(getRun).not.toHaveBeenCalled();
  });

  it("remembers the refresh choice", async () => {
    vi.mocked(activeRuns).mockResolvedValue(answer([run()]));
    show();
    await screen.findByRole("button", { name: "rename the invoice total" });
    await pick("Refresh", "0");
    expect(localStorage.getItem("loom_runs_refresh_v1")).toBe("0");
  });

  // Fails when the board reads again with the page hidden or paused, or never refreshes.
  it("reads again every 15 seconds while shown, and not once paused", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    vi.mocked(activeRuns).mockResolvedValue(answer([run()]));
    show();
    await screen.findByRole("button", { name: "rename the invoice total" });
    expect(activeRuns).toHaveBeenCalledTimes(1);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(15_000);
    });
    await waitFor(() => expect(activeRuns).toHaveBeenCalledTimes(2));
    cleanup();
    localStorage.setItem("loom_runs_refresh_v1", "0");
    vi.mocked(activeRuns).mockClear();
    show();
    await screen.findByRole("button", { name: "rename the invoice total" });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(60_000);
    });
    expect(activeRuns).toHaveBeenCalledTimes(1);
  });

  // Fails when a refresh remounts the rows: the focused row would lose its focus, and the
  // runs picked for Compare their check.
  it("keeps the focused row focused and the selection across a refresh", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    vi.mocked(activeRuns).mockImplementation(async () =>
      answer([run(), run({ run_id: "cc-2", goal: "fix the footer" })]),
    );
    show();
    const open = await screen.findByRole("button", { name: "rename the invoice total" });
    await userEvent.click(screen.getByRole("checkbox", { name: "Compare run cc-2" }));
    act(() => open.focus());
    await act(async () => {
      await vi.advanceTimersByTimeAsync(15_000);
    });
    await waitFor(() => expect(activeRuns).toHaveBeenCalledTimes(2));
    await waitFor(() => expect(screen.getByLabelText("Board filters").closest("[aria-busy]")).toBeNull());
    expect(open).toBeInTheDocument();
    expect(open).toHaveFocus();
    expect(screen.getByRole("checkbox", { name: "Compare run cc-2" })).toBeChecked();
  });

  it("says the board shows the first runs only when the server sent no more", async () => {
    vi.mocked(activeRuns).mockResolvedValue(answer([run()], { truncated: true }));
    show();
    expect(await screen.findByText("Showing the first 200 runs.")).toBeInTheDocument();
  });

  it("has no axe violations", async () => {
    vi.mocked(activeRuns).mockResolvedValue(
      answer([
        run({ open_questions: 1, oldest_question: { question_id: "q-1", inbox: "questions-team", namespace: "team" } }),
        run({ run_id: "cx-2", own: false, presence_only: true, actor: "human:sam@example.com", goal: undefined }),
      ]),
    );
    const { container } = show();
    await screen.findByRole("button", { name: "Answer the open question" });
    expect(await axeViolations(container)).toEqual([]);
  });
});

describe("boardRequest", () => {
  const none = { person: "", client: "", state: "" as const, repo: "", pr: "", prRepo: "", namespace: "" };

  it("asks for a PR only with a repository and a number the op takes", () => {
    expect(boardRequest(["team"], { ...none, pr: "812", prRepo: "" })).not.toHaveProperty("pr_number");
    expect(boardRequest(["team"], { ...none, pr: "0", prRepo: "r" })).not.toHaveProperty("pr_number");
    expect(boardRequest(["team"], { ...none, pr: "2147483648", prRepo: "r" })).not.toHaveProperty("pr_number");
    expect(boardRequest(["team"], { ...none, pr: "2147483647", prRepo: "r" })).toMatchObject({
      pr_number: 2_147_483_647,
      repos: ["r"],
    });
  });
});
