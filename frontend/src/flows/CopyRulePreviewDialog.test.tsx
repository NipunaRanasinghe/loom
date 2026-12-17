import { act, cleanup, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ApiError, type MyNamespaceEntry } from "../api";
import {
  listCopyRules,
  runCopyRule,
  setCopyRule,
  type CopyRule,
  type CopyRuleRun,
  type CopyRuleRunRow,
} from "../api/copyRules";
import { heldBack, runSummary } from "../lib/copyRules";
import { resetNamespaceRoleCache } from "../lib/namespaceRole";
import { useStore } from "../lib/state";
import { CopyRulePreviewDialog } from "./CopyRulePreviewDialog";

// The copy rule preview: what it shows of a preview's answer, who may run the rule from it,
// what a run sends, and what it says when the server refuses, only previews, or the rule
// moved since the preview.

vi.mock("../api/copyRules", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/copyRules")>()),
  runCopyRule: vi.fn(),
  listCopyRules: vi.fn(),
  setCopyRule: vi.fn(),
}));
// The members dialog as a marker of the namespace it was opened for.
vi.mock("./MembersDialog", () => ({
  MembersDialog: ({ org, namespace }: { org: string; namespace: string }) => (
    <div data-testid="members">{`${org}/${namespace}`}</div>
  ),
}));

const OLGA = "olga@example.com";
const PAVEL = "pavel@example.com";

const RUNBOOKS: CopyRule = {
  rule_id: "runbooks",
  from_namespace: "ops",
  conditions: { key_prefix: "runbooks/" },
  enabled: true,
  revision: 3,
  owner: OLGA,
  created_at: "2026-03-04T10:00:00",
  updated_at: "2026-03-05T10:00:00",
  readable: true,
};

const row = (key: string, status: string, reason = "", over: Partial<CopyRuleRunRow> = {}): CopyRuleRunRow => ({
  memory_key: key,
  agent: "planner",
  session_id: "-",
  memory_id: `id-${key}`,
  content_sha256: "0123456789abcdef".repeat(4),
  status,
  reason,
  target_memory_id: "",
  ...over,
});

const PREVIEW: CopyRuleRun = {
  rule_id: "runbooks",
  revision: 3,
  from_namespace: "ops",
  conditions_sha256: "c".repeat(64),
  matched: 9,
  would_apply: 2,
  noop: 4,
  refused: 2,
  already_copied: 1,
  truncated: false,
  reasons: { deferred: 1, pending: 2, stopped_matching: 1, collision: 1, sensitive: 1 },
  rows: [
    row("runbooks/deploy", "would_apply"),
    row("runbooks/rollback", "would_apply"),
    row("runbooks/oncall", "noop", "pending"),
    row("runbooks/paging", "refused", "collision"),
    row("runbooks/keys", "refused", "sensitive", { content_sha256: "" }),
    row("runbooks/later", "refused", "later_code"),
  ],
  dry_run: true,
  applied: 0,
  failed: 0,
  pending: 24,
};

const RAN: CopyRuleRun = {
  ...PREVIEW,
  would_apply: 0,
  dry_run: false,
  applied: 2,
  failed: 1,
  noop: 4,
  refused: 1,
  reasons: { deferred: 1, pending: 3, collision: 1, overloaded: 1 },
  rows: [
    row("runbooks/deploy", "applied", "", { target_memory_id: "copy-1" }),
    row("runbooks/rollback", "failed", "overloaded"),
    row("runbooks/paging", "refused", "collision"),
  ],
};

const member = (role: MyNamespaceEntry["role"]): MyNamespaceEntry => ({
  namespace: "team",
  role,
  status: "active",
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});

/** Who is signed in, and their role on the namespace that keeps the rule. */
function seed(subject: string, role: MyNamespaceEntry["role"] = "writer") {
  act(() => {
    useStore.setState({
      authed: true,
      identity: { org: "acme", namespace: "team", agent: "loom-ui" },
      whoami: { authenticated: true, subject, org: "acme", roles: ["USER"], namespaces: ["team"] },
      myNamespaces: [member(role)],
      deniedNamespace: null,
      view: "copy-rules",
    });
  });
}

const onClose = vi.fn();
const onRule = vi.fn();

const open = (rule: CopyRule = RUNBOOKS) =>
  render(<CopyRulePreviewDialog rule={rule} onClose={onClose} onRule={onRule} />);

const dialog = () => screen.findByRole("dialog", { name: "Preview copy rule" });

const HEADS = ["Key", "Agent", "Revision", "Outcome"];
/** The cells of the row that lists `key`. Click UI repeats the column's header inside each
 *  cell for its phone layout; read past it. */
const cellsOf = (table: HTMLElement, key: string) =>
  within(within(table).getByText(key).closest("tr") as HTMLElement)
    .getAllByRole("cell")
    .map((c, i) => (c.textContent ?? "").replace(HEADS[i], ""));
/** The Run button, once the preview has answered. */
const runButton = () => screen.findByRole("button", { name: /^Propose/ });

describe("CopyRulePreviewDialog", () => {
  beforeEach(() => {
    resetNamespaceRoleCache();
    seed(OLGA);
    vi.mocked(runCopyRule).mockImplementation(async (_id, run) => (run.revision === undefined ? PREVIEW : RAN));
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [RUNBOOKS] });
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    useStore.setState({ whoami: null, myNamespaces: null });
  });

  // Fails when a count or a reason is missing, a zero line renders, or a row's outcome is
  // not worded.
  it("shows the counts, the reasons and the rows of a preview", async () => {
    open();
    const box = await dialog();
    expect(await within(box).findByText("2 memories would be proposed to team's reviewers.")).toBeInTheDocument();
    expect(within(box).getByText("1 is already in team.")).toBeInTheDocument();
    expect(
      within(box).getByText("1 waits: a rule holds at most 25 undecided proposals and 24 are undecided now."),
    ).toBeInTheDocument();
    expect(within(box).getByText("5 are held back.")).toBeInTheDocument();
    const reasons = within(box).getByRole("list", { name: "Why memories are held back" });
    expect(
      within(reasons)
        .getAllByRole("listitem")
        .map((li) => li.textContent),
    ).toEqual([
      "2Already proposed and undecided",
      "1No longer selected. Its copy stays.",
      "1The key is used here by another memory",
      "1Marked highly sensitive",
    ]);
    // The preview reads once, asks for at most 200 rows and says it writes nothing.
    expect(vi.mocked(runCopyRule)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(runCopyRule).mock.calls[0].slice(0, 2)).toEqual([
      expect.objectContaining({ org: "acme", namespace: "team" }),
      { ruleId: "runbooks", limit: 200 },
    ]);
    expect(vi.mocked(listCopyRules)).not.toHaveBeenCalled();
    const table = within(box).getByRole("table", { name: "Memories the rule selects" });
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((h) => h.textContent),
    ).toEqual(["Key", "Agent", "Revision", "Outcome"]);
    const cells = (key: string) => cellsOf(table, key);
    expect(cells("runbooks/deploy")).toEqual(["runbooks/deploy", "planner", "01234567", "Would be proposed"]);
    expect(cells("runbooks/oncall").at(-1)).toBe("Already proposed and undecided");
    expect(cells("runbooks/paging").at(-1)).toBe("The key is used here by another memory");
    // A code this dashboard does not know is never worded as one it does.
    expect(cells("runbooks/later").at(-1)).toBe("Held back for a reason this dashboard does not know");
    // Fewer rows than counted.
    expect(within(box).getByText("Showing the first 6 of 8.")).toBeInTheDocument();
    // The schedule's form belongs to the consent: a preview has none.
    expect(within(box).queryByRole("checkbox")).toBeNull();
    expect(within(box).queryByRole("group", { name: "Every" })).toBeNull();

    // A preview with nothing in it says so, and no line of zero.
    cleanup();
    vi.mocked(runCopyRule).mockResolvedValue({
      ...PREVIEW,
      matched: 0,
      would_apply: 0,
      noop: 0,
      refused: 0,
      already_copied: 0,
      reasons: {},
      rows: [],
      pending: 0,
    });
    open();
    const empty = await dialog();
    expect(await within(empty).findByText("Nothing new to propose.", { selector: "li" })).toBeInTheDocument();
    expect(within(empty).queryByText(/already in/)).toBeNull();
    expect(within(empty).queryByText(/wait/)).toBeNull();
    expect(within(empty).queryByText(/held back/)).toBeNull();
    expect(within(empty).queryByRole("table")).toBeNull();
    expect(within(empty).queryByText(/^Showing/)).toBeNull();
  });

  // Fails when either line is missing, or the members button opens another namespace.
  it("says who can read a proposal and who decides", async () => {
    const user = userEvent.setup();
    open();
    const box = await dialog();
    expect(
      await within(box).findByText("Everyone who can read team can read a proposal before it is decided."),
    ).toBeInTheDocument();
    expect(
      within(box).getByText(
        "An administrator of team accepts or rejects each one in the review queue: one other than the rule's owner where team requires independent review.",
      ),
    ).toBeInTheDocument();
    expect(screen.queryByTestId("members")).toBeNull();
    await user.click(within(box).getByRole("button", { name: "See who can read it" }));
    // The namespace that keeps the rule, where a proposal is written: never the source.
    expect(await screen.findByTestId("members")).toHaveTextContent(/^acme\/team$/);
  });

  // Fails when a blank hash renders as text.
  it("a highly sensitive row shows no revision", async () => {
    open();
    const table = await within(await dialog()).findByRole("table");
    expect(cellsOf(table, "runbooks/keys")).toEqual(["runbooks/keys", "planner", "", "Marked highly sensitive"]);
    // A row with its hash shows the first eight characters of it.
    expect(cellsOf(table, "runbooks/paging")[2]).toBe("01234567");
  });

  // Fails when a count the server withheld renders as 0, as "Nothing new to propose" or
  // as a held-back line, or when such an answer can be run.
  it("an answer with withheld counts shows no zero", async () => {
    const withheld: CopyRuleRun = {
      ...PREVIEW,
      source_counts: "withheld",
      matched: null,
      would_apply: null,
      noop: null,
      refused: null,
      already_copied: null,
      truncated: null,
      reasons: null,
      rows: [],
      pending: 3,
    };
    vi.mocked(runCopyRule).mockResolvedValue(withheld);
    open();
    const box = await dialog();
    // The summary and the reason the button is off both say it.
    expect(await within(box).findAllByText("Source counts withheld.")).not.toHaveLength(0);
    expect(within(box).queryByText(/Nothing new to propose/)).toBeNull();
    expect(within(box).queryByText(/held back/)).toBeNull();
    expect(within(box).queryByText(/\b0\b/)).toBeNull();
    const run = await runButton();
    expect(run).toHaveAccessibleName("Propose memories");
    expect(run).toHaveAttribute("aria-disabled", "true");
    expect(run).toHaveAccessibleDescription("Source counts withheld.");
    // The summary of a run that wrote says what it proposed and withholds the rest.
    expect(runSummary({ ...withheld, dry_run: false, applied: 2, failed: 1 })).toBe(
      "2 proposed. 1 could not be written. Source counts withheld.",
    );
    expect(heldBack(withheld)).toBeNull();
  });

  // Fails when a preview cut at the server's bound can be run, or does not say it is cut.
  it("a cut preview warns and keeps Run off", async () => {
    vi.mocked(runCopyRule).mockResolvedValue({ ...PREVIEW, matched: 1000, truncated: true });
    const user = userEvent.setup();
    open();
    const box = await dialog();
    expect(
      await within(box).findByText(
        "This rule selects more than 1,000 memories. The first 1,000 are counted and the rule cannot be run. Narrow what it selects.",
      ),
    ).toBeInTheDocument();
    const run = await runButton();
    expect(run).toHaveAttribute("aria-disabled", "true");
    expect(run).toHaveAccessibleDescription("Narrow the rule first.");
    await user.click(run);
    expect(vi.mocked(runCopyRule)).toHaveBeenCalledTimes(1);
  });

  // Fails when any of the four enables Run, or shows another reason than its own.
  it("Run is the owner's, on an enabled rule, with something to propose", async () => {
    const user = userEvent.setup();
    const cases: Array<[string, () => void, CopyRule, CopyRuleRun]> = [
      [`Only its owner, ${OLGA}, runs this rule.`, () => seed(PAVEL, "admin"), RUNBOOKS, PREVIEW],
      ["Enable the rule to run it.", () => seed(OLGA), { ...RUNBOOKS, enabled: false }, PREVIEW],
      ["Narrow the rule first.", () => seed(OLGA), RUNBOOKS, { ...PREVIEW, truncated: true }],
      ["Nothing new to propose.", () => seed(OLGA), RUNBOOKS, { ...PREVIEW, would_apply: 0 }],
    ];
    for (const [reason, who, rule, preview] of cases) {
      who();
      vi.mocked(runCopyRule).mockClear();
      vi.mocked(runCopyRule).mockResolvedValue(preview);
      open(rule);
      const run = await runButton();
      expect(run, reason).toHaveAttribute("aria-disabled", "true");
      expect(run, reason).toHaveAccessibleDescription(reason);
      await user.click(run);
      // Only the preview was asked for.
      expect(vi.mocked(runCopyRule), reason).toHaveBeenCalledTimes(1);
      cleanup();
    }
    // The owner, on the enabled rule, with two to propose: one primary button, by its count.
    seed(OLGA);
    vi.mocked(runCopyRule).mockResolvedValue(PREVIEW);
    open();
    const run = await screen.findByRole("button", { name: "Propose 2 memories" });
    expect(run).not.toHaveAttribute("aria-disabled");
  });

  // Fails when the run omits the revision, sends another than the preview answered, or
  // shows the preview's rows as the run's.
  it("Run sends the previewed revision", async () => {
    // The page's row is a revision behind the preview's answer: the answer's is sent.
    const user = userEvent.setup();
    open({ ...RUNBOOKS, revision: 2 });
    await user.click(await screen.findByRole("button", { name: "Propose 2 memories" }));
    await waitFor(() => expect(vi.mocked(runCopyRule)).toHaveBeenCalledTimes(2));
    expect(vi.mocked(runCopyRule).mock.calls[1].slice(0, 2)).toEqual([
      expect.objectContaining({ org: "acme", namespace: "team" }),
      { ruleId: "runbooks", limit: 200, revision: 3 },
    ]);
    const box = await dialog();
    // The run's own answer, announced, with its rows and who decides.
    const said = await within(box).findByText(
      "2 proposed. 1 could not be written. 4 were held back. 1 waits for room among undecided proposals.",
    );
    expect(said.closest('[role="status"]')).not.toBeNull();
    const table = within(box).getByRole("table");
    const outcome = (key: string) => cellsOf(table, key).at(-1);
    expect(outcome("runbooks/deploy")).toBe("Proposed");
    expect(outcome("runbooks/rollback")).toBe("Could not be written. Run again to retry.");
    expect(within(table).queryByText("runbooks/oncall")).toBeNull();
    expect(within(box).getByText(/accepts or rejects each one in the review queue/)).toBeInTheDocument();
    // The preview's lines and its Run left with it; a writer who is no admin gets no link.
    expect(within(box).queryByText(/would be proposed to/)).toBeNull();
    expect(screen.queryByRole("button", { name: /^Propose/ })).toBeNull();
    expect(within(box).queryByRole("link", { name: "Open the review queue" })).toBeNull();
    // A second run starts from a new preview.
    await user.click(within(box).getByRole("button", { name: "Preview again" }));
    expect(await screen.findByRole("button", { name: "Propose 2 memories" })).toBeInTheDocument();
  });

  // Fails when an administrator is not shown the way to the proposals a run wrote.
  it("an administrator gets the way to the review queue after a run", async () => {
    seed(OLGA, "admin");
    const user = userEvent.setup();
    open();
    await user.click(await screen.findByRole("button", { name: "Propose 2 memories" }));
    const link = await within(await dialog()).findByRole("link", { name: "Open the review queue" });
    expect(link.getAttribute("href")).toMatch(/\/admin\/review_queue\?.*tab=proposals/);
    await user.click(link);
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(useStore.getState().view).toBe("admin:review_queue");
  });

  // Fails when a 409 is shown as a failure with no way on, when Run stays on the stale
  // preview, or when the new preview keeps the rule's old state.
  it("a changed rule asks for a new preview", async () => {
    const paused = { ...RUNBOOKS, enabled: false, revision: 4 };
    vi.mocked(runCopyRule).mockImplementation(async (_id, run) => {
      if (run.revision === undefined) return PREVIEW;
      throw new ApiError({ status: 409, code: "PRECONDITION_FAILED", message: "the rule is paused" });
    });
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [paused] });
    const user = userEvent.setup();
    const { rerender } = open();
    await user.click(await screen.findByRole("button", { name: "Propose 2 memories" }));
    const box = await dialog();
    expect(await within(box).findByRole("alert")).toHaveTextContent(/^The rule changed since this preview\.$/);
    // The preview stays on screen, and its Run gives way to Preview again.
    expect(within(box).getByText("2 memories would be proposed to team's reviewers.")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /^Propose/ })).toBeNull();
    await user.click(within(box).getByRole("button", { name: "Preview again" }));
    // The rule is read again, by its name alone, and handed to the page.
    await waitFor(() => expect(onRule).toHaveBeenCalledWith(paused));
    expect(vi.mocked(listCopyRules).mock.calls[0]).toEqual([
      expect.objectContaining({ org: "acme", namespace: "team" }),
      expect.objectContaining({ ruleId: "runbooks" }),
    ]);
    rerender(<CopyRulePreviewDialog rule={paused} onClose={onClose} onRule={onRule} />);
    const run = await runButton();
    expect(run).toHaveAccessibleDescription("Enable the rule to run it.");
    expect(within(box).queryByRole("alert")).toBeNull();
  });

  // Fails when an answer that does not say it wrote is shown as a run.
  it("a server that only previews reports nothing proposed", async () => {
    // A build that only previews ignores the run's fields and answers a preview again,
    // with no word on whether it wrote.
    const { dry_run: _, applied: __, failed: ___, pending: ____, ...older } = PREVIEW;
    vi.mocked(runCopyRule).mockResolvedValue(older);
    const user = userEvent.setup();
    open();
    await user.click(await screen.findByRole("button", { name: "Propose 2 memories" }));
    const box = await dialog();
    expect(await within(box).findByRole("alert")).toHaveTextContent(
      "Nothing was proposed: this server only previews. Try again in a moment.",
    );
    expect(within(box).queryByText(/\d+ proposed\./)).toBeNull();
    expect(within(box).queryByText("Proposed")).toBeNull();
    // The preview stays, with its Run.
    expect(await screen.findByRole("button", { name: "Propose 2 memories" })).toBeInTheDocument();
    // So does an answer that says it previewed.
    vi.mocked(runCopyRule).mockResolvedValue(PREVIEW);
    await user.click(screen.getByRole("button", { name: "Propose 2 memories" }));
    await waitFor(() => expect(vi.mocked(runCopyRule)).toHaveBeenCalledTimes(3));
    expect(within(box).queryByText(/\d+ proposed\./)).toBeNull();
  });

  // Fails when a refused preview reads as an empty one, or offers Run.
  it("a caller who cannot read the source sees the refusal", async () => {
    vi.mocked(runCopyRule).mockRejectedValue(
      new ApiError({
        status: 403,
        code: "AUTH_INSUFFICIENT",
        message: "the caller cannot read acme/ops, the source of copy rule 'runbooks'",
      }),
    );
    open();
    const box = await dialog();
    expect(await within(box).findByRole("alert")).toHaveTextContent(/the caller cannot read acme\/ops/);
    expect(within(box).queryByText("Nothing new to propose.")).toBeNull();
    expect(within(box).queryByRole("table")).toBeNull();
    expect(screen.queryByRole("button", { name: /^Propose/ })).toBeNull();
    expect(within(box).queryByRole("button", { name: "See who can read it" })).toBeNull();
    // Preview again reads the preview once more.
    vi.mocked(runCopyRule).mockResolvedValue(PREVIEW);
    await userEvent.setup().click(within(box).getByRole("button", { name: "Preview again" }));
    expect(await screen.findByRole("button", { name: "Propose 2 memories" })).toBeInTheDocument();
  });

  // Fails when a run the server refused is shown as written, loses the preview, or says a
  // held claim or a rule grown too wide in other words than the dialog's own.
  it("a refused run keeps the preview and says why", async () => {
    const refusals: Array<[ApiError, RegExp, boolean]> = [
      [
        new ApiError({
          status: 503,
          code: "OVERLOADED",
          message: "another run of this copy rule is writing; retry shortly",
        }),
        /^Another run of this rule is in progress\. Try again in a moment\.$/,
        true,
      ],
      [
        new ApiError({
          status: 422,
          code: "VALIDATION_FAILED",
          message: "copy rule 'runbooks' selects more than 1000 memories: narrow its conditions",
          detail: { reason: "rule_too_wide" },
        }),
        /^This rule now selects more than 1,000 memories\. Narrow what it selects\.$/,
        false,
      ],
      [
        new ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "only its owner runs a copy rule" }),
        /only its owner runs a copy rule/,
        true,
      ],
    ];
    const user = userEvent.setup();
    for (const [error, words, runStays] of refusals) {
      vi.mocked(runCopyRule).mockImplementation(async (_id, run) => {
        if (run.revision === undefined) return PREVIEW;
        throw error;
      });
      open();
      await user.click(await screen.findByRole("button", { name: "Propose 2 memories" }));
      const box = await dialog();
      expect(await within(box).findByRole("alert"), error.serverMessage).toHaveTextContent(words);
      expect(within(box).getByText("2 memories would be proposed to team's reviewers.")).toBeInTheDocument();
      expect(within(box).queryByText(/\d+ proposed\./)).toBeNull();
      expect(screen.queryAllByRole("button", { name: /^Propose/ }).length > 0, error.serverMessage).toBe(runStays);
      cleanup();
    }
  });
});

// The consent mode: the same preview with the schedule's form under it. Its one primary
// button stores the interval the form holds for the revision previewed, and runs nothing.

const consent = (rule: CopyRule = RUNBOOKS) =>
  render(<CopyRulePreviewDialog rule={rule} consent onClose={onClose} onRule={onRule} />);

const scheduleButton = () => screen.findByRole("button", { name: "Save schedule" });

type User = ReturnType<typeof userEvent.setup>;

const UNIT = "Hours or days";
const RANGE = "Enter 1 hour to 30 days.";

/** The schedule form's controls, once the preview has answered. */
const scheduleBox = () => screen.findByRole("checkbox", { name: "Run on a schedule" });
const everyGroup = () => screen.findByRole("group", { name: "Every" });
const everyField = async () => within(await everyGroup()).getByRole("spinbutton", { name: "Every" });
const unitSelect = async () => within(await everyGroup()).getByLabelText(UNIT);

/** Pick `option` in the select labelled `label`. */
async function pick(user: User, label: string, option: string) {
  const select = await screen.findByLabelText(label);
  await waitFor(() => expect(select).toBeEnabled());
  await user.click(select);
  const options = (await screen.findAllByRole("dialog")).at(-1) as HTMLElement;
  await user.click(await within(options).findByText(option));
}

/** Replace what the interval's field holds with `typed`; "" empties it. */
async function typeEvery(user: User, typed: string) {
  const field = await everyField();
  await user.clear(field);
  if (typed !== "") await user.type(field, typed);
}

describe("CopyRulePreviewDialog: consent", () => {
  const SCHEDULED: CopyRule = {
    ...RUNBOOKS,
    schedule: { every_hours: 24, revision: 3, consented_at: "2026-03-06T09:00:00", live: true },
  };

  beforeEach(() => {
    resetNamespaceRoleCache();
    seed(OLGA);
    vi.mocked(runCopyRule).mockResolvedValue(PREVIEW);
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [RUNBOOKS] });
    vi.mocked(setCopyRule).mockResolvedValue({ rule: SCHEDULED, revised: false });
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    useStore.setState({ whoami: null, myNamespaces: null });
  });

  // Fails when the consent runs the rule, offers Run beside the schedule, sends another
  // revision than the preview answered or other conditions than the stored ones, can be
  // given before the preview answered, or opens on another interval than a day.
  it("in consent mode the button schedules and nothing is run", async () => {
    let answer: (preview: CopyRuleRun) => void = () => undefined;
    vi.mocked(runCopyRule).mockReturnValue(new Promise((resolve) => (answer = resolve)));
    const user = userEvent.setup();
    // The page's row is a revision behind the preview's answer: the answer's is sent.
    consent({ ...RUNBOOKS, revision: 2 });
    const box = await dialog();
    // While the preview loads the button is there, and off, and the form is not.
    expect(await scheduleButton()).toBeDisabled();
    expect(within(box).queryByRole("checkbox")).toBeNull();
    expect(within(box).queryByRole("group", { name: "Every" })).toBeNull();
    // A preview with nothing new can be scheduled: a schedule is for what matches later.
    await act(async () => answer({ ...PREVIEW, would_apply: 0 }));
    expect(await within(box).findByText("Nothing new to propose.", { selector: "li" })).toBeInTheDocument();
    // The form opens on a daily schedule.
    expect(await scheduleBox()).toBeChecked();
    expect(await everyField()).toHaveValue(1);
    expect(await unitSelect()).toHaveTextContent(/^days$/);
    const schedule = await scheduleButton();
    await waitFor(() => expect(schedule).toBeEnabled());
    expect(schedule).not.toHaveAttribute("aria-disabled");
    expect(screen.queryByRole("button", { name: /^Propose/ })).toBeNull();
    await user.click(schedule);
    await waitFor(() => expect(vi.mocked(setCopyRule)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(setCopyRule).mock.calls[0]).toEqual([
      expect.objectContaining({ org: "acme", namespace: "team" }),
      {
        rule_id: "runbooks",
        from_namespace: "ops",
        conditions: RUNBOOKS.conditions,
        enabled: true,
        schedule_hours: 24,
        schedule_revision: 3,
      },
    ]);
    // The stored conditions as they are: a changed body would be a new revision.
    expect(vi.mocked(setCopyRule).mock.calls[0][1].conditions).toBe(RUNBOOKS.conditions);
    // The stored rule goes to the page and the dialog closes. Only the preview was asked for.
    await waitFor(() => expect(onClose).toHaveBeenCalledTimes(1));
    expect(onRule).toHaveBeenCalledWith(SCHEDULED);
    expect(vi.mocked(runCopyRule)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(runCopyRule).mock.calls[0][1]).toEqual({ ruleId: "runbooks", limit: 200 });
  });

  // Fails when the interval typed is not the one sent, a number of days goes as hours, Enter
  // in the field saves, the consent names another revision than the previewed one, or the
  // form can be changed while its save is in flight.
  it("6 hours sends 6 and 3 days sends 72", async () => {
    let store: (saved: { rule: CopyRule; revised: boolean }) => void = () => undefined;
    vi.mocked(setCopyRule).mockReturnValue(new Promise((resolve) => (store = resolve)));
    const user = userEvent.setup();
    consent();
    await typeEvery(user, "6");
    await pick(user, UNIT, "hours");
    expect(await unitSelect()).toHaveTextContent(/^hours$/);
    // The dialog is no form: Enter in the field sends nothing.
    await user.type(await everyField(), "{Enter}");
    expect(vi.mocked(setCopyRule)).not.toHaveBeenCalled();
    await user.click(await scheduleButton());
    await waitFor(() => expect(vi.mocked(setCopyRule)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(setCopyRule).mock.calls[0][1]).toEqual({
      rule_id: "runbooks",
      from_namespace: "ops",
      conditions: RUNBOOKS.conditions,
      enabled: true,
      schedule_hours: 6,
      schedule_revision: 3,
    });
    // While the save is pending the form takes no change.
    expect(await scheduleBox()).toBeDisabled();
    expect(await everyField()).toBeDisabled();
    expect(await unitSelect()).toBeDisabled();
    await act(async () => store({ rule: SCHEDULED, revised: false }));
    await waitFor(() => expect(onClose).toHaveBeenCalledTimes(1));

    // Days are sent as hours.
    cleanup();
    vi.mocked(setCopyRule).mockClear();
    vi.mocked(setCopyRule).mockResolvedValue({ rule: SCHEDULED, revised: false });
    consent();
    await typeEvery(user, "3");
    await user.click(await scheduleButton());
    await waitFor(() => expect(vi.mocked(setCopyRule)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(setCopyRule).mock.calls[0][1]).toMatchObject({ schedule_hours: 72, schedule_revision: 3 });
  });

  // Fails when an interval the server refuses is sent or clamped into range, when the
  // message is not tied to the field, when a refused press leaves the focus on the button,
  // or when an empty field is called wrong before the first press.
  it("an interval out of range is said on the field and nothing is sent", async () => {
    const user = userEvent.setup();
    consent();
    const box = await dialog();
    await typeEvery(user, "31");
    const field = await everyField();
    expect(await within(box).findByText(RANGE)).toBeInTheDocument();
    expect(field).toHaveAttribute("aria-invalid", "true");
    expect(field).toHaveAccessibleDescription(RANGE);
    expect(await unitSelect()).toHaveAccessibleDescription(RANGE);
    await user.click(await scheduleButton());
    expect(vi.mocked(setCopyRule)).not.toHaveBeenCalled();
    expect(field).toHaveFocus();
    // The unit decides: 31 hours is in range.
    await pick(user, UNIT, "hours");
    await waitFor(() => expect(within(box).queryByText(RANGE)).toBeNull());
    expect(field).not.toHaveAttribute("aria-invalid");
    expect(await unitSelect()).not.toHaveAttribute("aria-describedby");
    await typeEvery(user, "721");
    expect(within(box).getByText(RANGE)).toBeInTheDocument();
    await typeEvery(user, "720");
    expect(within(box).queryByText(RANGE)).toBeNull();
    await typeEvery(user, "0");
    expect(within(box).getByText(RANGE)).toBeInTheDocument();
    expect(vi.mocked(setCopyRule)).not.toHaveBeenCalled();

    // An empty field is said from the first press on.
    cleanup();
    consent();
    const again = await dialog();
    await typeEvery(user, "");
    expect(within(again).queryByText(RANGE)).toBeNull();
    await user.click(await scheduleButton());
    expect(await within(again).findByText(RANGE)).toBeInTheDocument();
    expect(vi.mocked(setCopyRule)).not.toHaveBeenCalled();
    expect(await everyField()).toHaveFocus();
    expect(await everyField()).toHaveAccessibleDescription(RANGE);
    // Two draws of the dialog and a dozen typed keys, each a redraw of it.
  }, 15_000);

  // Fails when a schedule turned off in the form is sent with an interval or a revision
  // (the server refuses a revision sent with zero), or when a server that names the field
  // it ignored keeps the dialog open over a rule that holds no schedule.
  it("with the box off the save sends zero and no revision", async () => {
    vi.mocked(setCopyRule).mockResolvedValue({ rule: RUNBOOKS, revised: false });
    const user = userEvent.setup();
    consent();
    const box = await dialog();
    await user.click(await scheduleBox());
    expect(await scheduleBox()).not.toBeChecked();
    expect(within(box).queryByRole("group", { name: "Every" })).toBeNull();
    await user.click(await scheduleButton());
    await waitFor(() => expect(vi.mocked(setCopyRule)).toHaveBeenCalledTimes(1));
    const body = vi.mocked(setCopyRule).mock.calls[0][1];
    expect(body).toEqual({
      rule_id: "runbooks",
      from_namespace: "ops",
      conditions: RUNBOOKS.conditions,
      enabled: true,
      schedule_hours: 0,
    });
    expect(Object.keys(body)).not.toContain("schedule_revision");
    await waitFor(() => expect(onClose).toHaveBeenCalledTimes(1));
    expect(onRule).toHaveBeenCalledWith(RUNBOOKS);

    // What was typed returns with the box: an unread interval is kept, and not sent.
    cleanup();
    vi.clearAllMocks();
    vi.mocked(setCopyRule).mockResolvedValue({ rule: RUNBOOKS, revised: false, ignored_args: ["schedule_hours"] });
    consent();
    const second = await dialog();
    await typeEvery(user, "31");
    await user.click(await scheduleBox());
    expect(within(second).queryByText(RANGE)).toBeNull();
    await user.click(await scheduleBox());
    expect(await everyField()).toHaveValue(31);
    await user.click(await scheduleBox());
    // A server that stores no schedule holds none to turn off: the dialog closes, with no alert.
    await user.click(await scheduleButton());
    await waitFor(() => expect(onClose).toHaveBeenCalledTimes(1));
    expect(vi.mocked(setCopyRule).mock.calls[0][1]).toMatchObject({ schedule_hours: 0 });
    expect(within(second).queryByRole("alert")).toBeNull();
    expect(onRule).toHaveBeenCalledWith(RUNBOOKS);
  });

  // Fails when the form lives in a part of the dialog that leaves with the preview, so a
  // rule previewed again after a refusal is scheduled daily in place of what was typed.
  it("Preview again keeps the interval typed", async () => {
    vi.mocked(setCopyRule).mockRejectedValue(
      new ApiError({
        status: 409,
        code: "PRECONDITION_FAILED",
        message: "copy rule 'runbooks' is at revision 4: preview it and consent to that",
      }),
    );
    const user = userEvent.setup();
    consent();
    const box = await dialog();
    await typeEvery(user, "6");
    await pick(user, UNIT, "hours");
    await user.click(await scheduleButton());
    expect(await within(box).findByRole("alert")).toHaveTextContent(/is at revision 4/);
    // The form stays under the refused consent, and the way on is a new preview.
    expect(await everyField()).toHaveValue(6);
    expect(screen.queryByRole("button", { name: "Save schedule" })).toBeNull();
    vi.mocked(runCopyRule).mockResolvedValue({ ...PREVIEW, revision: 4 });
    vi.mocked(setCopyRule).mockResolvedValue({ rule: SCHEDULED, revised: false });
    await user.click(within(box).getByRole("button", { name: "Preview again" }));
    await waitFor(() => expect(vi.mocked(runCopyRule)).toHaveBeenCalledTimes(2));
    expect(await everyField()).toHaveValue(6);
    expect(await unitSelect()).toHaveTextContent(/^hours$/);
    expect(await scheduleBox()).toBeChecked();
    // The consent is to the new preview's revision, at the interval typed before it.
    await user.click(await scheduleButton());
    await waitFor(() => expect(vi.mocked(setCopyRule)).toHaveBeenCalledTimes(2));
    expect(vi.mocked(setCopyRule).mock.calls[1][1]).toMatchObject({ schedule_hours: 6, schedule_revision: 4 });
  });

  // Fails when a rule wider than a run covers, or a preview the server refused, can be
  // scheduled.
  it("the schedule button is disabled for a rule that selects too many", async () => {
    vi.mocked(runCopyRule).mockResolvedValue({ ...PREVIEW, matched: 1000, truncated: true });
    const user = userEvent.setup();
    consent();
    const box = await dialog();
    expect(await within(box).findByText(/^This rule selects more than 1,000 memories\./)).toBeInTheDocument();
    const schedule = await scheduleButton();
    expect(schedule).toHaveAttribute("aria-disabled", "true");
    expect(schedule).toHaveAccessibleDescription("Narrow the rule first.");
    await user.click(schedule);
    expect(vi.mocked(setCopyRule)).not.toHaveBeenCalled();
    cleanup();

    // A refused preview shows the server's reason; the button stays, off, beside Preview again.
    vi.mocked(runCopyRule).mockRejectedValue(
      new ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "the caller cannot read acme/ops" }),
    );
    consent();
    expect(await within(await dialog()).findByRole("alert")).toHaveTextContent(/the caller cannot read acme\/ops/);
    expect(await scheduleButton()).toBeDisabled();
    expect(screen.getByRole("button", { name: "Preview again" })).toBeInTheDocument();
    // No form under a preview that did not answer.
    expect(screen.queryByRole("checkbox")).toBeNull();
    expect(vi.mocked(setCopyRule)).not.toHaveBeenCalled();
  });
});
