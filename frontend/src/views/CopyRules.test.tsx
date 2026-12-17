import { act, cleanup, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ApiError, listMine, type MyNamespaceEntry, type WhoAmI } from "../api";
import { listAuditLog, type AuditEntry } from "../api/auditLog";
import {
  deleteCopyRule,
  listCopyRules,
  runCopyRule,
  setCopyRule,
  type CopyRule,
  type CopyRuleLastRun,
  type CopyRuleRun,
} from "../api/copyRules";
import { ConfirmViewport } from "../components/ConfirmDialog";
import { ToastViewport } from "../components/Toast";
import { listTime } from "../lib/format";
import { resetNamespaceRoleCache } from "../lib/namespaceRole";
import { useStore } from "../lib/state";
import { axeViolations } from "../test/axe";
import { CopyRules } from "./CopyRules";

// The Copy rules page: a namespace's rules with what each selects in words, what the
// rule's owner, another writer, an admin and a viewer may each do with one, what the
// page says with no rule, on a refusal and on a server that does not serve copy rules, and
// the records of past previews and runs, read when their section is opened.

vi.mock("../api/copyRules", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/copyRules")>()),
  listCopyRules: vi.fn(),
  setCopyRule: vi.fn(),
  deleteCopyRule: vi.fn(),
  runCopyRule: vi.fn(),
}));
// Past runs reads the audit log: the read is the one the client's own function makes.
vi.mock("../api/auditLog", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/auditLog")>()),
  listAuditLog: vi.fn(),
}));
vi.mock("../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api")>()),
  listMine: vi.fn(async () => []),
}));

const ABSENT = "Copy rules are not available on this deployment yet.";
const DESCRIPTION =
  "A copy rule proposes memories from another namespace to this one's reviewers. It approves nothing and gives nobody access to the source. To limit what agents may write here, use a guardrail policy.";
const UNREADABLE = "This server cannot read what this rule selects.";
const OLGA = "olga@example.com";
const PAVEL = "pavel@example.com";

const person = (subject: string): WhoAmI => ({
  authenticated: true,
  subject,
  org: "acme",
  roles: ["USER"],
  namespaces: ["team"],
});

const member = (role: MyNamespaceEntry["role"]): MyNamespaceEntry => ({
  namespace: "team",
  role,
  status: "active",
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});

const RUNBOOKS: CopyRule = {
  rule_id: "runbooks",
  from_namespace: "ops",
  conditions: { key_prefix: "runbooks/", tags_all: ["reviewed", "public"], pinned: true },
  enabled: true,
  revision: 3,
  owner: OLGA,
  created_at: "2026-03-04T10:00:00",
  updated_at: "2026-03-05T10:00:00",
  readable: true,
};

const DECISIONS: CopyRule = {
  rule_id: "decisions",
  from_namespace: "platform",
  conditions: { memory_type: "decision", updated_within_days: 30 },
  enabled: false,
  revision: 1,
  owner: PAVEL,
  created_at: "2026-03-01T08:00:00",
  updated_at: "2026-03-01T08:00:00",
  readable: true,
};

/** A rule a later build saved with a condition this server does not know. */
const LATER: CopyRule = {
  rule_id: "later",
  from_namespace: "ops",
  conditions: { key_prefix: "runbooks/", read_by_at_least: 3 },
  enabled: true,
  revision: 2,
  owner: OLGA,
  created_at: "2026-03-06T08:00:00",
  updated_at: "2026-03-06T08:00:00",
  readable: false,
};

const absent = () => new ApiError({ status: 404, code: "NOT_FOUND", message: "no such operation" });
const refused = () =>
  new ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "another person owns this copy rule" });

/** Who is signed in, and their role on the namespace the page reads. */
function seed(subject: string, role: MyNamespaceEntry["role"]) {
  act(() => {
    useStore.setState({
      authed: true,
      identity: { org: "acme", namespace: "team", agent: "loom-ui" },
      whoami: person(subject),
      myNamespaces: [member(role)],
      deniedNamespace: null,
      view: "copy-rules",
    });
  });
}

const table = () => screen.findByRole("table", { name: "Copy rules" });
const rowOf = async (name: string) => {
  const row = (await within(await table()).findByText(name)).closest("tr");
  if (!row) throw new Error(`no row for ${name}`);
  return row;
};

/** The page in the main region, with the confirm dialog and the toasts App mounts beside it. */
const page = () =>
  render(
    <>
      <main id="main">
        <CopyRules />
      </main>
      <ConfirmViewport />
      <ToastViewport />
    </>,
  );

type User = ReturnType<typeof userEvent.setup>;

/** A rule's menu, open: its items by name. */
async function menuOf(user: User, rule: string) {
  await user.click(await screen.findByRole("button", { name: `Actions for ${rule}` }));
  return {
    revise: await screen.findByRole("menuitem", { name: "Revise…" }),
    remove: await screen.findByRole("menuitem", { name: "Delete…" }),
  };
}

describe("CopyRules", () => {
  beforeEach(() => {
    resetNamespaceRoleCache();
    seed(OLGA, "writer");
    vi.mocked(listMine).mockResolvedValue([]);
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [DECISIONS, RUNBOOKS] });
    vi.mocked(setCopyRule).mockImplementation(async (_id, body) => ({
      rule: { ...RUNBOOKS, ...body },
      revised: false,
    }));
    vi.mocked(deleteCopyRule).mockImplementation(async (_id, ruleId) => ({ rule_id: ruleId, deleted: true }));
    vi.mocked(listAuditLog).mockResolvedValue({ rows: [], next_cursor: null });
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    useStore.setState({ whoami: null, myNamespaces: null });
  });

  // Fails if a column is missing, a rule's conditions are not worded, or the page reads
  // the rules more than once.
  it("lists each rule with its source, owner, revision and what it selects", async () => {
    const { container } = page();
    const runbooks = await rowOf("runbooks");
    expect(vi.mocked(listCopyRules)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(listCopyRules).mock.calls[0][0]).toMatchObject({ org: "acme", namespace: "team" });
    expect(
      within(await table())
        .getAllByRole("columnheader")
        .map((h) => h.textContent),
    ).toEqual(["Rule", "From", "Selects", "Owner", "Revision", "Schedule", "Enabled", "Actions"]);
    expect(within(runbooks).getByText("ops")).toBeInTheDocument();
    expect(
      within(runbooks).getByText("key starts with runbooks/; has all of: reviewed, public; pinned"),
    ).toBeInTheDocument();
    expect(within(runbooks).getByText(OLGA).closest(".agent-badge")).not.toBeNull();
    expect(within(runbooks).getByText("3")).toBeInTheDocument();
    expect(within(runbooks).getByRole("switch", { name: "runbooks enabled" })).toBeChecked();

    const decisions = await rowOf("decisions");
    expect(within(decisions).getByText("platform")).toBeInTheDocument();
    expect(within(decisions).getByText("type decision; updated in the last 30 days")).toBeInTheDocument();
    expect(within(decisions).getByText(PAVEL)).toBeInTheDocument();
    expect(within(decisions).getByText("Paused")).toBeInTheDocument();
    // The description sits under the tabs, once, and the tab is the current one.
    expect(screen.getAllByText(DESCRIPTION)).toHaveLength(1);
    expect(screen.getByRole("tab", { name: "Copy rules" })).toHaveAttribute("aria-current", "page");
    expect(screen.getAllByRole("button", { name: "Add copy rule" })).toHaveLength(1);
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails if an empty answer renders a table or two primary buttons, if Past runs is not
  // offered or reads before it is opened, or if the first save leaves the focus on the
  // page's body.
  it("shows the empty state with Add", async () => {
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [] });
    vi.mocked(listMine).mockResolvedValue([{ ...member("viewer"), namespace: "ops" }]);
    const user = userEvent.setup();
    const { container } = page();
    expect(await screen.findByRole("heading", { name: "No copy rules" })).toBeInTheDocument();
    expect(screen.queryByRole("table")).toBeNull();
    expect(screen.getAllByText(DESCRIPTION)).toHaveLength(1);
    expect(screen.getAllByRole("button", { name: "Add copy rule" })).toHaveLength(1);
    // The records of a deleted rule outlive it, so Past runs is offered with no rule listed.
    const past = screen.getByRole("button", { name: "Past runs" });
    expect(past).toHaveAttribute("aria-expanded", "false");
    expect(vi.mocked(listAuditLog)).not.toHaveBeenCalled();
    await user.click(past);
    await waitFor(() => expect(vi.mocked(listAuditLog)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(listAuditLog).mock.calls[0][0]).toEqual({ org: "acme", namespace: "team" });
    expect(await screen.findByText("No previews or runs in the last 90 days.")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Add copy rule" }));
    const dialog = await screen.findByRole("dialog", { name: "Add copy rule" });
    expect(await axeViolations(container)).toEqual([]);

    // The first save draws the table in the empty state's place. The button that opened
    // the dialog leaves with the empty state, so the page's heading takes the focus.
    await user.type(within(dialog).getByLabelText("Name"), "runbooks");
    const source = within(dialog).getByLabelText("From");
    await waitFor(() => expect(source).toBeEnabled());
    await user.click(source);
    const options = (await screen.findAllByRole("dialog")).at(-1) as HTMLElement;
    await user.click(await within(options).findByText("ops"));
    await user.click(within(dialog).getByRole("checkbox", { name: "Pinned only" }));
    await user.click(within(dialog).getByRole("button", { name: "Add copy rule" }));
    await rowOf("runbooks");
    await waitFor(() => expect(screen.getByRole("heading", { level: 1 })).toHaveFocus());
    expect(screen.getAllByRole("button", { name: "Add copy rule" })).toHaveLength(1);
  });

  // Fails if the unknown-operation answer renders as an error, or offers Retry or Add.
  it("a server without copy rules says so", async () => {
    vi.mocked(listCopyRules).mockRejectedValue(absent());
    page();
    expect(await screen.findByText(ABSENT)).toBeInTheDocument();
    expect(screen.queryByRole("alert")).toBeNull();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Add copy rule" })).toBeNull();
    expect(screen.queryByText(DESCRIPTION)).toBeNull();
  });

  // Fails if a refusal reads as an empty list or as the absent state, or Retry reads nothing.
  it("words a refused read, and Retry reads again", async () => {
    vi.mocked(listCopyRules).mockRejectedValueOnce(
      new ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "this token is narrowed below team" }),
    );
    page();
    const alert = await screen.findByRole("alert");
    expect(within(alert).getByText("Couldn't load copy rules")).toBeInTheDocument();
    expect(within(alert).getByText(/this token is narrowed below team/)).toBeInTheDocument();
    expect(screen.queryByText("No copy rules")).toBeNull();
    expect(screen.queryByRole("button", { name: "Add copy rule" })).toBeNull();
    await userEvent.setup().click(within(alert).getByRole("button", { name: "Retry" }));
    await rowOf("runbooks");
    expect(vi.mocked(listCopyRules)).toHaveBeenCalledTimes(2);
  });

  // Fails if another writer can toggle or revise a rule they do not own.
  it("only the owner gets the switch and Revise", async () => {
    const user = userEvent.setup();
    page();
    // Olga owns runbooks: its switch, and Revise opens the dialog.
    expect(within(await rowOf("runbooks")).getByRole("switch", { name: "runbooks enabled" })).toBeInTheDocument();
    // Pavel owns decisions: Olga, a writer too, reads its state and cannot revise it.
    const decisions = await rowOf("decisions");
    expect(within(decisions).queryByRole("switch")).toBeNull();
    expect(within(decisions).getByText("Paused")).toBeInTheDocument();
    const { revise } = await menuOf(user, "decisions");
    expect(revise).toHaveAttribute("aria-disabled", "true");
    expect(revise).toHaveAccessibleDescription(`Only its owner, ${PAVEL}, changes this rule.`);
    await user.click(revise);
    expect(screen.queryByRole("dialog", { name: "Revise copy rule" })).toBeNull();
    await user.keyboard("{Escape}");

    const own = await menuOf(user, "runbooks");
    expect(own.revise).not.toHaveAttribute("aria-disabled");
    await user.click(own.revise);
    expect(await screen.findByRole("dialog", { name: "Revise copy rule" })).toBeInTheDocument();
    expect(vi.mocked(setCopyRule)).not.toHaveBeenCalled();
  });

  // Fails if a writer can delete another person's rule, or an admin cannot.
  it("an administrator deletes another person's rule and a writer cannot", async () => {
    const user = userEvent.setup();
    page();
    const asWriter = await menuOf(user, "decisions");
    expect(asWriter.remove).toHaveAttribute("aria-disabled", "true");
    expect(asWriter.remove).toHaveAccessibleDescription(
      `Only its owner, ${PAVEL}, or an admin of team deletes this rule.`,
    );
    await user.click(asWriter.remove);
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(vi.mocked(deleteCopyRule)).not.toHaveBeenCalled();
    await user.keyboard("{Escape}");

    seed(OLGA, "admin");
    const asAdmin = await menuOf(user, "decisions");
    expect(asAdmin.remove).not.toHaveAttribute("aria-disabled");
    // An admin still does not revise or switch another person's rule.
    expect(asAdmin.revise).toHaveAttribute("aria-disabled", "true");
    await user.click(asAdmin.remove);
    const confirm = await screen.findByRole("dialog", { name: "Delete copy rule decisions?" });
    expect(within(confirm).getByText("Memories it already copied stay.")).toBeInTheDocument();
    await user.click(within(confirm).getByRole("button", { name: "Delete" }));
    await waitFor(() => expect(vi.mocked(deleteCopyRule)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(deleteCopyRule).mock.calls[0]).toEqual([
      expect.objectContaining({ org: "acme", namespace: "team" }),
      "decisions",
    ]);
    // The row leaves the table, and nothing is read again for it.
    await waitFor(() => expect(within(screen.getByRole("table")).queryByText("decisions")).toBeNull());
    expect(await rowOf("runbooks")).toBeInTheDocument();
    expect(vi.mocked(listCopyRules)).toHaveBeenCalledTimes(1);
  });

  // Fails if a viewer is offered a write, or Add disappears without its reason.
  it("a viewer sees the rules and Add is unavailable with its reason", async () => {
    seed(OLGA, "viewer");
    const user = userEvent.setup();
    page();
    const runbooks = await rowOf("runbooks");
    expect(within(runbooks).getByText("key starts with runbooks/; has all of: reviewed, public; pinned")).toBeVisible();
    // Even the rule's owner reads its state while a viewer.
    expect(within(runbooks).queryByRole("switch")).toBeNull();
    expect(within(runbooks).getByText("On")).toBeInTheDocument();
    const needs = "Needs writer on team. An admin of it can grant that.";
    const add = screen.getByRole("button", { name: "Add copy rule" });
    expect(add).toHaveAttribute("aria-disabled", "true");
    expect(add).toHaveAccessibleDescription(needs);
    await user.click(add);
    expect(screen.queryByRole("dialog")).toBeNull();
    const { revise, remove } = await menuOf(user, "runbooks");
    expect(revise).toHaveAttribute("aria-disabled", "true");
    expect(remove).toHaveAttribute("aria-disabled", "true");
    expect(revise).toHaveAccessibleDescription(needs);
  });

  // Fails if a toggle changes the body: the conditions would differ and the revision move.
  it("a toggle sends the stored conditions unchanged", async () => {
    const user = userEvent.setup();
    page();
    const toggle = within(await rowOf("runbooks")).getByRole("switch", { name: "runbooks enabled" });
    await user.click(toggle);
    await waitFor(() => expect(vi.mocked(setCopyRule)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(setCopyRule).mock.calls[0]).toEqual([
      expect.objectContaining({ org: "acme", namespace: "team" }),
      { rule_id: "runbooks", from_namespace: "ops", conditions: RUNBOOKS.conditions, enabled: false },
    ]);
    // The same object the list answered: no key added, dropped or reordered.
    expect(vi.mocked(setCopyRule).mock.calls[0][1].conditions).toBe(RUNBOOKS.conditions);
    await waitFor(() => expect(screen.getByRole("switch", { name: "runbooks enabled" })).not.toBeChecked());
    // The row shows the server's answer, whose revision did not move.
    expect(within(await rowOf("runbooks")).getByText("3")).toBeInTheDocument();
    expect(vi.mocked(listCopyRules)).toHaveBeenCalledTimes(1);
  });

  // Fails if a refused toggle leaves the switch where the press put it, or says nothing.
  it("a refused toggle restores the switch and words the reason", async () => {
    vi.mocked(setCopyRule).mockRejectedValue(refused());
    const user = userEvent.setup();
    page();
    await user.click(within(await rowOf("runbooks")).getByRole("switch", { name: "runbooks enabled" }));
    expect(await screen.findByText(/Couldn't pause runbooks/)).toBeInTheDocument();
    expect(screen.getByText(/another person owns this copy rule/)).toBeInTheDocument();
    await waitFor(() => expect(screen.getByRole("switch", { name: "runbooks enabled" })).toBeChecked());
  });

  // Fails if an unreadable rule is hidden, worded as the conditions the dashboard does
  // know, or can be switched or revised.
  it("an unreadable rule is listed and cannot be revised", async () => {
    // One the server marks, and one it reads whose condition this dashboard does not know.
    const unknown: CopyRule = { ...LATER, rule_id: "newer", readable: true };
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [LATER, unknown] });
    const user = userEvent.setup();
    page();
    for (const name of ["later", "newer"]) {
      const row = await rowOf(name);
      expect(within(row).getByText(UNREADABLE)).toBeInTheDocument();
      expect(within(row).queryByText(/key starts with/)).toBeNull();
      // Its owner reads its state, and cannot save over it.
      expect(within(row).queryByRole("switch")).toBeNull();
      expect(within(row).getByText("On")).toBeInTheDocument();
      const { revise, remove } = await menuOf(user, name);
      expect(revise).toHaveAttribute("aria-disabled", "true");
      expect(revise).toHaveAccessibleDescription(UNREADABLE);
      // Its owner can still delete it.
      expect(remove).not.toHaveAttribute("aria-disabled");
      await user.click(revise);
      expect(screen.queryByRole("dialog")).toBeNull();
      await user.keyboard("{Escape}");
    }
    expect(vi.mocked(setCopyRule)).not.toHaveBeenCalled();
  });

  // Fails if the page does not know the served-to condition: the rule would read as one
  // this server cannot read, and its owner would lose its switch and Revise.
  it("a rule with served_to reads in words and keeps its switch", async () => {
    const served: CopyRule = {
      ...RUNBOOKS,
      rule_id: "used",
      conditions: { pinned: true, served_to: { readers: 3, within_days: 30 } },
    };
    const once: CopyRule = {
      ...served,
      rule_id: "once",
      conditions: { pinned: true, served_to: { readers: 1, within_days: 1 } },
    };
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [served, once] });
    const user = userEvent.setup();
    page();
    const row = await rowOf("used");
    expect(within(row).getByText("pinned; served to at least 3 readers in 30 days")).toBeInTheDocument();
    expect(within(row).queryByText(UNREADABLE)).toBeNull();
    expect(within(row).getByRole("switch", { name: "used enabled" })).toBeChecked();
    expect(within(await rowOf("once")).getByText("pinned; served to at least 1 reader in 1 day")).toBeInTheDocument();
    // Revise opens with the two numbers the rule holds.
    const { revise } = await menuOf(user, "used");
    expect(revise).not.toHaveAttribute("aria-disabled");
    await user.click(revise);
    const dialog = await screen.findByRole("dialog", { name: "Revise copy rule" });
    expect(within(dialog).getByLabelText("Served to at least (readers)")).toHaveValue(3);
    expect(within(dialog).getByLabelText("in the last (days)")).toHaveValue(30);
  });

  // Fails if a writer who does not own a rule cannot preview it, if the preview opens for
  // another rule, or if a viewer is offered a preview the server refuses.
  it("a writer previews any rule and a viewer sees why not", async () => {
    vi.mocked(runCopyRule).mockResolvedValue({
      rule_id: "decisions",
      revision: 1,
      from_namespace: "platform",
      conditions_sha256: "c".repeat(64),
      matched: 0,
      would_apply: 0,
      noop: 0,
      refused: 0,
      already_copied: 0,
      truncated: false,
      reasons: {},
      rows: [],
      dry_run: true,
      applied: 0,
      failed: 0,
      pending: 0,
    });
    const user = userEvent.setup();
    page();
    // Pavel's rule: Olga, a writer, previews it and cannot run it.
    await user.click(await screen.findByRole("button", { name: "Actions for decisions" }));
    const preview = await screen.findByRole("menuitem", { name: "Preview…" });
    expect(preview).not.toHaveAttribute("aria-disabled");
    await user.click(preview);
    const dialog = await screen.findByRole("dialog", { name: "Preview copy rule" });
    expect(await within(dialog).findByText("Nothing new to propose.", { selector: "li" })).toBeInTheDocument();
    expect(vi.mocked(runCopyRule).mock.calls[0].slice(0, 2)).toEqual([
      expect.objectContaining({ org: "acme", namespace: "team" }),
      { ruleId: "decisions", limit: 200 },
    ]);
    expect(await screen.findByRole("button", { name: "Propose memories" })).toHaveAccessibleDescription(
      `Only its owner, ${PAVEL}, runs this rule.`,
    );
    // The footer's Close, after the dialog's own in its header.
    await user.click(within(dialog).getAllByRole("button", { name: "Close" })[1]);
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    // The page's load and the preview read nothing of the past runs.
    expect(vi.mocked(listAuditLog)).not.toHaveBeenCalled();

    seed(OLGA, "viewer");
    await user.click(await screen.findByRole("button", { name: "Actions for runbooks" }));
    const asViewer = await screen.findByRole("menuitem", { name: "Preview…" });
    expect(asViewer).toHaveAttribute("aria-disabled", "true");
    expect(asViewer).toHaveAccessibleDescription("Needs writer on team. An admin of it can grant that.");
    await user.click(asViewer);
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(vi.mocked(runCopyRule)).toHaveBeenCalledTimes(1);
  });
});

// The Schedule column: the owner's switch and its consent in the preview, what every viewer
// reads of a rule's schedule, its last unattended run and its due time, and what the page
// says when the deployment makes no scheduled run.

const DAILY = { every_hours: 24, revision: 3, consented_at: "2026-03-05T10:00:00", live: true };
/** Times around now: the page words a time by its distance from the clock. */
const AGO = () => new Date(Date.now() - 2.5 * 3_600_000).toISOString();
const AHEAD = () => new Date(Date.now() + 3 * 86_400_000).toISOString();

/** Olga's rule, scheduled daily and never run. */
const scheduledRule = (over: Partial<CopyRule> = {}): CopyRule => ({
  ...RUNBOOKS,
  schedule: DAILY,
  last_run: null,
  next_due: AHEAD(),
  ...over,
});

const lastRun = (over: Partial<CopyRuleLastRun> = {}): CopyRuleLastRun => ({
  revision: 3,
  trigger: "schedule",
  started_at: AGO(),
  finished_at: AGO(),
  outcome: "ran",
  reason: "",
  applied: 3,
  failed: 0,
  pending: 7,
  ...over,
});

const PREVIEW: CopyRuleRun = {
  rule_id: "runbooks",
  revision: 3,
  from_namespace: "ops",
  conditions_sha256: "c".repeat(64),
  matched: 2,
  would_apply: 2,
  noop: 0,
  refused: 0,
  already_copied: 0,
  truncated: false,
  reasons: {},
  rows: [],
  dry_run: true,
  applied: 0,
  failed: 0,
  pending: 0,
};

const scheduleSwitch = async (name = "runbooks") =>
  within(await rowOf(name)).getByRole("switch", { name: `Run on a schedule: ${name}` });

/** The lines of a rule's Schedule cell, each without the absolute time a screen reader is
 *  told beside the relative one. */
const scheduleLines = async (name = "runbooks") =>
  [
    ...within(await rowOf(name))
      .getAllByRole("cell")[5]
      .querySelectorAll("p"),
  ].map((p) => (p.textContent ?? "").replace(/ \([^)]*UTC\)/, ""));

const HINT = "Runs propose; an administrator accepts";

describe("CopyRules: schedule", () => {
  beforeEach(() => {
    resetNamespaceRoleCache();
    seed(OLGA, "writer");
    vi.mocked(listMine).mockResolvedValue([]);
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [DECISIONS, RUNBOOKS], unattended_runs_enabled: true });
    vi.mocked(runCopyRule).mockResolvedValue(PREVIEW);
    vi.mocked(setCopyRule).mockImplementation(async (_id, body) => ({
      rule: { ...RUNBOOKS, enabled: body.enabled, schedule: body.schedule_hours ? DAILY : null },
      revised: false,
    }));
    vi.mocked(listAuditLog).mockResolvedValue({ rows: [], next_cursor: null });
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    useStore.setState({ whoami: null, myNamespaces: null });
  });

  // Fails when the switch saves without the preview, runs the rule, sends another revision
  // than the preview answered, or leaves the row unscheduled after the save.
  it("turning the switch on saves the schedule with the revision previewed", async () => {
    // The preview answers a revision ahead of the row: the answer's is consented to.
    vi.mocked(runCopyRule).mockResolvedValue({ ...PREVIEW, revision: 4 });
    const user = userEvent.setup();
    const { container } = page();
    const toggle = await scheduleSwitch();
    expect(toggle).not.toBeChecked();
    expect(toggle).toHaveAccessibleDescription(HINT);
    expect(await scheduleLines()).toEqual([HINT]);
    expect(await axeViolations(container)).toEqual([]);
    await user.click(toggle);
    // Nothing is saved before the owner has seen the preview.
    const dialog = await screen.findByRole("dialog", { name: "Preview copy rule" });
    expect(await within(dialog).findByText("2 memories would be proposed to team's reviewers.")).toBeInTheDocument();
    expect(vi.mocked(setCopyRule)).not.toHaveBeenCalled();
    expect(within(dialog).queryByRole("button", { name: /^Propose/ })).toBeNull();
    await user.click(within(dialog).getByRole("button", { name: "Save schedule" }));
    await waitFor(() => expect(vi.mocked(setCopyRule)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(setCopyRule).mock.calls[0]).toEqual([
      expect.objectContaining({ org: "acme", namespace: "team" }),
      {
        rule_id: "runbooks",
        from_namespace: "ops",
        conditions: RUNBOOKS.conditions,
        enabled: true,
        schedule_hours: 24,
        schedule_revision: 4,
      },
    ]);
    // The dialog closes on the stored rule, and no run was sent: one preview, no revision.
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    await waitFor(async () => expect(await scheduleSwitch()).toBeChecked());
    // The switch does not say the interval: the row does, over the hint.
    expect((await scheduleLines()).slice(0, 2)).toEqual(["Runs daily", HINT]);
    expect(await scheduleSwitch()).toHaveAccessibleDescription(`Runs daily ${HINT}`);
    expect(vi.mocked(runCopyRule)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(runCopyRule).mock.calls[0][1]).toEqual({ ruleId: "runbooks", limit: 200 });
    expect(vi.mocked(listCopyRules)).toHaveBeenCalledTimes(1);
  });

  // Fails when turning the schedule off asks for a preview, names a revision, sends
  // anything but zero, or leaves the switch off after a save the server refused.
  it("turning it off sends zero", async () => {
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [scheduledRule({ last_run: lastRun() })] });
    const user = userEvent.setup();
    page();
    const toggle = await scheduleSwitch();
    expect(toggle).toBeChecked();
    await user.click(toggle);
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
    expect(body.conditions).toBe(RUNBOOKS.conditions);
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(vi.mocked(runCopyRule)).not.toHaveBeenCalled();
    await waitFor(async () => expect(await scheduleSwitch()).not.toBeChecked());
    // The save's answer carries no last run: the row keeps the one it listed, with no due time.
    expect(await scheduleLines()).toEqual([HINT, `Last run ${listTime(AGO())}: proposed 3`, "Undecided: 7"]);

    // A refused save puts the row back and says why.
    cleanup();
    vi.mocked(setCopyRule).mockRejectedValue(refused());
    page();
    await user.click(await scheduleSwitch());
    expect(await screen.findByText(/Couldn't turn off the schedule of runbooks/)).toBeInTheDocument();
    expect(screen.getByText(/another person owns this copy rule/)).toBeInTheDocument();
    await waitFor(async () => expect(await scheduleSwitch()).toBeChecked());
  });

  // Fails when a pause or a resume names a schedule: the server keeps the stored one, with
  // its consent, only for a save that leaves it out.
  it("the Enabled switch sends no schedule", async () => {
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [scheduledRule()] });
    const user = userEvent.setup();
    page();
    await user.click(within(await rowOf("runbooks")).getByRole("switch", { name: "runbooks enabled" }));
    await waitFor(() => expect(vi.mocked(setCopyRule)).toHaveBeenCalledTimes(1));
    expect(Object.keys(vi.mocked(setCopyRule).mock.calls[0][1]).sort()).toEqual([
      "conditions",
      "enabled",
      "from_namespace",
      "rule_id",
    ]);
    expect(vi.mocked(setCopyRule).mock.calls[0][1].enabled).toBe(false);
  });

  // Fails when a paused rule's schedule can be switched, reads as running, shows a due
  // time, or loses its last run line.
  it("a scheduled, paused rule reads Runs daily; paused and its switch is disabled", async () => {
    const paused = scheduledRule({
      enabled: false,
      schedule: { ...DAILY, live: false },
      last_run: lastRun(),
      next_due: null,
    });
    const idle: CopyRule = { ...RUNBOOKS, rule_id: "idle", enabled: false };
    const hourly = { ...paused, rule_id: "hourly", owner: PAVEL, schedule: { ...DAILY, every_hours: 6, live: false } };
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [hourly, idle, paused] });
    const { container } = page();
    const toggle = await scheduleSwitch();
    expect(toggle).toBeChecked();
    expect(toggle).toBeDisabled();
    expect(toggle).toHaveAccessibleDescription(`Runs daily; paused ${HINT}`);
    expect(await scheduleLines()).toEqual([
      "Runs daily; paused",
      HINT,
      `Last run ${listTime(AGO())}: proposed 3`,
      "Undecided: 7",
    ]);
    // A paused rule with no schedule says what its owner does first.
    const off = await scheduleSwitch("idle");
    expect(off).not.toBeChecked();
    expect(off).toBeDisabled();
    expect(await scheduleLines("idle")).toEqual(["Enable the rule to schedule it.", HINT]);
    // Another person's paused rule reads the same in words.
    expect((await scheduleLines("hourly"))[0]).toBe("Runs every 6 hours; paused");
    expect(vi.mocked(setCopyRule)).not.toHaveBeenCalled();
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails when a scheduled rule that never ran shows a last run, or hides when it is due.
  it("a rule never run reads Not run yet with its due time", async () => {
    const due = AHEAD();
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [scheduledRule({ next_due: due })] });
    page();
    expect(await scheduleLines()).toEqual(["Runs daily", HINT, `Not run yet; due ${listTime(due)}`]);
    const time = within(await rowOf("runbooks"))
      .getAllByRole("cell")[5]
      .querySelector("time");
    expect(time).toHaveAttribute("datetime", due);
    // An answer that names no switch of the deployment reads as one that makes the runs.
    expect(screen.queryByText(/Scheduled runs are turned off/)).toBeNull();
  });

  // Fails when a due time that has passed is printed as a time ago.
  it("a due time in the past reads due now", async () => {
    const ran = scheduledRule({ rule_id: "ran", last_run: lastRun(), next_due: AGO() });
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [ran, scheduledRule({ next_due: AGO() })] });
    page();
    expect(await scheduleLines()).toEqual(["Runs daily", HINT, "Not run yet; due now"]);
    expect(await scheduleLines("ran")).toEqual([
      "Runs daily",
      HINT,
      `Last run ${listTime(AGO())}: proposed 3`,
      "Undecided: 7",
      "Next run: due now",
    ]);
  });

  // Fails when an interval other than a day reads as daily or as no schedule, a whole
  // number of days reads in hours, or its switch reads as off.
  it("an interval reads in hours or days under the switch", async () => {
    const six = scheduledRule({ schedule: { ...DAILY, every_hours: 6 } });
    const three = scheduledRule({ rule_id: "three-days", schedule: { ...DAILY, every_hours: 72 } });
    const one = scheduledRule({ rule_id: "hourly", owner: PAVEL, schedule: { ...DAILY, every_hours: 1 } });
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [one, six, three] });
    page();
    const toggle = await scheduleSwitch();
    expect(toggle).toBeChecked();
    expect(toggle).toHaveAccessibleDescription(`Runs every 6 hours ${HINT}`);
    expect((await scheduleLines()).slice(0, 2)).toEqual(["Runs every 6 hours", HINT]);
    expect(await scheduleSwitch("three-days")).toBeChecked();
    expect((await scheduleLines("three-days")).slice(0, 2)).toEqual(["Runs every 3 days", HINT]);
    expect((await scheduleLines("hourly"))[0]).toBe("Runs every hour");
  });

  // Fails when a run that waited for room reads as one that stopped, or hides the count.
  it("shows Waiting: 25 proposals undecided", async () => {
    const due = AHEAD();
    const waiting = lastRun({ outcome: "waiting", reason: "deferred", applied: 0, pending: 25 });
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [scheduledRule({ last_run: waiting, next_due: due })] });
    page();
    expect(await scheduleLines()).toEqual([
      "Runs daily",
      HINT,
      `Last run ${listTime(AGO())}: proposed 0`,
      "Undecided: 25",
      "Waiting: 25 proposals undecided. Decide some and the next run proposes more.",
      `Next run ${listTime(due)}`,
    ]);
  });

  // Fails when the last run's proposals, its failed writes or the undecided are missing.
  it("a last run that proposed shows the count and the undecided", async () => {
    const due = AHEAD();
    vi.mocked(listCopyRules).mockResolvedValue({
      rules: [scheduledRule({ last_run: lastRun({ applied: 3, failed: 1 }), next_due: due })],
    });
    const { container } = page();
    expect(await scheduleLines()).toEqual([
      "Runs daily",
      HINT,
      `Last run ${listTime(AGO())}: proposed 3, 1 could not be written`,
      "Undecided: 7",
      `Next run ${listTime(due)}`,
    ]);
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails when anyone but the owner can switch a schedule, or cannot read it.
  it("a person who is not the owner sees the schedule and no switch", async () => {
    const due = AHEAD();
    vi.mocked(listCopyRules).mockResolvedValue({
      rules: [DECISIONS, scheduledRule({ last_run: lastRun(), next_due: due })],
    });
    seed(PAVEL, "admin");
    page();
    const runbooks = await rowOf("runbooks");
    expect(within(runbooks).queryByRole("switch")).toBeNull();
    // In words, with what the last run did and when the next is due, and no owner's hint.
    expect(await scheduleLines()).toEqual([
      "Runs daily",
      `Last run ${listTime(AGO())}: proposed 3`,
      "Undecided: 7",
      `Next run ${listTime(due)}`,
    ]);
    // Pavel's own rule, paused and with no schedule, has his switch.
    expect(await scheduleSwitch("decisions")).not.toBeChecked();
    // A viewer who owns the rule reads it too.
    cleanup();
    seed(OLGA, "viewer");
    page();
    expect(within(await rowOf("runbooks")).queryByRole("switch")).toBeNull();
    expect((await scheduleLines())[0]).toBe("Runs daily");
    // A rule this server cannot read shows its schedule as text, to its owner too.
    cleanup();
    seed(OLGA, "writer");
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [{ ...LATER, schedule: DAILY }, RUNBOOKS] });
    page();
    expect(within(await rowOf("later")).queryByRole("switch")).toBeNull();
    expect(await scheduleLines("later")).toEqual(["Runs daily", "Not run yet"]);
    expect(await scheduleLines()).toEqual([HINT]);
  });

  // Fails when a reason the server withheld is guessed from the outcome, or a stopped run
  // prints counts it never made.
  it("a last run with no reason says who can read it", async () => {
    const stopped = scheduledRule({ last_run: lastRun({ outcome: "refused", reason: null, applied: 0, pending: 0 }) });
    const known = scheduledRule({
      rule_id: "known",
      last_run: lastRun({ outcome: "refused", reason: "owner_lost_access", applied: 0, pending: 0 }),
    });
    const later = scheduledRule({
      rule_id: "newer",
      last_run: lastRun({ outcome: "refused", reason: "later_code", applied: 0, pending: 0 }),
    });
    const failed = scheduledRule({
      rule_id: "failed",
      last_run: lastRun({ outcome: "failed", reason: "error", applied: 0, pending: 0 }),
    });
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [failed, known, later, stopped] });
    seed(PAVEL, "viewer");
    page();
    const said = async (name: string) => (await scheduleLines(name)).slice(1, 3);
    expect(await said("runbooks")).toEqual([
      `Last run ${listTime(AGO())}`,
      "Stopped. The reason is shown to the rule's owner and to readers of the source.",
    ]);
    expect((await said("known"))[1]).toBe("Stopped: the owner no longer reads the source or writes here by a grant.");
    expect((await said("newer"))[1]).toBe("Stopped for a reason this dashboard does not know (later_code).");
    expect((await said("failed"))[1]).toBe("Failed. It is tried again within the hour.");
    expect(within(await table()).queryByText(/Undecided/)).toBeNull();
  });

  // Fails when a save a replica of the earlier build answered reads as a stored schedule.
  it("a server that ignores the schedule leaves the switch off and says so", async () => {
    vi.mocked(setCopyRule).mockResolvedValue({
      rule: RUNBOOKS,
      revised: false,
      ignored_args: ["schedule_hours", "schedule_revision"],
    });
    const user = userEvent.setup();
    page();
    await user.click(await scheduleSwitch());
    const dialog = await screen.findByRole("dialog", { name: "Preview copy rule" });
    await user.click(await within(dialog).findByRole("button", { name: "Save schedule" }));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      /^Nothing was scheduled: this server does not store schedules yet\. Try again in a moment\.$/,
    );
    // The dialog stays, with its button, so the owner can try again.
    expect(within(dialog).getByRole("button", { name: "Save schedule" })).toBeEnabled();
    await user.click(within(dialog).getAllByRole("button", { name: "Close" })[1]);
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(await scheduleSwitch()).not.toBeChecked();
    // A rule a server lists without a schedule reads as not scheduled.
    seed(PAVEL, "viewer");
    expect(await scheduleLines()).toEqual(["Not scheduled"]);
  });

  // Fails when a consent the server refused reads as stored, or is said in other words
  // than the server's.
  it("a refused save leaves the switch off and shows the server's reason", async () => {
    const refusals: Array<[number, string, string, Record<string, unknown>?]> = [
      [
        403,
        "AUTH_INSUFFICIENT",
        "a scheduled run reads with its owner's grants: olga@example.com needs a viewer grant",
        { reason: "owner_lost_access" },
      ],
      [422, "VALIDATION_FAILED", "a scheduled run never reads a restricted namespace", { reason: "restricted" }],
      [503, "OVERLOADED", "the owner's access could not be checked", { reason: "unverified" }],
      [409, "PRECONDITION_FAILED", "copy rule 'runbooks' is at revision 5: preview it and consent to that"],
      // No preview changes whether the deployment requires sign-in.
      [409, "PRECONDITION_FAILED", "a schedule needs a deployment that requires sign-in", { reason: "unverified" }],
    ];
    const user = userEvent.setup();
    for (const [status, code, message, detail] of refusals) {
      const again = status === 409 && detail?.reason !== "unverified";
      vi.mocked(setCopyRule).mockRejectedValue(new ApiError({ status, code, message, detail }));
      page();
      await user.click(await scheduleSwitch());
      const dialog = await screen.findByRole("dialog", { name: "Preview copy rule" });
      await user.click(await within(dialog).findByRole("button", { name: "Save schedule" }));
      expect(await within(dialog).findByRole("alert"), message).toHaveTextContent(message);
      // The preview stays on screen. A rule that changed is previewed again before a consent.
      expect(within(dialog).getByText("2 memories would be proposed to team's reviewers.")).toBeInTheDocument();
      expect(within(dialog).queryByRole("button", { name: "Save schedule" }) === null, message).toBe(again);
      expect(within(dialog).queryByRole("button", { name: "Preview again" }) !== null, message).toBe(again);
      await user.click(within(dialog).getAllByRole("button", { name: "Close" })[1]);
      await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
      expect(await scheduleSwitch(), message).not.toBeChecked();
      cleanup();
    }
    // Five draws of the page, each with the consent and its form opened over it.
  }, 15_000);

  // Fails when a deployment that makes no scheduled run prints a due time, hides that it
  // makes none, or stops taking a consent.
  it("scheduled runs turned off shows the banner and no due time", async () => {
    const ran = scheduledRule({ rule_id: "ran", last_run: lastRun(), next_due: AHEAD() });
    vi.mocked(listCopyRules).mockResolvedValue({
      rules: [DECISIONS, ran, scheduledRule(), { ...RUNBOOKS, rule_id: "plain" }],
      unattended_runs_enabled: false,
    });
    const user = userEvent.setup();
    const { container } = page();
    const banner = await screen.findByText("Scheduled runs are turned off on this deployment. Schedules are kept.");
    expect(banner.closest('[role="status"]')).not.toBeNull();
    // Above the rules.
    expect(banner.compareDocumentPosition(await table()) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(await scheduleLines()).toEqual(["Runs daily", HINT, "Not run yet"]);
    expect(await scheduleLines("ran")).toEqual([
      "Runs daily",
      HINT,
      `Last run ${listTime(AGO())}: proposed 3`,
      "Undecided: 7",
    ]);
    expect(await axeViolations(container)).toEqual([]);
    // The switch still takes a consent, which takes effect when runs are turned on.
    const toggle = await scheduleSwitch("plain");
    expect(toggle).toBeEnabled();
    await user.click(toggle);
    const dialog = await screen.findByRole("dialog", { name: "Preview copy rule" });
    await user.click(await within(dialog).findByRole("button", { name: "Save schedule" }));
    await waitFor(() => expect(vi.mocked(setCopyRule)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(setCopyRule).mock.calls[0][1]).toMatchObject({ rule_id: "plain", schedule_hours: 24 });
  });
});

// Past runs: the records the namespace's previews and runs left, under the rules.

const record = (ts: string, actor: string, subject: unknown): AuditEntry => ({
  ts,
  event_type: "memory.copy_rule.run",
  actor,
  subject: typeof subject === "string" ? subject : JSON.stringify(subject),
  request_id: `req-${ts}`,
});

const SUBJECT = {
  rule_id: "runbooks",
  revision: 3,
  conditions_sha256: "c".repeat(64),
  from_namespace: "ops",
  dry_run: true,
  matched: 9,
  would_apply: 4,
  applied: 0,
  failed: 0,
  noop: 3,
  refused: 2,
  already_copied: 0,
  pending: 1,
  truncated: false,
  reasons: { deferred: 1, pending: 2, collision: 2 },
};

const PAST_HEADS = ["When", "Rule and revision", "By", "Kind", "Proposed", "Held back", "Failed"];

/** The Past runs table's rows, each as its cells' text without the header Click UI repeats
 *  in a cell for its phone layout, and without the time, which moves with the clock. */
const pastRows = async () =>
  within(await screen.findByRole("table", { name: "Past runs" }))
    .getAllByRole("row")
    .slice(1)
    .map((r) =>
      within(r)
        .getAllByRole("cell")
        .map((c, i) => (c.textContent ?? "").replace(PAST_HEADS[i], ""))
        .slice(1),
    );

const openPast = async (user: User) => {
  const toggle = await screen.findByRole("button", { name: "Past runs" });
  expect(toggle).toHaveAttribute("aria-expanded", "false");
  await user.click(toggle);
  return toggle;
};

describe("CopyRules: past runs", () => {
  beforeEach(() => {
    resetNamespaceRoleCache();
    seed(OLGA, "viewer");
    vi.mocked(listMine).mockResolvedValue([]);
    vi.mocked(listCopyRules).mockResolvedValue({ rules: [DECISIONS, RUNBOOKS] });
    vi.mocked(listAuditLog).mockResolvedValue({ rows: [], next_cursor: null });
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    useStore.setState({ whoami: null, myNamespaces: null });
  });

  // Fails when the page's load makes the read, or the read is not the namespace's run
  // records of the last 90 days, 50 a page.
  it("Past runs reads only when opened", async () => {
    const user = userEvent.setup();
    const { container } = page();
    await rowOf("runbooks");
    expect(vi.mocked(listCopyRules)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(listAuditLog)).not.toHaveBeenCalled();
    const before = Date.now();
    const toggle = await openPast(user);
    await waitFor(() => expect(vi.mocked(listAuditLog)).toHaveBeenCalledTimes(1));
    expect(toggle).toHaveAttribute("aria-expanded", "true");
    const [scope, asked] = vi.mocked(listAuditLog).mock.calls[0];
    expect(scope).toEqual({ org: "acme", namespace: "team" });
    expect(asked).toMatchObject({
      event_type: "memory.copy_rule.run",
      limit: 50,
      fields: ["ts", "actor", "subject", "request_id"],
    });
    expect(asked?.cursor).toBeUndefined();
    const days = (before - new Date(asked?.since ?? "").getTime()) / 86_400_000;
    expect(days).toBeGreaterThan(89.99);
    expect(days).toBeLessThan(90.01);
    // The rules are not read again, and the open section passes axe.
    expect(vi.mocked(listCopyRules)).toHaveBeenCalledTimes(1);
    expect(await screen.findByText("No previews or runs in the last 90 days.")).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);
    // Closing drops the records, and each opening reads.
    await user.click(toggle);
    expect(screen.queryByText("No previews or runs in the last 90 days.")).toBeNull();
    await user.click(toggle);
    await waitFor(() => expect(vi.mocked(listAuditLog)).toHaveBeenCalledTimes(2));
  });

  // Fails when a withheld count reads as 0 or as a blank cell, or when the cells that
  // record a write into this namespace are lost with the source's counts.
  it("Past runs prints withheld in the Proposed and Held back cells of a withheld preview", async () => {
    const scoped = {
      rule_id: "runbooks",
      revision: 3,
      conditions_sha256: "c".repeat(64),
      from_namespace: "ops",
      pending: 1,
      source_counts: "withheld",
    };
    vi.mocked(listAuditLog).mockResolvedValueOnce({
      rows: [
        record("2026-03-05T12:00:00", PAVEL, { ...scoped, dry_run: true, applied: 0, failed: 0 }),
        record("2026-03-05T11:00:00", OLGA, { ...scoped, dry_run: false, applied: 4, failed: 1, applied_rows: [] }),
      ],
      next_cursor: null,
    });
    const user = userEvent.setup();
    const { container } = page();
    await openPast(user);
    expect(await pastRows()).toEqual([
      ["runbooks revision 3", PAVEL, "Preview", "withheld", "withheld", "0"],
      // A run's proposals were written here, so their count stays.
      ["runbooks revision 3", OLGA, "Run", "4", "withheld", "1"],
    ]);
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails when a column is wrong, a preview is listed as a run, or a record whose subject
  // cannot be read breaks the list or reads as a row of zeros.
  it("lists previews and runs with their counts", async () => {
    vi.mocked(listAuditLog).mockResolvedValueOnce({
      rows: [
        record("2026-03-05T12:00:00", OLGA, {
          ...SUBJECT,
          dry_run: false,
          would_apply: 0,
          applied: 4,
          failed: 1,
          applied_rows: [],
        }),
        record("2026-03-05T11:00:00", PAVEL, SUBJECT),
        // A record of a server that only previewed says nothing of writing.
        record("2026-03-05T10:00:00", PAVEL, {
          rule_id: "decisions",
          revision: 1,
          would_apply: 2,
          noop: 0,
          refused: 0,
        }),
        record("2026-03-05T09:00:00", OLGA, "not json"),
        record("2026-03-05T08:00:00", PAVEL, { rule_id: "decisions" }),
      ],
      next_cursor: "older",
    });
    vi.mocked(listAuditLog).mockResolvedValueOnce({
      rows: [record("2026-03-04T08:00:00", OLGA, { ...SUBJECT, revision: 2, would_apply: 1 })],
      next_cursor: null,
    });
    const user = userEvent.setup();
    const { container } = page();
    const toggle = await openPast(user);
    const table = await screen.findByRole("table", { name: "Past runs" });
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((h) => h.textContent),
    ).toEqual(PAST_HEADS);
    expect(await pastRows()).toEqual([
      ["runbooks revision 3", OLGA, "Run", "4", "4", "1"],
      ["runbooks revision 3", PAVEL, "Preview", "4 would be", "4", "0"],
      ["decisions revision 1", PAVEL, "Preview", "2 would be", "0", "0"],
      // Unreadable: when and by whom, and nothing else.
      ["", OLGA, "", "", "", ""],
      ["", PAVEL, "", "", "", ""],
    ]);
    expect(within(table).getAllByRole("row")[1].querySelector("time")).not.toBeNull();
    expect(await axeViolations(container)).toEqual([]);

    // The next, older page is asked for with the cursor, inside the same window, and its
    // rows follow the ones shown. The last page takes Load more away; the section's
    // heading takes the focus it held.
    const more = screen.getByRole("button", { name: "Load more" });
    more.focus();
    await user.click(more);
    await waitFor(() => expect(vi.mocked(listAuditLog)).toHaveBeenCalledTimes(2));
    const [first, second] = vi.mocked(listAuditLog).mock.calls.map((c) => c[1]);
    expect(second).toMatchObject({
      cursor: "older",
      since: first?.since,
      limit: 50,
      event_type: "memory.copy_rule.run",
    });
    await waitFor(async () => expect(await pastRows()).toHaveLength(6));
    expect((await pastRows()).at(-1)).toEqual(["runbooks revision 2", OLGA, "Preview", "1 would be", "4", "0"]);
    await waitFor(() => expect(screen.queryByRole("button", { name: "Load more" })).toBeNull());
    await waitFor(() => expect(toggle).toHaveFocus());
  });

  // Fails when a run the schedule started reads as a person's own run, or By names the
  // identity that made the call in place of the owner on whose authority it ran.
  it("Past runs names the authorizer and says Scheduled", async () => {
    const ran = { ...SUBJECT, dry_run: false, would_apply: 0, applied: 4, applied_rows: [] };
    vi.mocked(listAuditLog).mockResolvedValueOnce({
      rows: [
        record("2026-03-05T12:00:00", "loom-worker", { ...ran, trigger: "schedule", authorized_by: OLGA }),
        record("2026-03-05T11:00:00", OLGA, { ...ran, trigger: "manual", authorized_by: OLGA }),
        // A record that names neither is a person's own run, by who made the call.
        record("2026-03-05T10:00:00", PAVEL, ran),
        // A preview is a preview, by who asked for it.
        record("2026-03-05T09:00:00", PAVEL, SUBJECT),
      ],
      next_cursor: null,
    });
    const user = userEvent.setup();
    const { container } = page();
    await openPast(user);
    expect(await pastRows()).toEqual([
      ["runbooks revision 3", OLGA, "Scheduled", "4", "4", "0"],
      ["runbooks revision 3", OLGA, "Run", "4", "4", "0"],
      ["runbooks revision 3", PAVEL, "Run", "4", "4", "0"],
      ["runbooks revision 3", PAVEL, "Preview", "4 would be", "4", "0"],
    ]);
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails when a run a service account asked for hides the account, names it as the
  // authority, or loses both with the source's counts.
  it("a requested run names who asked", async () => {
    const asked = {
      rule_id: "runbooks",
      revision: 3,
      conditions_sha256: "c".repeat(64),
      from_namespace: "ops",
      dry_run: false,
      applied: 2,
      failed: 0,
      pending: 1,
      applied_rows: [],
      trigger: "request",
      authorized_by: OLGA,
    };
    vi.mocked(listAuditLog).mockResolvedValueOnce({
      rows: [
        record("2026-03-05T12:00:00", "svc-sync", { ...SUBJECT, ...asked }),
        // The same record as a reader without the rule's source gets it.
        record("2026-03-05T11:00:00", "svc-sync", { ...asked, source_counts: "withheld" }),
      ],
      next_cursor: null,
    });
    const user = userEvent.setup();
    const { container } = page();
    await openPast(user);
    expect(await pastRows()).toEqual([
      ["runbooks revision 3", `${OLGA}, requested by svc-sync`, "Requested", "2", "4", "0"],
      ["runbooks revision 3", `${OLGA}, requested by svc-sync`, "Requested", "2", "withheld", "0"],
    ]);
    // The account is on a line of its own, which starts with its words: the comma closes
    // the owner's line.
    const asker = within(await screen.findByRole("table", { name: "Past runs" })).getAllByText(/requested by/)[0];
    expect(asker.textContent).toBe("requested by ");
    expect(asker.parentElement?.textContent).toBe("requested by svc-sync");
    expect(asker.parentElement?.previousElementSibling?.textContent).toBe(`${OLGA}, `);
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails when an empty answer renders a table, or a refusal reads as no runs.
  it("says when there are none", async () => {
    const user = userEvent.setup();
    page();
    await openPast(user);
    expect(await screen.findByText("No previews or runs in the last 90 days.")).toBeInTheDocument();
    expect(screen.queryByRole("table", { name: "Past runs" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Load more" })).toBeNull();
    cleanup();

    // A refused read says the server's reason, and Retry reads again.
    vi.mocked(listAuditLog).mockRejectedValueOnce(
      new ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "this token is narrowed below team" }),
    );
    page();
    await openPast(user);
    const alert = await screen.findByRole("alert");
    expect(within(alert).getByText("Couldn't load past runs")).toBeInTheDocument();
    expect(within(alert).getByText(/this token is narrowed below team/)).toBeInTheDocument();
    expect(screen.queryByText("No previews or runs in the last 90 days.")).toBeNull();
    // The rules stay listed over it.
    expect(await rowOf("runbooks")).toBeInTheDocument();
    await user.click(within(alert).getByRole("button", { name: "Retry" }));
    expect(await screen.findByText("No previews or runs in the last 90 days.")).toBeInTheDocument();
  });
});
