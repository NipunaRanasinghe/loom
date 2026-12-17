/** The settings dialog shows and saves a memory namespace's proposal policy, its review
 *  rule and its coverage sweep. Each save is one register call that carries the whole
 *  policy (or the rule, or the sweep, null included) beside the settings a re-registration
 *  would otherwise reset. */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import userEvent from "@testing-library/user-event";
import { act, fireEvent, render, screen, waitFor, within } from "../test/rtl";
import { NamespaceSettingsDialog } from "./NamespaceSettingsDialog";
import { useStore } from "../lib/state";
import { resetNamespaceRoleCache } from "../lib/namespaceRole";
import { toast, toastError } from "../components/Toast";
import { repositoryText } from "../test/opNames";
import type { MyNamespaceEntry, NamespaceInfo, ProposalPolicy, WhoAmI } from "../api";

vi.mock("../components/Toast", () => ({ toast: vi.fn(), toastError: vi.fn(), ToastViewport: () => null }));

const WAIT = { timeout: 5000 };
const NEEDS = "Needs admin on team. An admin of it can grant that.";
const PASSES = "Passed graded runs needed";
const FAILS = "Failed graded runs allowed";
// The third count's label follows the mode: it rejects only when rejecting is automatic.
const REJECT_AFTER = "Failed graded runs that reject";
const MARK_AFTER = "Failed graded runs that mark ready to reject";
const NEVER_ACCEPTS =
  "Loom never accepts a proposal. An admin of this namespace accepts it: one who did not propose it while independent review is on.";
const REVIEW = "Independent review";

const base: NamespaceInfo = {
  namespace: "team",
  owner_email: "owner@example.com",
  description: "what the team knows",
  tags: ["billing"],
  active: true,
  consolidation_enabled: false,
  conflict_threshold: null,
  daily_cost_cap_usd: 5,
  created_at: "",
  updated_at: "",
};

const grant = (role: MyNamespaceEntry["role"]): MyNamespaceEntry => ({
  namespace: "team",
  role,
  status: "active",
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});

// The dialog runs on the real namespace clients over a fake `fetch`, so a test reads the
// body the server would receive. `stored` is what namespace.get answers; a register call
// with a policy, a sweep or a review rule changes it, as the server's row would. `refusal`
// is the message the server refuses the next register call with, under `refusalStatus`.
// While `held` is set a register call waits for it before it answers.
let stored: NamespaceInfo;
let refusal: string | null;
let refusalStatus: number;
let held: Promise<void> | null;
const fetchMock = vi.fn(async (path: string, init: { body: string }) => {
  const answer = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status });
  const body = JSON.parse(init.body) as Partial<NamespaceInfo>;
  if (path === "/v1/namespace.get") return answer({ found: true, ...stored });
  // The dialog's SQL read access line, from a server without the operation: no line.
  if (path === "/v1/insights.sql_access")
    return answer({ detail: { code: "NOT_FOUND", message: "unknown operation" } }, 404);
  if (path !== "/v1/namespace.register") throw new Error(`unexpected call: ${path}`);
  if (held) await held;
  if (refusal) return answer({ detail: refusal }, refusalStatus);
  if (body.proposal_policy !== undefined) stored = { ...stored, proposal_policy: body.proposal_policy };
  if ("coverage_sweep" in body) stored = { ...stored, coverage_sweep: body.coverage_sweep };
  if ("user_corrections" in body) stored = { ...stored, user_corrections: body.user_corrections };
  if (body.review_policy !== undefined) stored = { ...stored, review_policy: body.review_policy };
  return answer({ registered: true, namespace: "team", updated_at: "" });
});

// The clients are real, so a read or a save is several promise turns: a task later, every
// one of them has run.
const settle = () => act(async () => void (await new Promise((resolve) => setTimeout(resolve, 0))));

const registered = () =>
  fetchMock.mock.calls
    .filter(([path]) => path === "/v1/namespace.register")
    .map(([, init]) => JSON.parse(init.body) as NamespaceInfo);

// A signed-in person, as the server's whoami names one.
const PERSON: WhoAmI = {
  authenticated: true,
  subject: "me@example.com",
  org: "dev",
  roles: ["USER"],
  is_service_account: false,
};

async function open(
  info: Partial<NamespaceInfo> = {},
  role: MyNamespaceEntry["role"] = "admin",
  onOpenChange: (open: boolean) => void = () => undefined,
  whoami: WhoAmI = { authenticated: true, subject: "me@example.com", org: "dev", roles: ["USER"] },
) {
  stored = { ...base, ...info };
  useStore.setState({ whoami, myNamespaces: [grant(role)] });
  render(<NamespaceSettingsDialog open onOpenChange={onOpenChange} org="dev" namespace="team" />);
  await settle();
}

const field = (label: string) => {
  const input = screen.getByLabelText(label);
  if (!(input instanceof HTMLInputElement)) throw new Error(`${label} is not an input`);
  return input;
};

async function type(label: string, text: string) {
  const input = field(label);
  input.focus();
  fireEvent.change(input, { target: { value: text } });
  fireEvent.blur(input);
  await settle();
  return input;
}

// Click UI's Select opens its options in a popover dialog, the last one open.
async function pick(label: string, option: string) {
  await userEvent.click(screen.getByLabelText(label));
  const options = (await screen.findAllByRole("dialog", undefined, WAIT)).at(-1) as HTMLElement;
  await userEvent.click(await within(options).findByText(option, undefined, WAIT));
  await settle();
}

beforeEach(() => {
  vi.clearAllMocks();
  resetNamespaceRoleCache();
  refusal = null;
  refusalStatus = 422;
  held = null;
  vi.stubGlobal("fetch", fetchMock);
});
afterEach(() => vi.unstubAllGlobals());

describe("NamespaceSettingsDialog proposal policy", () => {
  it("shows the stored policy", async () => {
    await open({ proposal_policy: { mode: "auto", min_passes: 3, max_fails: 1, reject_after_fails: 4 } });
    expect(field(PASSES)).toHaveValue(3);
    expect(field(FAILS)).toHaveValue(1);
    expect(screen.getByLabelText("Rejecting")).toHaveTextContent("Automatically");
    expect(field(REJECT_AFTER)).toHaveValue(4);
  });

  it("shows the defaults when no policy is stored", async () => {
    await open();
    expect(field(PASSES)).toHaveValue(2);
    expect(field(FAILS)).toHaveValue(0);
    expect(screen.getByLabelText("Rejecting")).toHaveTextContent("By a person only");
    expect(field(MARK_AFTER)).toHaveValue(0);
  });

  it("saves the whole policy with the other settings intact", async () => {
    await open({ proposal_policy: { mode: "auto", min_passes: 3, max_fails: 1, reject_after_fails: 4 } });
    await type(PASSES, "5");
    expect(registered()).toHaveLength(1);
    const body = registered()[0];
    expect(body.proposal_policy).toEqual({ mode: "auto", min_passes: 5, max_fails: 1, reject_after_fails: 4 });
    expect(body).toMatchObject({
      org: "dev",
      namespace: "team",
      owner_email: "owner@example.com",
      description: "what the team knows",
      tags: ["billing"],
      daily_cost_cap_usd: 5,
    });
    // The dialog shows what the server answers after the save.
    expect(field(PASSES)).toHaveValue(5);
  });

  it.each([
    [FAILS, "2", { max_fails: 2 }],
    [REJECT_AFTER, "0", { reject_after_fails: 0 }],
  ])("%s commits on Enter with the rest of the policy", async (label, text, change) => {
    const policy: ProposalPolicy = { mode: "auto", min_passes: 3, max_fails: 1, reject_after_fails: 4 };
    await open({ proposal_policy: policy });
    const input = field(label);
    input.focus();
    fireEvent.change(input, { target: { value: text } });
    fireEvent.keyDown(input, { key: "Enter" });
    await settle();
    expect(registered().map((body) => body.proposal_policy)).toEqual([{ ...policy, ...change }]);
  });

  // The count marks a proposal ready to reject in either mode, so a stored one is never hidden.
  it("shows the reject count in both modes and words it by the mode", async () => {
    await open({ proposal_policy: { mode: "manual", min_passes: 2, max_fails: 5, reject_after_fails: 3 } });
    expect(screen.queryByLabelText(REJECT_AFTER)).toBeNull();
    const marks = field(MARK_AFTER);
    expect(marks).toHaveValue(3);
    expect(marks).toHaveAccessibleDescription(
      "A proposal is marked ready to reject after this many failed graded runs. 0 never marks one.",
    );
    await pick("Rejecting", "Automatically");
    expect(registered().map((body) => body.proposal_policy)).toEqual([
      { mode: "auto", min_passes: 2, max_fails: 5, reject_after_fails: 3 },
    ]);
    expect(screen.queryByLabelText(MARK_AFTER)).toBeNull();
    const rejects = field(REJECT_AFTER);
    expect(rejects).toHaveValue(3);
    expect(rejects).toHaveAccessibleDescription(
      "Reject a proposal after this many failed graded runs. 0 never rejects.",
    );
  });

  it("clears a stored reject count while rejecting is by a person only", async () => {
    await open({ proposal_policy: { mode: "manual", min_passes: 2, max_fails: 0, reject_after_fails: 3 } });
    await type(MARK_AFTER, "0");
    expect(registered().map((body) => body.proposal_policy)).toEqual([
      { mode: "manual", min_passes: 2, max_fails: 0, reject_after_fails: 0 },
    ]);
    expect(field(MARK_AFTER)).toHaveValue(0);
  });

  it.each([
    [PASSES, "0"],
    [PASSES, "1001"],
    [PASSES, "2.5"],
    [PASSES, ""],
    [PASSES, "3"],
    [FAILS, "-1"],
    [FAILS, "1001"],
    [REJECT_AFTER, "-1"],
    [REJECT_AFTER, "1001"],
  ])("a number out of range, partial or unchanged reverts without a request: %s %j", async (label, text) => {
    const policy: ProposalPolicy = { mode: "auto", min_passes: 3, max_fails: 1, reject_after_fails: 4 };
    await open({ proposal_policy: policy });
    const input = await type(label, text);
    expect(registered()).toEqual([]);
    expect(input).toHaveValue(
      policy[label === PASSES ? "min_passes" : label === FAILS ? "max_fails" : "reject_after_fails"],
    );
  });

  it("says that Loom never accepts a proposal", async () => {
    await open({ proposal_policy: { mode: "auto", min_passes: 3, max_fails: 1, reject_after_fails: 4 } });
    const group = screen.getByRole("group", { name: "Proposals" });
    expect(within(group).getByText(NEVER_ACCEPTS)).toBeInTheDocument();
    expect(group).toHaveTextContent("A proposal is marked ready to accept after");
    // No wording under which the policy, or Loom, accepts or decides: the lines that say
    // who accepts name an admin.
    const text = (group.textContent ?? "").replace(NEVER_ACCEPTS, "").replace(COVERS, "");
    expect(text).not.toMatch(/accepts|accepted|accepting|decide/i);
  });

  it("a refused save shows the server's message and returns to the stored value", async () => {
    await open();
    refusal = "this namespace takes no proposal policy";
    const input = await type(PASSES, "7");
    expect(registered()).toHaveLength(1);
    expect(toastError).toHaveBeenCalledWith("Save failed", expect.objectContaining({ message: refusal }));
    expect(input).toHaveValue(2);
  });

  it("Escape restores a typed number before it closes the dialog", async () => {
    const onOpenChange = vi.fn();
    await open({}, "admin", onOpenChange);
    const input = field(PASSES);
    input.focus();
    fireEvent.change(input, { target: { value: "9" } });
    fireEvent.keyDown(input, { key: "Escape" });
    expect(onOpenChange).not.toHaveBeenCalled();
    expect(input).toHaveValue(2);
    fireEvent.blur(input);
    await settle();
    expect(registered()).toEqual([]);
    input.focus();
    fireEvent.keyDown(input, { key: "Escape" });
    expect(onOpenChange).toHaveBeenCalledWith(false);
  });
});

describe("NamespaceSettingsDialog user corrections", () => {
  it.each([
    [{ user_corrections: true }, "Counted (default)"],
    [{ user_corrections: null }, "Counted (default)"],
    [{}, "Counted (default)"],
    [{ user_corrections: false }, "Off"],
  ])("%j reads %s", async (info, label) => {
    await open(info);
    const corrections = screen.getByLabelText("User corrections");
    expect(corrections).toHaveTextContent(label);
    expect(corrections).toHaveAccessibleDescription(/Members see totals only/);
  });

  it("sends false for Off and true for Counted", async () => {
    await open({});
    await pick("User corrections", "Off");
    expect(registered().at(-1)?.user_corrections).toBe(false);
    expect(screen.getByLabelText("User corrections")).toHaveTextContent("Off");
    await pick("User corrections", "Counted (default)");
    expect(registered().at(-1)?.user_corrections).toBe(true);
    expect(registered()).toHaveLength(2);
  });
});

describe("NamespaceSettingsDialog coverage sweep", () => {
  it.each([
    [{ coverage_sweep: true }, "Always"],
    [{ coverage_sweep: false }, "Never"],
    [{ coverage_sweep: null }, "Let Loom decide"],
    [{}, "Let Loom decide"],
  ])("shows the three sweep states: %j reads %s", async (info, label) => {
    await open(info);
    const sweep = screen.getByLabelText("Coverage sweep");
    expect(sweep).toHaveTextContent(label);
    expect(sweep).toHaveAccessibleDescription(/Loom reads the turns no fact came from once more/);
  });

  it("sends null for Let Loom decide, and true and false for the other two", async () => {
    await open({ coverage_sweep: true });
    await pick("Coverage sweep", "Let Loom decide");
    expect(registered()).toHaveLength(1);
    expect("coverage_sweep" in registered()[0]).toBe(true);
    expect(registered()[0].coverage_sweep).toBeNull();
    expect(registered()[0]).toMatchObject({
      owner_email: "owner@example.com",
      tags: ["billing"],
      daily_cost_cap_usd: 5,
    });
    expect(screen.getByLabelText("Coverage sweep")).toHaveTextContent("Let Loom decide");

    await pick("Coverage sweep", "Never");
    expect(registered().at(-1)?.coverage_sweep).toBe(false);
    expect(screen.getByLabelText("Coverage sweep")).toHaveTextContent("Never");

    await pick("Coverage sweep", "Always");
    expect(registered().at(-1)?.coverage_sweep).toBe(true);
    expect(registered()).toHaveLength(3);
  });
});

describe("NamespaceSettingsDialog policy and sweep, by caller and kind", () => {
  it("disables both controls with the reason when the caller may not manage the namespace", async () => {
    await open({ proposal_policy: { mode: "auto", min_passes: 3, max_fails: 1, reject_after_fails: 4 } }, "writer");
    expect(screen.getByTestId("settings-locked")).toHaveTextContent(NEEDS);
    for (const label of [PASSES, FAILS, REJECT_AFTER, "Rejecting", "Coverage sweep"]) {
      expect(screen.getByLabelText(label)).toBeDisabled();
    }
    // The stored values stay in view.
    expect(field(PASSES)).toHaveValue(3);
    expect(screen.getByText(NEVER_ACCEPTS)).toBeInTheDocument();
  });

  it("shows neither control on a repository", async () => {
    await open({ kind: "code", coverage_sweep: true });
    expect(screen.getByLabelText("How people join")).toBeInTheDocument();
    expect(screen.queryByRole("group", { name: "Proposals" })).toBeNull();
    expect(screen.queryByLabelText(PASSES)).toBeNull();
    expect(screen.queryByLabelText("Coverage sweep")).toBeNull();
    expect(screen.queryByLabelText(REVIEW)).toBeNull();
    expect(screen.queryByText(NEVER_ACCEPTS)).toBeNull();
  });
});

const COVERS =
  "Shared-memory writes by service accounts (tokens made for agents, scripts and CI) and by Loom's own pipelines wait for a person. An agent signed in as a person writes as that person and is not covered. While it is off, an admin also accepts their own proposals and publishes their own skill drafts, recorded as their own.";
const CHANGES = [
  "New shared facts from service accounts and pipelines become proposals.",
  "They cannot revise a shared fact, settle a conflict between shared rows or save the namespace guide.",
  "A fact is changed through a correction that a person accepts, or by a person.",
  "A proposal or a skill draft is accepted or published by an admin other than its author.",
];
const ROLLOUT = "Not every replica enforces the policy yet. Try again when the rollout is done.";
// The server's 503 while a rollout is under way.
const ROLLOUT_REFUSAL = "not every replica enforces the review policy; retry after the rollout";

const openAs = (info: Partial<NamespaceInfo> = {}, whoami = PERSON, role: MyNamespaceEntry["role"] = "admin") =>
  open(info, role, undefined, whoami);
const review = () => screen.getByLabelText(REVIEW);
const note = () => screen.getByTestId("review-policy-on");
const refusalShown = () => within(screen.getByRole("group", { name: "Proposals" })).queryByRole("alert");
const reads = () => fetchMock.mock.calls.filter(([path]) => path === "/v1/namespace.get").length;

async function pressSave() {
  await userEvent.click(within(note()).getByRole("button", { name: "Save" }));
  await settle();
}

// A pick the control may refuse: the options open only on a Select that takes one. Answers
// whether the option was picked.
async function tryPick(label: string, option: string) {
  const before = screen.getAllByRole("dialog").length;
  await userEvent.click(screen.getByLabelText(label));
  const dialogs = screen.getAllByRole("dialog");
  if (dialogs.length === before) return false;
  await userEvent.click(await within(dialogs.at(-1) as HTMLElement).findByText(option, undefined, WAIT));
  await settle();
  return true;
}

describe("NamespaceSettingsDialog independent review", () => {
  it("turns independent review on and names what changes", async () => {
    await openAs();
    expect(review()).toHaveTextContent("Off");
    await pick(REVIEW, "On");
    // The pick sends nothing: the note says what changes first.
    expect(registered()).toEqual([]);
    for (const line of CHANGES) expect(within(note()).getByText(line)).toBeInTheDocument();
    // Cancel returns the Select to the stored value.
    await userEvent.click(within(note()).getByRole("button", { name: "Cancel" }));
    expect(screen.queryByTestId("review-policy-on")).toBeNull();
    expect(review()).toHaveTextContent("Off");
    expect(registered()).toEqual([]);

    await pick(REVIEW, "On");
    await pressSave();
    expect(registered().map((body) => body.review_policy)).toEqual(["independent"]);
    // The settings a re-registration would otherwise reset go with it.
    expect(registered()[0]).toMatchObject({
      org: "dev",
      namespace: "team",
      owner_email: "owner@example.com",
      tags: ["billing"],
      daily_cost_cap_usd: 5,
    });
    expect(toast).toHaveBeenCalledWith("Settings saved", "ok");
    expect(review()).toHaveTextContent("On");
    expect(screen.queryByTestId("review-policy-on")).toBeNull();
    expect(refusalShown()).toBeNull();
  });

  it("names service accounts and pipelines as the covered writers", async () => {
    await openAs();
    expect(screen.getByText(COVERS)).toBeInTheDocument();
    expect(review()).toHaveAccessibleDescription(COVERS);
  });

  it("shows the rollout refusal in plain words", async () => {
    await openAs();
    refusal = ROLLOUT_REFUSAL;
    refusalStatus = 503;
    await pick(REVIEW, "On");
    await pressSave();
    expect(refusalShown()).toHaveTextContent(ROLLOUT);
    expect(toast).not.toHaveBeenCalled();
    expect(toastError).not.toHaveBeenCalled();
    // The words stay until the next pick.
    await pick(REVIEW, "On");
    expect(refusalShown()).toBeNull();
  });

  // A 503 has other causes than a rollout: a store that did not answer, a busy pool.
  it("shows another 503 in the server's words", async () => {
    await openAs();
    refusal = "ClickHouse did not answer";
    refusalStatus = 503;
    await pick(REVIEW, "On");
    await pressSave();
    expect(refusalShown()).toHaveTextContent("ClickHouse did not answer.");
    expect(refusalShown()).not.toHaveTextContent(ROLLOUT);
    expect(review()).toHaveTextContent("Off");
  });

  // Fails when the server words its rollout refusal another way: the dialog would then
  // show the server's words in place of its own.
  it("tells the rollout refusal by the server's own words", async () => {
    const handlers = await repositoryText("server", "identity/app/namespace.py");
    if (handlers === null) return; // a frontend-only checkout has no server tree
    expect(handlers).toContain(`"${ROLLOUT_REFUSAL}"`);
  });

  it.each<[string, WhoAmI, MyNamespaceEntry["role"], string]>([
    [
      "a service account",
      { ...PERSON, subject: "sa:release-bot", is_service_account: true },
      "admin",
      "A service account cannot change this. Sign in as a person.",
    ],
    ["a non-admin", PERSON, "writer", NEEDS],
    [
      "a server without sign-in",
      { authenticated: false, subject: "you", org: "dev", roles: ["PLATFORM_ADMIN"], is_service_account: false },
      "admin",
      "Sign-in is off on this server, so independent review cannot be turned on.",
    ],
  ])(
    "is read-only with its reason for a service account, a non-admin and a server without sign-in: %s",
    async (_who, whoami, role, reason) => {
      await openAs({ review_policy: "independent" }, whoami, role);
      expect(review()).toBeDisabled();
      expect(review()).toHaveAccessibleDescription(`${COVERS} ${reason}`);
      // The stored value and who the rule covers stay in view.
      expect(review()).toHaveTextContent("On");
      expect(screen.getByText(COVERS)).toBeInTheDocument();
      expect(await tryPick(REVIEW, "Off")).toBe(false);
      expect(registered()).toEqual([]);
    },
  );

  it("shows the stored value after a refused turn-on", async () => {
    await openAs();
    refusal = "Only a person can change a namespace's review policy.";
    refusalStatus = 403;
    const before = reads();
    await pick(REVIEW, "On");
    expect(review()).toHaveTextContent("On");
    await pressSave();
    expect(registered()).toHaveLength(1);
    // The row is read again after the refusal, and the Select shows the rule it holds.
    expect(reads()).toBe(before + 1);
    expect(review()).toHaveTextContent("Off");
    expect(screen.queryByTestId("review-policy-on")).toBeNull();
    expect(refusalShown()).toHaveTextContent(refusal);
  });

  it("lists a stored rule it does not set by name and reads it as on", async () => {
    await openAs({ review_policy: "two_person" });
    expect(review()).toHaveTextContent("two_person");
    // The stored word is an option of its own; picking it changes nothing.
    await pick(REVIEW, "two_person");
    expect(registered()).toEqual([]);
    // On replaces it, from the note; cancelled, the stored word shows again.
    await pick(REVIEW, "On");
    expect(note()).toBeInTheDocument();
    await userEvent.click(within(note()).getByRole("button", { name: "Cancel" }));
    expect(review()).toHaveTextContent("two_person");
    // It reads as on: Off is a change, saved at once.
    await pick(REVIEW, "Off");
    expect(registered().map((body) => body.review_policy)).toEqual(["off"]);
    expect(review()).toHaveTextContent("Off");
  });

  it("turning it off saves at once", async () => {
    await openAs({ review_policy: "independent" });
    expect(review()).toHaveTextContent("On");
    await pick(REVIEW, "Off");
    expect(registered().map((body) => body.review_policy)).toEqual(["off"]);
    expect(screen.queryByTestId("review-policy-on")).toBeNull();
    expect(review()).toHaveTextContent("Off");
    // A pick of the stored value sends nothing.
    await pick(REVIEW, "Off");
    expect(registered()).toHaveLength(1);
  });

  it("a second pick while a save is in flight sends nothing and the control ends on the stored value", async () => {
    await openAs();
    let release = () => {};
    held = new Promise<void>((resolve) => {
      release = resolve;
    });
    refusal = ROLLOUT_REFUSAL;
    refusalStatus = 503;
    await pick(REVIEW, "On");
    await pressSave();
    expect(registered()).toHaveLength(1);
    // While the call is out the Select takes no pick and the note no second Save.
    expect(await tryPick(REVIEW, "Off")).toBe(false);
    await pressSave();
    expect(registered()).toHaveLength(1);
    release();
    await waitFor(() => expect(refusalShown()).toHaveTextContent(ROLLOUT));
    expect(registered()).toHaveLength(1);
    expect(review()).toHaveTextContent("Off");
    expect(review()).toBeEnabled();
    expect(screen.queryByTestId("review-policy-on")).toBeNull();
  });
});
