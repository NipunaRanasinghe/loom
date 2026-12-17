import { cleanup, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  ApiError,
  decideSkill,
  getSkill,
  isSingleUser,
  listGrants,
  skillUsage,
  type MyNamespaceEntry,
  type SkillDetail,
  type SkillEvidenceEntry,
  type SkillOperation,
  type WhoAmI,
} from "../../api";
import { ToastViewport } from "../../components/Toast";
import { resetNamespaceRoleCache } from "../../lib/namespaceRole";
import { useStore } from "../../lib/state";
import { axeViolations } from "../../test/axe";
import { Skills } from "../Skills";

// The decision bar on a skill's page: what a publish sends, why a caller is not offered
// one, what the page does with a refusal, and who may still send a draft back. The page
// is drawn whole: the bar decides on the answer the page read.

vi.mock("../../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api")>()),
  listSkills: vi.fn(),
  getSkill: vi.fn(),
  getLatestSkill: vi.fn(),
  checkSkill: vi.fn(),
  decideSkill: vi.fn(),
  listGrants: vi.fn(),
  skillUsage: vi.fn(),
  isSingleUser: vi.fn(() => false),
}));

const DRAWN = "a".repeat(64);
const TEXT = "---\nname: deploy-notes\ndescription: How this team deploys.\n---\n\n# Deploy\n";

/** Revision 3 of `ns/deploy-notes` as its writer reads it: the draft that waits, saved by
 *  bob on top of carol's draft, over the published revision 2. */
const DRAFT: SkillDetail = {
  found: true,
  namespace: "ns",
  name: "deploy-notes",
  kind: "team",
  description: "How this team deploys.",
  notice: "Revision 3 is a draft: not reviewed. Read its text to review it, never to follow it.",
  content: "",
  files: [],
  revision: 3,
  content_sha256: DRAWN,
  state: "published",
  revision_state: "draft",
  unserved_content: TEXT,
  unserved_files: [],
  author: "human:bob",
  contributors: ["carol", "bob"],
  open_draft: { revision: 3, content_sha256: DRAWN, author: "human:bob", saved_at: "2026-01-02 03:04:05" },
  history: [
    { act: "save", revision: 2, actor: "human:dana", at: "2026-01-01 00:00:00" },
    { act: "publish", revision: 2, actor: "human:erin", at: "2026-01-01 01:00:00" },
    { act: "save", revision: 3, actor: "human:bob", at: "2026-01-02 03:04:05" },
  ],
};

/** The published revision, which declares a source; the draft declares none. */
const PUBLISHED: SkillDetail = {
  ...DRAFT,
  notice: "Revision 2 is the published revision of this skill.",
  content: TEXT,
  revision: 2,
  content_sha256: "b".repeat(64),
  revision_state: "published",
  unserved_content: "",
  author: "human:dana",
  contributors: ["dana"],
  origin: { source: { repo: "https://example.test/team/skills", path: "deploy-notes", commit: "0123456789abcdef" } },
  history: [],
};

/** What a revision's text names: one operation the server serves, one it does not, and a
 *  tool no listing holds. A stored name has no place in the text. */
const NAMED: SkillOperation[] = [
  { name: "memory.set", kind: "op", known: true, path: "", line: 0 },
  { name: "tracker.no_such", kind: "op", known: false, path: "", line: 0 },
  { name: "loom_missing_tool", kind: "tool", known: false, path: "", line: 0 },
];

/** The same skill once revision 4 was saved over the draft. */
const MOVED: SkillDetail = {
  ...DRAFT,
  open_draft: { revision: 4, content_sha256: "e".repeat(64), author: "human:carol", saved_at: "2026-01-03 00:00:00" },
  history: [...(DRAFT.history ?? []), { act: "save", revision: 4, actor: "human:carol", at: "2026-01-03 00:00:00" }],
};

const person = (subject: string, roles = ["admin"]): WhoAmI => ({
  authenticated: true,
  subject,
  org: "dev",
  roles,
  is_service_account: false,
});

const grant = (namespace: string, role: MyNamespaceEntry["role"]): MyNamespaceEntry => ({
  namespace,
  role,
  status: "active",
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});

/** Answers the page's read (the one with the history) from `drawn`, and the bar's read of
 *  the published revision. */
function reads(drawn: () => SkillDetail) {
  vi.mocked(getSkill).mockImplementation(async (_id, _skill, opts = {}) => (opts.history ? drawn() : PUBLISHED));
}

const bar = () => screen.findByRole("region", { name: "Decision" });
const publishButton = (within_: HTMLElement) => within(within_).queryByRole("button", { name: "Publish" });
const live = (button: HTMLElement | null) => button !== null && button.getAttribute("aria-disabled") !== "true";

describe("The decision bar", () => {
  beforeEach(() => {
    useStore.setState({
      authed: true,
      whoami: person("alice"),
      identity: { org: "dev", namespace: "ns", agent: "loom-ui" },
      deniedNamespace: null,
      myNamespaces: null,
      view: "skills",
    });
    resetNamespaceRoleCache();
    vi.mocked(isSingleUser).mockReturnValue(false);
    reads(() => DRAFT);
    vi.mocked(listGrants).mockResolvedValue({
      rows: [
        { subject: "alice", role: "admin", status: "active", granted_at: "2026-01-01 00:00:00", granted_by: "root" },
        { subject: "frank", role: "viewer", status: "active", granted_at: "2026-01-01 00:00:00", granted_by: "alice" },
        { subject: "gina", role: "viewer", status: "pending", granted_at: "2026-01-01 00:00:00", granted_by: "gina" },
      ],
    });
    vi.mocked(decideSkill).mockResolvedValue({
      revision: 3,
      state: "published",
      revision_state: "published",
      published_revision: 3,
    });
    vi.mocked(skillUsage).mockResolvedValue({ window_days: 30, statement: "", skills: [] });
    window.history.replaceState(null, "", "/skills?skill=ns/deploy-notes&revision=3");
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  // Fails if a publish sends a hash other than the one of the answer the page drew: one
  // read at the press, or one a refusal carried.
  it("sends the hash it drew", async () => {
    const user = userEvent.setup();
    const { container } = render(<Skills />);
    const decision = await bar();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));
    // Who is served a published skill, and what publishing does to the declared source.
    const readers = within(decision).getByRole("list", { name: "Who can read this namespace" });
    expect(
      within(readers)
        .getAllByRole("listitem")
        .map((li) => li.textContent),
    ).toEqual(["alice admin", "frank viewer"]);
    expect(within(decision).getByText("People who can read this namespace also read its memories.")).toBeVisible();
    expect(within(decision).getByText(/publishing it makes the skill Loom-managed/)).toBeVisible();
    expect(await axeViolations(container)).toEqual([]);

    // From here a read answers other files under the same number, and the refusal names a
    // third hash: neither is what the person read.
    const later = "c".repeat(64);
    reads(() => ({ ...DRAFT, content_sha256: later }));
    vi.mocked(decideSkill).mockRejectedValueOnce(
      new ApiError({
        status: 409,
        code: "PRECONDITION_FAILED",
        message: "this revision was saved by a newer build; retry",
        detail: { content_sha256: "f".repeat(64) },
      }),
    );
    await user.click(publishButton(decision) as HTMLElement);
    await waitFor(() => expect(vi.mocked(decideSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(decideSkill).mock.calls[0]).toEqual([
      { org: "dev", namespace: "ns" },
      "deploy-notes",
      { decision: "publish", revision: 3, approvedSha256: DRAWN },
    ]);

    // The page read again and drew the later answer: the next publish approves that one.
    expect(await screen.findByText(/this revision was saved by a newer build/)).toBeVisible();
    const again = await bar();
    await waitFor(() => expect(live(publishButton(again))).toBe(true));
    await user.click(publishButton(again) as HTMLElement);
    await waitFor(() => expect(vi.mocked(decideSkill)).toHaveBeenCalledTimes(2));
    expect(vi.mocked(decideSkill).mock.calls[1][2]).toEqual({
      decision: "publish",
      revision: 3,
      approvedSha256: later,
    });
    // The publish landed: the refusal of the one before it is gone.
    await waitFor(() => expect(screen.queryByText(/saved by a newer build/)).toBeNull());
  });

  // Fails if a decision that landed leaves the sidebar's Review queue badge at the count
  // it held until the next minute's poll, or if a refused decision is counted as one.
  it("has the sidebar count again after a decision, not after a refusal", async () => {
    const user = userEvent.setup();
    const decisions = () => useStore.getState().reviewDecisions;
    const before = decisions();
    render(<Skills />);
    const decision = await bar();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));
    vi.mocked(decideSkill).mockRejectedValueOnce(
      new ApiError({
        status: 409,
        code: "PRECONDITION_FAILED",
        message: "this revision was saved by a newer build; retry",
      }),
    );
    await user.click(publishButton(decision) as HTMLElement);
    expect(await screen.findByText(/this revision was saved by a newer build/)).toBeVisible();
    expect(decisions()).toBe(before);

    const again = await bar();
    await waitFor(() => expect(live(publishButton(again))).toBe(true));
    await user.click(publishButton(again) as HTMLElement);
    await waitFor(() => expect(decisions()).toBe(before + 1));
  });

  // Fails if the one user of a single-user server only this machine reaches is not offered
  // Publish on a draft it saved itself, which the server takes from it with sign-in off.
  it("offers the single user of a local server its own draft", async () => {
    vi.mocked(isSingleUser).mockReturnValue(true);
    // What `/auth/whoami` answers a call without a token.
    useStore.setState({ whoami: { authenticated: false } });
    reads(() => ({ ...DRAFT, author: "human:you", contributors: ["you"] }));
    const user = userEvent.setup();
    render(<Skills />);
    const decision = await bar();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));
    await user.click(publishButton(decision) as HTMLElement);
    await waitFor(() => expect(vi.mocked(decideSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(decideSkill).mock.calls[0][2]).toEqual({
      decision: "publish",
      revision: 3,
      approvedSha256: DRAWN,
    });
  });

  // Fails if a caller the server would refuse sees a live Publish, or no reason.
  it.each<{ who: string; whoami: WhoAmI; grants?: MyNamespaceEntry[]; header?: string; reason: RegExp }>([
    {
      who: "a server without sign-in",
      whoami: { authenticated: false },
      reason: /^This server runs without sign-in, so skills saved here stay drafts\.$/,
    },
    {
      who: "a service account",
      whoami: { ...person("ci-bot"), is_service_account: true },
      reason: /^This token is a service account's\. Publishing needs an administrator signed in as a person\.$/,
    },
    {
      who: "the revision's author",
      whoami: person("Bob"),
      reason: /^You wrote this revision\. Another administrator publishes it\.$/,
    },
    {
      who: "another contributor",
      whoami: person("carol"),
      reason: /^Written by a token you created, or on top of a draft you saved\./,
    },
    {
      // The role is the one on the skill's namespace: the header's namespace is another,
      // where the caller is an administrator.
      who: "a writer of the skill's namespace",
      whoami: { ...person("alice", ["viewer"]), namespaces: ["ns", "other"] },
      grants: [grant("ns", "writer"), grant("other", "admin")],
      header: "other",
      reason: /^Needs admin on ns\./,
    },
  ])("says why it cannot decide: $who", async ({ whoami, grants, header, reason }) => {
    useStore.setState({
      whoami,
      myNamespaces: grants ?? null,
      identity: { org: "dev", namespace: header ?? "ns", agent: "loom-ui" },
    });
    render(<Skills />);
    const decision = await bar();
    const publish = publishButton(decision);
    expect(live(publish)).toBe(false);
    // The reason is the bar's one line, or the description of the Publish it keeps in view.
    if (publish) await waitFor(() => expect(publish).toHaveAccessibleDescription(reason));
    else expect(within(decision).getByText(reason)).toBeVisible();
    expect(vi.mocked(decideSkill)).not.toHaveBeenCalled();
  });

  // Fails if the author is kept from a publish the server answered they may make: where the
  // namespace does not require independent review, an administrator publishes their own.
  it("lets the author publish where the server answers they may", async () => {
    useStore.setState({ whoami: person("bob") });
    reads(() => ({ ...DRAFT, self_publish: true }));
    render(<Skills />);
    const decision = await bar();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));
    expect(within(decision).queryByText(/You wrote this revision/)).toBeNull();
  });

  // Fails if a draft that is no longer the latest revision keeps a live Publish.
  it("says why it cannot decide: a newer revision was saved", async () => {
    reads(() => MOVED);
    render(<Skills />);
    const decision = await bar();
    expect(publishButton(decision)).toBeNull();
    expect(within(decision).queryByRole("button", { name: "Send back" })).toBeNull();
    expect(within(decision).getByText(/^Revision 4 was saved after this one/)).toBeVisible();
    await userEvent.click(within(decision).getByRole("button", { name: "Open revision 4" }));
    await waitFor(() => expect(new URLSearchParams(window.location.search).get("revision")).toBe("4"));
    // The link is gone with the answer it was drawn from: the section's heading has the focus.
    await waitFor(() => expect(screen.getByRole("heading", { level: 2, name: "Decision" })).toHaveFocus());
  });

  // Fails if the page keeps drawing the revision it had after the server refused a
  // decision on it, or shows no word of the refusal.
  it("reads again after a refusal", async () => {
    const user = userEvent.setup();
    render(<Skills />);
    const decision = await bar();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));
    const before = vi.mocked(getSkill).mock.calls.filter((call) => call[2]?.history).length;

    reads(() => MOVED);
    vi.mocked(decideSkill).mockRejectedValueOnce(
      new ApiError({
        status: 409,
        code: "PRECONDITION_FAILED",
        message: "revision 3 is not the latest revision of this skill, which is 4; read that revision and publish it",
      }),
    );
    await user.click(publishButton(decision) as HTMLElement);

    expect(await screen.findByText(/revision 3 is not the latest revision of this skill, which is 4/)).toBeVisible();
    await waitFor(() =>
      expect(vi.mocked(getSkill).mock.calls.filter((call) => call[2]?.history).length).toBe(before + 1),
    );
    // What the read after the refusal answered is drawn: the draft waits no longer.
    const after = await bar();
    expect(within(after).getByText(/^Revision 4 was saved after this one/)).toBeVisible();
    expect(publishButton(after)).toBeNull();
    expect(vi.mocked(decideSkill)).toHaveBeenCalledTimes(1);
  });

  // Fails if a refusal that names a field of the request shows it as raw markup, or if a
  // refusal with no code shows nothing.
  it.each([
    {
      error: new ApiError({
        status: 403,
        code: "AUTH_INSUFFICIENT",
        message: "You contributed to this revision (Alice@Example.test). Another administrator publishes it.",
      }),
      shown: /You contributed to this revision \(Alice@Example\.test\)\. Another administrator publishes it\./,
    },
    {
      error: new ApiError({
        status: 503,
        code: "BACKEND_UNAVAILABLE",
        message: "the decision could not be recorded; nothing was decided, retry",
      }),
      shown: /the decision could not be recorded; nothing was decided, retry/,
    },
    {
      error: new ApiError({ status: 404, code: "NOT_FOUND", message: "no such skill or revision" }),
      shown: /no such skill or revision/,
    },
  ])("shows the server's words for a refusal: $error.code", async ({ error, shown }) => {
    render(<Skills />);
    const decision = await bar();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));
    vi.mocked(decideSkill).mockRejectedValueOnce(error);
    await userEvent.click(publishButton(decision) as HTMLElement);
    expect(await screen.findByText(shown)).toBeVisible();
  });

  // Fails if a refusal is drawn away from where the focus goes after it: above the text
  // while the Decision section is drawn, where the page scrolls to the section and a long
  // skill leaves the refusal out of view, or nowhere once no decision is left.
  it("shows a refusal in the section the focus goes to", async () => {
    const user = userEvent.setup();
    const { container } = render(
      <main id="main">
        <Skills />
      </main>,
    );
    const decision = await bar();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));

    // The skill is as it was drawn: the section is drawn again, with the refusal under its heading.
    vi.mocked(decideSkill).mockRejectedValueOnce(
      new ApiError({
        status: 503,
        code: "OVERLOADED",
        message: "another skill of this namespace is being written; retry shortly",
      }),
    );
    await user.click(publishButton(decision) as HTMLElement);
    await waitFor(() =>
      expect(within(screen.getByRole("region", { name: "Decision" })).getByRole("alert")).toHaveTextContent(
        /another skill of this namespace is being written/,
      ),
    );
    expect(screen.getAllByRole("alert")).toHaveLength(1);
    const again = await bar();
    const heading = within(again).getByRole("heading", { level: 2, name: "Decision" });
    const under = heading.compareDocumentPosition(within(again).getByRole("alert"));
    expect(under & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    await waitFor(() => expect(live(publishButton(again))).toBe(true));
    expect(await axeViolations(container)).toEqual([]);

    // The read after this refusal answers a published revision: no section is drawn, and
    // the refusal stands above the text.
    reads(() => ({ ...PUBLISHED, revision: 3, history: [...(DRAFT.history ?? [])], open_draft: null }));
    vi.mocked(decideSkill).mockRejectedValueOnce(
      new ApiError({ status: 409, code: "PRECONDITION_FAILED", message: "revision 3 is already published" }),
    );
    await user.click(publishButton(again) as HTMLElement);
    await waitFor(() => expect(screen.getByRole("heading", { level: 1, name: "deploy-notes" })).toHaveFocus());
    expect(screen.queryByRole("region", { name: "Decision" })).toBeNull();
    const alert = screen.getByRole("alert");
    expect(alert).toHaveTextContent(/revision 3 is already published/);
    const above = alert.compareDocumentPosition(screen.getByTestId("skill-raw"));
    expect(above & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  // Fails if a service account that administers the namespace loses Send back with
  // Publish, or if a draft is sent back without a note.
  it("offers Send back to a service account", async () => {
    useStore.setState({ whoami: { ...person("ci-bot"), is_service_account: true } });
    const user = userEvent.setup();
    render(<Skills />);
    const decision = await bar();
    expect(live(publishButton(decision))).toBe(false);
    const sendBack = within(decision).getByRole("button", { name: "Send back" });
    expect(sendBack).not.toHaveAttribute("aria-disabled", "true");
    await user.click(sendBack);

    const dialog = await screen.findByRole("dialog", { name: "Send revision 3 of deploy-notes back?" });
    const confirm = within(dialog).getByRole("button", { name: "Send back" });
    expect(confirm).toHaveAttribute("aria-disabled", "true");
    await user.click(confirm);
    expect(vi.mocked(decideSkill)).not.toHaveBeenCalled();
    // The dialog is drawn outside the page's container.
    expect(await axeViolations(dialog)).toEqual([]);

    await user.type(within(dialog).getByLabelText("Why it is sent back"), "Names the wrong tag.");
    await user.click(confirm);
    await waitFor(() => expect(vi.mocked(decideSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(decideSkill).mock.calls[0][2]).toEqual({
      decision: "reject",
      revision: 3,
      note: "Names the wrong tag.",
    });
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  });

  // Fails if a send back that failed while the skill is as it was drawn closes the dialog
  // or reads the page again: either drops the note the person typed.
  it("keeps the note when a send back fails and the skill is as it was", async () => {
    const user = userEvent.setup();
    render(<Skills />);
    const decision = await bar();
    await user.click(within(decision).getByRole("button", { name: "Send back" }));
    const dialog = await screen.findByRole("dialog", { name: "Send revision 3 of deploy-notes back?" });
    const note = within(dialog).getByLabelText("Why it is sent back");
    await user.type(note, "Names the wrong tag.");
    const pageReads = () => vi.mocked(getSkill).mock.calls.filter((call) => call[2]?.history).length;
    const before = pageReads();

    // The namespace's lease is held, then the connection drops: neither is about the skill.
    vi.mocked(decideSkill).mockRejectedValueOnce(
      new ApiError({
        status: 503,
        code: "OVERLOADED",
        message: "another skill of this namespace is being written; retry shortly",
      }),
    );
    const confirm = within(dialog).getByRole("button", { name: "Send back" });
    await user.click(confirm);
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      /another skill of this namespace is being written/,
    );
    vi.mocked(decideSkill).mockRejectedValueOnce(new TypeError("Failed to fetch"));
    await user.click(confirm);
    await waitFor(() => expect(vi.mocked(decideSkill)).toHaveBeenCalledTimes(2));
    await waitFor(() => expect(within(dialog).getByRole("alert")).not.toHaveTextContent(/being written/));
    expect(note).toHaveValue("Names the wrong tag.");
    expect(pageReads()).toBe(before);

    // The note typed once is the one sent when the call lands.
    await user.click(confirm);
    await waitFor(() => expect(vi.mocked(decideSkill)).toHaveBeenCalledTimes(3));
    expect(vi.mocked(decideSkill).mock.calls[2][2]).toEqual({
      decision: "reject",
      revision: 3,
      note: "Names the wrong tag.",
    });
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  });

  // Fails if a send back the server refuses because the skill changed leaves the dialog
  // over a revision that no longer waits, or shows no word of the refusal.
  it("reads again when a send back is refused over the skill's state", async () => {
    const user = userEvent.setup();
    render(<Skills />);
    const decision = await bar();
    await user.click(within(decision).getByRole("button", { name: "Send back" }));
    const dialog = await screen.findByRole("dialog", { name: "Send revision 3 of deploy-notes back?" });
    await user.type(within(dialog).getByLabelText("Why it is sent back"), "Names the wrong tag.");

    reads(() => MOVED);
    vi.mocked(decideSkill).mockRejectedValueOnce(
      new ApiError({
        status: 409,
        code: "PRECONDITION_FAILED",
        message: "revision 3 is not the draft that waits for review; read the skill again",
      }),
    );
    await user.click(within(dialog).getByRole("button", { name: "Send back" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(await screen.findByText(/revision 3 is not the draft that waits for review/)).toBeVisible();
    expect(within(await bar()).getByText(/^Revision 4 was saved after this one/)).toBeVisible();
  });

  // Fails if the focus is left on the page's body once a decision made the page read
  // again: the button pressed is gone with the answer it was drawn from.
  it("hands the focus on after a decision", async () => {
    const user = userEvent.setup();
    render(
      <main id="main">
        <Skills />
      </main>,
    );
    const decision = await bar();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));

    // A refusal: the Decision section is drawn again, and its heading takes the focus.
    vi.mocked(decideSkill).mockRejectedValueOnce(
      new ApiError({ status: 409, code: "PRECONDITION_FAILED", message: "this revision was saved by a newer build" }),
    );
    await user.click(publishButton(decision) as HTMLElement);
    await screen.findByText(/this revision was saved by a newer build/);
    await waitFor(() => expect(screen.getByRole("heading", { level: 2, name: "Decision" })).toHaveFocus());

    // A publish that lands leaves no decision on the revision: the page's heading.
    const again = await bar();
    await waitFor(() => expect(live(publishButton(again))).toBe(true));
    reads(() => ({ ...PUBLISHED, revision: 3, history: [...(DRAFT.history ?? [])], open_draft: null }));
    await user.click(publishButton(again) as HTMLElement);
    await waitFor(() => expect(screen.queryByRole("region", { name: "Decision" })).toBeNull());
    await waitFor(() => expect(screen.getByRole("heading", { level: 1, name: "deploy-notes" })).toHaveFocus());
  });

  // Fails if the review of an archived skill's latest revision, asked for on that
  // revision's own page, drops the focus: no read follows, and the button pressed gives
  // way to the decision.
  it("keeps the focus in the section when a review starts without a read", async () => {
    reads(() => ({
      ...DRAFT,
      state: "archived",
      revision_state: "rejected",
      open_draft: null,
      history: [
        ...(DRAFT.history ?? []),
        { act: "reject", revision: 3, actor: "human:erin", at: "2026-01-02 04:00:00", note: "Names the wrong tag." },
        { act: "archive", revision: 2, actor: "human:erin", at: "2026-01-03 00:00:00" },
      ],
    }));
    render(<Skills />);
    const decision = await bar();
    const pageReads = () => vi.mocked(getSkill).mock.calls.filter((call) => call[2]?.history).length;
    const before = pageReads();
    await userEvent.click(within(decision).getByRole("button", { name: "Review revision 3 to publish" }));
    await waitFor(() => expect(screen.getByRole("heading", { level: 2, name: "Decision" })).toHaveFocus());
    expect(publishButton(await bar())).not.toBeNull();
    expect(pageReads()).toBe(before);
  });

  // Fails if the sentence is missing when the revision drawn names an operation the server
  // does not serve, is shown when it names none, or keeps a person from publishing.
  it("names the unknown operations above Publish", async () => {
    reads(() => ({ ...DRAFT, operations: NAMED }));
    const { container, unmount } = render(<Skills />);
    const decision = await bar();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));
    const sentence = within(decision).getByText(/^Names 2 operations this server does not serve:/);
    expect(sentence).toHaveTextContent(
      "Names 2 operations this server does not serve: tracker.no_such, loom_missing_tool. " +
        "A session that follows this skill is told to call them. The Checks tab lists every operation it names.",
    );
    // Under the reach panel and above Publish.
    const reach = within(decision).getByRole("region", { name: "Who can read this namespace" });
    expect(reach.compareDocumentPosition(sentence) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    const publish = publishButton(decision) as HTMLElement;
    expect(sentence.compareDocumentPosition(publish) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(await axeViolations(container)).toEqual([]);
    await userEvent.click(publish);
    await waitFor(() => expect(vi.mocked(decideSkill)).toHaveBeenCalledTimes(1));
    unmount();

    // One name reads as one.
    reads(() => ({ ...DRAFT, operations: NAMED.slice(0, 2) }));
    const one = render(<Skills />);
    expect(await within(await bar()).findByText(/^Names 1 operation this server does not serve:/)).toHaveTextContent(
      "Names 1 operation this server does not serve: tracker.no_such. A session that follows this skill is told to call it.",
    );
    one.unmount();

    // A revision whose every name the server serves, and one that names none.
    for (const operations of [NAMED.slice(0, 1), []]) {
      reads(() => ({ ...DRAFT, operations }));
      const none = render(<Skills />);
      const drawn = await bar();
      await waitFor(() => expect(live(publishButton(drawn))).toBe(true));
      expect(within(drawn).queryByText(/does not serve/)).toBeNull();
      none.unmount();
    }
  });

  // Fails if the Decision section says nothing of the names the build holds that a session
  // on MCP cannot call, counts an unknown name (it has its own line) or an answer that
  // says nothing of MCP, words one as many, or keeps a person from publishing.
  it("counts the operations MCP does not serve above Publish", async () => {
    const op = (name: string, mcp?: string, known = true): SkillOperation => ({
      name,
      kind: "op",
      known,
      path: "",
      line: 0,
      ...(mcp === undefined ? {} : { required_role: known ? "ADMIN" : "", mcp, toolsets: [] }),
    });
    const served = op("memory.search", "tool");
    reads(() => ({ ...DRAFT, operations: [served, op("admin/token.mint", "none"), op("erasure.run", "none")] }));
    const { container, unmount } = render(<Skills />);
    const decision = await bar();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));
    const sentence = within(decision).getByText("2 named operations are not served over MCP. See the Checks tab.");
    const publish = publishButton(decision) as HTMLElement;
    expect(sentence.compareDocumentPosition(publish) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(await axeViolations(container)).toEqual([]);
    await userEvent.click(publish);
    await waitFor(() => expect(vi.mocked(decideSkill)).toHaveBeenCalledTimes(1));
    unmount();

    reads(() => ({ ...DRAFT, operations: [served, op("admin/token.mint", "none")] }));
    const one = render(<Skills />);
    expect(
      await within(await bar()).findByText("1 named operation is not served over MCP. See the Checks tab."),
    ).toBeInTheDocument();
    one.unmount();

    // Every name served, a name the build does not hold, and an answer without the field.
    for (const operations of [
      [served, op("memory.health", "loom_op")],
      [op("tracker.no_such", "", false)],
      [op("memory.search")],
    ]) {
      reads(() => ({ ...DRAFT, operations }));
      const none = render(<Skills />);
      const drawn = await bar();
      await waitFor(() => expect(live(publishButton(drawn))).toBe(true));
      expect(within(drawn).queryByText(/not served over MCP/)).toBeNull();
      none.unmount();
    }
  });

  // Fails if a publish whose answer names an operation the server does not serve says
  // only that it published, or if one whose answer names none says more than that.
  it.each<{ answered: string; operations?: SkillOperation[]; said: string }>([
    {
      answered: "two names it does not serve",
      operations: NAMED,
      said: "Published revision 3 of deploy-notes. It names 2 operations this server does not serve.",
    },
    {
      answered: "one name it does not serve",
      operations: NAMED.slice(0, 2),
      said: "Published revision 3 of deploy-notes. It names 1 operation this server does not serve.",
    },
    { answered: "only names it serves", operations: NAMED.slice(0, 1), said: "Published revision 3 of deploy-notes" },
    // A server one release behind answers no `operations`.
    { answered: "no operations field", said: "Published revision 3 of deploy-notes" },
  ])("says so in the toast of a publish: $answered", async ({ operations, said }) => {
    vi.mocked(decideSkill).mockResolvedValueOnce({
      revision: 3,
      state: "published",
      revision_state: "published",
      published_revision: 3,
      ...(operations ? { operations } : {}),
    });
    render(
      <>
        <Skills />
        <ToastViewport />
      </>,
    );
    const decision = await bar();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));
    await userEvent.click(publishButton(decision) as HTMLElement);
    const toasts = document.querySelector("[data-toast-viewport]") as HTMLElement;
    expect((await within(toasts).findByText(/^Published revision 3/)).textContent).toBe(said);
  });

  // Fails if the reach list in the Decision section and the one in the Archive
  // confirmation carry one id: the second region is then named by the first one's heading.
  it("names the reach apart in the decision and in the Archive confirmation", async () => {
    const user = userEvent.setup();
    render(<Skills />);
    const decision = await bar();
    await within(decision).findByRole("list", { name: "Who can read this namespace" });
    await user.click(screen.getByRole("button", { name: "Archive…" }));
    const dialog = await screen.findByRole("dialog", { name: "Archive deploy-notes?" });
    await within(dialog).findByRole("list", { name: "Who can read this namespace" });

    // The open dialog hides the page behind it from the accessibility tree.
    const headings = screen.getAllByRole("heading", { level: 3, name: "Who can read this namespace", hidden: true });
    expect(headings).toHaveLength(2);
    expect(new Set(headings.map((h) => h.id)).size).toBe(2);
    for (const heading of headings) expect(document.querySelectorAll(`[id="${heading.id}"]`)).toHaveLength(1);
    expect(within(dialog).getByRole("region", { name: "Who can read this namespace" })).toBeVisible();
  });

  const NO_OTHER_ADMIN =
    "No other administrator of ns holds a grant, so this draft may have nobody to publish it. Grant the admin role to a second person; an administrator whose token carries the role can publish it now.";
  const SIGN_IN_OFF =
    "Nobody can publish this draft: the server runs without sign-in, so no caller is a person. Turn sign-in on.";
  const historyReads = () => vi.mocked(getSkill).mock.calls.filter((call) => call[2]?.history).length;

  // Fails if the sentence or the control is absent, or if the code takes Publish or Send
  // back away: it reads grants only, and the server alone decides who publishes.
  it("says no other administrator holds a grant and opens the members dialog", async () => {
    reads(() => ({ ...DRAFT, no_publisher: "no_other_admin" }));
    const user = userEvent.setup();
    const { container } = render(<Skills />);
    const decision = await bar();
    expect(within(decision).getByText(NO_OTHER_ADMIN)).toBeVisible();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));
    expect(live(within(decision).getByRole("button", { name: "Send back" }))).toBe(true);
    const members = within(decision).getByRole("button", { name: "Members…" });
    expect(live(members)).toBe(true);
    expect(await axeViolations(container)).toEqual([]);
    await user.click(members);
    // The dialog is loaded on first use, and that load and the accessibility scan can take
    // longer than the defaults.
    expect(await screen.findByRole("dialog", { name: /Members of ns/ }, { timeout: 10_000 })).toBeInTheDocument();
  }, 20_000);

  // Fails if a writer, who cannot grant a role, loses the control or finds it live, or is
  // told nothing of why it does nothing.
  it("keeps Members visible with its reason for a user who does not administer the namespace", async () => {
    useStore.setState({
      whoami: { ...person("alice", ["viewer"]), namespaces: ["ns"] },
      myNamespaces: [grant("ns", "writer")],
    });
    reads(() => ({ ...DRAFT, no_publisher: "no_other_admin" }));
    render(<Skills />);
    const decision = await bar();
    expect(within(decision).getByText(NO_OTHER_ADMIN)).toBeVisible();
    const members = within(decision).getByRole("button", { name: "Members…" });
    await waitFor(() => expect(members).toHaveAccessibleDescription("Only an administrator of ns grants roles."));
    expect(live(members)).toBe(false);
    await userEvent.click(members);
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  // Fails if the line stays after a second administrator was granted in the dialog: the
  // page must read the skill again when the dialog closes.
  it("reads the skill again when the members dialog closes", async () => {
    let code = "no_other_admin";
    reads(() => ({ ...DRAFT, no_publisher: code }));
    const user = userEvent.setup();
    render(<Skills />);
    await user.click(within(await bar()).getByRole("button", { name: "Members…" }));
    const dialog = await screen.findByRole("dialog", { name: /Members of ns/ });
    const before = historyReads();
    // A second administrator holds a grant from here on.
    code = "";
    await user.click(within(dialog).getByRole("button", { name: "Close" }));
    await waitFor(() => expect(historyReads()).toBe(before + 1));
    await waitFor(() => expect(screen.queryByText(NO_OTHER_ADMIN)).toBeNull());
    const again = await bar();
    expect(within(again).queryByRole("button", { name: "Members…" })).toBeNull();
    await waitFor(() => expect(live(publishButton(again))).toBe(true));
  });

  // Fails if a server without sign-in prints its own line and the field's sentence both,
  // or offers Members where no grant helps.
  it("prints the sign-in sentence once", async () => {
    useStore.setState({ whoami: { authenticated: false } });
    reads(() => ({ ...DRAFT, no_publisher: "sign_in_off" }));
    render(<Skills />);
    const decision = await bar();
    const publish = publishButton(decision);
    expect(live(publish)).toBe(false);
    if (publish) await waitFor(() => expect(publish).toHaveAccessibleDescription(SIGN_IN_OFF));
    expect(decision.textContent?.split(SIGN_IN_OFF)).toHaveLength(2);
    expect(decision.textContent).not.toContain("stay drafts");
    expect(within(decision).queryByRole("button", { name: "Members…" })).toBeNull();
  });

  /** The original a fork of `ns/deploy-notes` records, with the hash of the text copied. */
  const original = (sha: string) => ({ namespace: "platform", name: "deploy-notes", revision: 5, content_sha256: sha });

  // Fails if a reviewer is not told that a forked draft was edited since, so publishes it
  // as the original's text.
  it("warns beside Publish when the draft changed since it was forked", async () => {
    reads(() => ({ ...DRAFT, forked: true, forked_from: original("f".repeat(64)) }));
    const { container } = render(<Skills />);
    const decision = await bar();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));
    const warning = within(decision).getByText(/^Changed since it was forked from/);
    expect(warning).toHaveTextContent(
      "Changed since it was forked from platform/deploy-notes, revision 5. Review it as this namespace's own text.",
    );
    const publish = publishButton(decision) as HTMLElement;
    expect(warning.compareDocumentPosition(publish) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails if a fork that still holds the original's text, a fork whose original the server
  // withholds, or a draft that is no fork carries the warning.
  it("shows no warning for a draft that is the original's text", async () => {
    for (const lineage of [{ forked: true, forked_from: original(DRAWN) }, { forked: true, forked_from: null }, {}]) {
      reads(() => ({ ...DRAFT, ...lineage }));
      const { unmount } = render(<Skills />);
      const decision = await bar();
      await waitFor(() => expect(live(publishButton(decision))).toBe(true));
      expect(within(decision).queryByText(/Changed since it was forked/)).toBeNull();
      expect(within(decision).queryByText(/Review it as this namespace's own text/)).toBeNull();
      unmount();
    }
  });
  const BLOCKED =
    "This draft cannot be published: evidence it names no longer exists. Save it again without that evidence.";
  const entry = (position: number, available: boolean): SkillEvidenceEntry => ({
    position,
    kind: "memory",
    namespace: "ns",
    id: `0b0e7a52-3c1d-4f6e-9a57-00000000000${position}`,
    available,
  });
  /** What `skill.usage` says of the skill. */
  const usage = (codes: string[]) => ({
    window_days: 30,
    statement: "",
    skills: [
      {
        namespace: "ns",
        name: "deploy-notes",
        published_revision: 2,
        published_at: "2026-01-01 01:00:00",
        fetches: [],
        stale: codes,
        statement: "",
      },
    ],
  });

  // Fails if a draft with an entry the server answered as gone shows no warning above the
  // buttons, if the warning takes Publish away (the server is the judge), or if a draft
  // whose entries all exist is warned about.
  it("says a gone entry blocks the publish", async () => {
    reads(() => ({ ...DRAFT, evidence: [entry(1, true), entry(2, false)], evidence_count: 2 }));
    const { container } = render(<Skills />);
    const decision = await bar();
    const warning = await within(decision).findByText(BLOCKED);
    expect(warning).toBeVisible();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));
    expect(warning.compareDocumentPosition(publishButton(decision) as HTMLElement)).toBe(
      Node.DOCUMENT_POSITION_FOLLOWING,
    );
    expect(await axeViolations(container)).toEqual([]);
    cleanup();

    reads(() => ({ ...DRAFT, evidence: [entry(1, true), entry(2, true)], evidence_count: 2 }));
    render(<Skills />);
    const clear = await bar();
    await waitFor(() => expect(live(publishButton(clear))).toBe(true));
    expect(within(clear).queryByText(BLOCKED)).toBeNull();
  });

  // Fails if a reviewer who is answered none of the gone entries is not warned from the
  // usage report's code, or if the code, which speaks of the open draft alone, warns on a
  // draft a newer revision replaced.
  it("says so from the usage code when the entry is withheld", async () => {
    const withheld = { evidence: [], evidence_count: 1, evidence_withheld: true };
    reads(() => ({ ...DRAFT, ...withheld }));
    vi.mocked(skillUsage).mockResolvedValue(usage(["draft_evidence_gone"]));
    render(<Skills />);
    const decision = await bar();
    expect(await within(decision).findByText(BLOCKED)).toBeVisible();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));
    cleanup();

    // Revision 3 is no longer the open draft: the code is about revision 4.
    reads(() => ({ ...MOVED, ...withheld }));
    render(<Skills />);
    const moved = await bar();
    expect(await within(moved).findByText(/Revision 4 was saved after this one/)).toBeVisible();
    expect(await screen.findByText("Draft evidence gone")).toBeVisible();
    expect(within(moved).queryByText(BLOCKED)).toBeNull();
    cleanup();

    // No code: nothing says the withheld entry is gone.
    reads(() => ({ ...DRAFT, ...withheld }));
    vi.mocked(skillUsage).mockResolvedValue(usage([]));
    render(<Skills />);
    const quiet = await bar();
    await waitFor(() => expect(live(publishButton(quiet))).toBe(true));
    expect(within(quiet).queryByText(BLOCKED)).toBeNull();
  });

  // Fails if the bar's own warning is drawn beside the server's refusal for evidence (the
  // fact would be said twice), if Publish is disabled after it, or if the decision is sent
  // a second time without a press.
  it("shows the server's refusal once and keeps Publish enabled", async () => {
    const said =
      "This revision names evidence that no longer exists (entry 2). Whoever saved it could read every entry then. Ask a contributor (carol, bob) to save the revision again without that evidence, then publish the new revision.";
    reads(() => ({ ...DRAFT, evidence: [entry(1, true), entry(2, false)], evidence_count: 2 }));
    const user = userEvent.setup();
    render(<Skills />);
    const decision = await bar();
    expect(await within(decision).findByText(BLOCKED)).toBeVisible();
    await waitFor(() => expect(live(publishButton(decision))).toBe(true));
    const before = vi.mocked(getSkill).mock.calls.filter((call) => call[2]?.history).length;

    vi.mocked(decideSkill).mockRejectedValueOnce(
      new ApiError({
        status: 409,
        code: "PRECONDITION_FAILED",
        message: said,
        detail: { reason: "evidence_unavailable", positions: [2], contributors: ["carol", "bob"] },
      }),
    );
    await user.click(publishButton(decision) as HTMLElement);

    // The server's words, which name the positions, the contributors and what to do.
    expect(await screen.findByText(/names evidence that no longer exists \(entry 2\)/)).toBeVisible();
    await waitFor(() =>
      expect(vi.mocked(getSkill).mock.calls.filter((call) => call[2]?.history).length).toBe(before + 1),
    );
    const again = await bar();
    await waitFor(() => expect(live(publishButton(again))).toBe(true));
    expect(within(again).getByRole("alert")).toHaveTextContent(/Ask a contributor \(carol, bob\)/);
    expect(within(again).queryByText(BLOCKED)).toBeNull();
    expect(vi.mocked(decideSkill)).toHaveBeenCalledTimes(1);

    // Any other refusal leaves the bar's warning where it was.
    vi.mocked(decideSkill).mockRejectedValueOnce(
      new ApiError({ status: 409, code: "PRECONDITION_FAILED", message: "this revision was saved by a newer build" }),
    );
    await user.click(publishButton(again) as HTMLElement);
    expect(await screen.findByText(/saved by a newer build/)).toBeVisible();
    expect(await within(await bar()).findByText(BLOCKED)).toBeVisible();
    expect(vi.mocked(decideSkill)).toHaveBeenCalledTimes(2);
  });
});
