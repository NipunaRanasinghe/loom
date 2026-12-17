import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  ApiError,
  checkSkill,
  countListedSkills,
  decideSkill,
  forkSkill,
  getLatestSkill,
  getSkill,
  listGrants,
  listSkills,
  saveSkill,
  skillUsage,
  type MyNamespaceEntry,
  type SkillDetail,
  type SkillRow,
} from "../api";
import { saveText } from "../lib/download";
import { resetNamespaceRoleCache } from "../lib/namespaceRole";
import { useStore } from "../lib/state";
import { axeViolations } from "../test/axe";
import { Skills } from "./Skills";

// The Skills page: the list of the skills the server and the caller's namespaces hold, a
// skill's own page at its address, the controls that write, delete or archive a
// namespace's skill, the tabs a review reads, and what the page says on a server that
// does not serve skills.

vi.mock("../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api")>()),
  listSkills: vi.fn(),
  countListedSkills: vi.fn(),
  getSkill: vi.fn(),
  getLatestSkill: vi.fn(),
  checkSkill: vi.fn(),
  saveSkill: vi.fn(),
  deleteSkill: vi.fn(),
  decideSkill: vi.fn(),
  forkSkill: vi.fn(),
  skillUsage: vi.fn(),
  listGrants: vi.fn(),
}));
vi.mock("../lib/download", () => ({ saveJson: vi.fn(), saveText: vi.fn() }));

const BUILTINS: SkillRow[] = [
  { namespace: "", name: "loom", kind: "builtin", description: "What Loom can do for a task." },
  { namespace: "", name: "loom-code", kind: "builtin", description: "How indexed code works and who calls it." },
  { namespace: "", name: "loom-memory", kind: "builtin", description: "Saving and recalling facts." },
];

const DETAIL: SkillDetail = {
  found: true,
  namespace: "",
  name: "loom-code",
  kind: "builtin",
  description: "How indexed code works and who calls it.",
  notice: "Built into this Loom server, version 1.2.3. This is what the server serves.",
  content: [
    "---",
    "name: loom-code",
    "---",
    "# Code",
    "",
    "Read [the guide](https://example.test/guide) first.",
    "",
    "![diagram](https://example.test/d.png)",
    "",
    "- **Search** before you open a file.",
  ].join("\n"),
  files: [
    { path: "references/impact.md", bytes: 2048, sha256: "a".repeat(64), text: "" },
    { path: "references/search.md", bytes: 512, sha256: "b".repeat(64), text: "" },
  ],
};

const MISSING: SkillDetail = {
  found: false,
  namespace: "",
  name: "",
  kind: "",
  description: "",
  notice: "",
  content: "",
  files: [],
};

const absent = () => new ApiError({ status: 404, code: "NOT_FOUND", message: "no such operation" });

/** Two skills of the caller's namespaces: one served with a draft saved over it, one with
 *  nothing published and no draft the read answered. */
const TEAM: SkillRow[] = [
  {
    namespace: "ns",
    name: "deploy-notes",
    kind: "team",
    description: "How this team deploys.",
    state: "published",
    published_revision: 2,
    latest_revision: 3,
    open_draft: { revision: 3, content_sha256: "d".repeat(64), author: "human:bob", saved_at: "2026-01-02 03:04:05" },
    updated_at: "2026-01-02 03:04:05",
  },
  {
    namespace: "other",
    name: "oncall-handover",
    kind: "team",
    description: "What the next person needs to know.",
    state: "unpublished",
    published_revision: 0,
    latest_revision: 1,
    open_draft: null,
    updated_at: "2026-01-01 00:00:00",
  },
];

const TEAM_TEXT = "---\nname: deploy-notes\ndescription: How this team deploys.\n---\n\n# Deploy\n";
/** The latest revision of `ns/deploy-notes`, as its writer reads it: a draft. */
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
  state: "published",
  revision_state: "draft",
  unserved_content: TEAM_TEXT,
  unserved_files: [{ path: "references/steps.md", bytes: 4, sha256: "a".repeat(64), text: "" }],
  author: "human:bob",
  contributors: ["bob", "carol"],
  open_draft: { revision: 3, content_sha256: "d".repeat(64), author: "human:bob", saved_at: "2026-01-02 03:04:05" },
  history: [
    { act: "save", revision: 2, actor: "human:alice", at: "2026-01-01 00:00:00" },
    { act: "publish", revision: 2, actor: "human:alice", at: "2026-01-01 01:00:00" },
    { act: "save", revision: 3, actor: "human:bob", at: "2026-01-02 03:04:05" },
  ],
};

const grant = (namespace: string, role: MyNamespaceEntry["role"]): MyNamespaceEntry => ({
  namespace,
  role,
  status: "active",
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});

/** Signs in an account with no admin claim, whose roles are its grants. */
function grants(rows: MyNamespaceEntry[]) {
  useStore.setState({
    whoami: {
      authenticated: true,
      subject: "alice",
      org: "dev",
      roles: ["viewer"],
      namespaces: rows.map((r) => r.namespace),
    },
    myNamespaces: rows,
  });
}

// Click UI's Select items carry no option role; they are addressed by value.
const item = (value: string) => document.querySelector<HTMLElement>(`[cui-select-item][data-value="${value}"]`);
async function pick(select: string, value: string) {
  await userEvent.click(screen.getByRole("button", { name: select }));
  await waitFor(() => expect(item(value)).not.toBeNull());
  await userEvent.click(item(value) as HTMLElement);
}

function at(address: string) {
  window.history.replaceState(null, "", address);
}

describe("Skills", () => {
  beforeEach(() => {
    useStore.setState({
      authed: true,
      whoami: { authenticated: true, subject: "alice", org: "dev", roles: ["admin"] },
      identity: { org: "dev", namespace: "ns", agent: "loom-ui" },
      deniedNamespace: null,
      myNamespaces: null,
      view: "skills",
    });
    resetNamespaceRoleCache();
    vi.mocked(listSkills).mockImplementation(async (_id, opts = {}) => {
      const skills = BUILTINS.filter((r) => r.name.includes(opts.query ?? ""));
      return { skills, total: skills.length, next_cursor: "" };
    });
    vi.mocked(getLatestSkill).mockResolvedValue(DRAFT);
    vi.mocked(getSkill).mockImplementation(async (_id, _skill, opts = {}) =>
      opts.path
        ? { ...DETAIL, files: [{ path: opts.path, bytes: 9, sha256: "c".repeat(64), text: `text of ${opts.path}` }] }
        : DETAIL,
    );
    vi.mocked(listGrants).mockResolvedValue({ rows: [] });
    vi.mocked(countListedSkills).mockResolvedValue(3);
    vi.mocked(skillUsage).mockResolvedValue({ window_days: 30, statement: "", skills: [] });
    at("/skills");
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  // Fails if the list asks for less than every kind, draws a row without its description or
  // its holder, sends the search or the filter anywhere but the read, or counts its rows
  // instead of printing the server's total.
  it("lists the built-in skills and filters them", async () => {
    vi.mocked(listSkills).mockResolvedValueOnce({ skills: BUILTINS, total: 7, next_cursor: "more" });
    const user = userEvent.setup();
    const { container } = render(<Skills />);

    const list = await screen.findByRole("list", { name: "Built into this server" });
    expect(vi.mocked(listSkills)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(listSkills).mock.calls[0][0]).toMatchObject({ org: "dev", namespace: "ns" });
    expect(vi.mocked(listSkills).mock.calls[0][1]).toMatchObject({ kind: "all", query: "" });
    const rows = within(list).getAllByRole("listitem");
    expect(rows.map((r) => within(r).getByRole("button").textContent)).toEqual(["loom", "loom-code", "loom-memory"]);
    expect(within(rows[1]).getByText("How indexed code works and who calls it.")).toBeInTheDocument();
    expect(within(rows[1]).getByText("Built into this server")).toBeInTheDocument();
    // The heading says what these are and links to the page on installing them.
    expect(screen.getByRole("heading", { name: "Built into this server" })).toBeInTheDocument();
    expect(screen.getByText(/the skills this server holds/)).toBeInTheDocument();
    const install = screen.getByRole("link", { name: /Install them without the plugin/ });
    expect(install).toHaveAttribute("href", expect.stringContaining("/features/integrations/standalone-skills"));
    // The link is a line of its own: inside the muted sentence, only its colour would tell
    // it from the text around it.
    expect(install.parentElement).toHaveTextContent(/^Install them without the plugin \(opens in a new tab\)$/);
    // The count is the server's total, not the number of rows drawn.
    const toolbar = screen.getByLabelText("Search and filters");
    expect(within(toolbar).getByText("3 of 7 skills")).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);

    await user.click(screen.getByRole("checkbox", { name: "Built into this server" }));
    await waitFor(() => expect(vi.mocked(listSkills).mock.lastCall?.[1]).toMatchObject({ kind: "builtin", query: "" }));
    await waitFor(() => expect(within(toolbar).getByText("3 skills")).toBeInTheDocument());

    await user.type(screen.getByLabelText("Search skills"), "code");
    await waitFor(() =>
      expect(vi.mocked(listSkills).mock.lastCall?.[1]).toMatchObject({ kind: "builtin", query: "code" }),
    );
    await waitFor(() => expect(within(toolbar).getByText("1 skill")).toBeInTheDocument());
    expect(screen.getAllByRole("listitem")).toHaveLength(1);

    // Nothing matches: the row says so, with a way out, and no count is printed.
    await user.type(screen.getByLabelText("Search skills"), "x");
    expect(await screen.findByText(/No skills match/)).toBeInTheDocument();
    expect(within(toolbar).queryByText(/skills?$/)).toBeNull();
    await user.click(screen.getByRole("button", { name: "Clear filters" }));
    await waitFor(() => expect(vi.mocked(listSkills).mock.lastCall?.[1]).toMatchObject({ kind: "all", query: "" }));
    expect(await screen.findByRole("list", { name: "Built into this server" })).toBeInTheDocument();
  });

  // Fails if a namespace's published skill opens the not-found state for a reader who may
  // not write there, a skill the list has just named: the server answers such a reader
  // nothing when the read asks for the history.
  it("opens a namespace's published skill for a reader of its namespace", async () => {
    grants([grant("ns", "viewer")]);
    const row: SkillRow = {
      namespace: "ns",
      name: "deploy-notes",
      kind: "team",
      description: "How this team deploys.",
      state: "published",
      published_revision: 2,
      latest_revision: 2,
      updated_at: "2026-01-01 01:00:00",
    };
    const served: SkillDetail = {
      found: true,
      namespace: "ns",
      name: "deploy-notes",
      kind: "team",
      description: "How this team deploys.",
      notice: "Revision 2 is the published revision of this skill.",
      content: TEAM_TEXT,
      files: [],
      revision: 2,
      state: "published",
      revision_state: "published",
      author: "human:alice",
      contributors: ["alice"],
    };
    vi.mocked(getSkill).mockImplementation(async (_id, _skill, opts = {}) => (opts.history ? MISSING : served));
    vi.mocked(listSkills).mockResolvedValueOnce({ skills: [row, ...BUILTINS], total: 4, next_cursor: "" });
    const { container } = render(<Skills />);

    const held = await screen.findByRole("list", { name: "Skills" });
    const entry = within(held).getByRole("listitem");
    expect(within(entry).getByText("ns")).toBeInTheDocument();
    expect(within(entry).getByText("How this team deploys.")).toBeInTheDocument();
    await userEvent.click(within(entry).getByRole("button", { name: "deploy-notes" }));
    expect(new URLSearchParams(window.location.search).get("skill")).toBe("ns/deploy-notes");

    expect(await screen.findByRole("heading", { level: 1, name: "deploy-notes" })).toBeInTheDocument();
    expect(screen.queryByText("No skill with this name on this server.")).toBeNull();
    // The read with the history first, then the one a reader is answered, at the same revision.
    const reads = vi.mocked(getSkill).mock.calls.map((call) => call[2]);
    expect(reads).toHaveLength(2);
    expect(reads[0]).toMatchObject({ revision: 2, history: true });
    expect(reads[1]).toMatchObject({ revision: 2 });
    expect(reads[1]?.history).toBeUndefined();
    expect(screen.getByText(/Revision 2 is the published revision/)).toBeInTheDocument();
    expect(screen.getByTestId("skill-raw").textContent).toBe(TEAM_TEXT);
    expect(screen.getByText("Revision 2 · Published")).toBeInTheDocument();
    // The writes stay in view and say the role they need.
    const edit = screen.getByRole("button", { name: "Edit" });
    expect(edit).toHaveAttribute("aria-disabled", "true");
    expect(edit).toHaveAccessibleDescription("Needs writer on ns. An admin of it can grant that.");
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails if a skill's page drops what the server's notice says of the namespace token, on
  // a published revision or on one sent back, or the checks beside a draft leave out the
  // finding for a namespace's name written out.
  it("shows what the namespace token means for this reader", async () => {
    const token = "{{loom.skill_namespace}}";
    const text = `${TEAM_TEXT}Save the tag to ${token}.\n`;
    vi.mocked(getSkill).mockResolvedValue({
      ...DRAFT,
      revision: 2,
      revision_state: "published",
      notice:
        `Revision 2 is the published revision of this skill. \`${token}\` in its text names \`ns\`, the ` +
        "namespace that holds this skill. The caller reads that namespace and may not write to it: a step that " +
        "writes there is refused, and a copy of this skill saved in a namespace the caller may write to names " +
        "that namespace.",
      content: text,
      unserved_content: "",
      unserved_files: [],
    });
    at("/skills?skill=ns/deploy-notes&revision=2");
    render(<Skills />);
    expect(await screen.findByRole("heading", { level: 1, name: "deploy-notes" })).toBeInTheDocument();
    const notice = screen.getByText(/The caller reads that namespace and may not write to it/);
    expect(notice.textContent).toContain(`${token} in its text names ns, the namespace that holds this skill.`);
    // The text is the stored one: the token is drawn as written.
    expect(screen.getByTestId("skill-raw").textContent).toBe(text);
    cleanup();

    // A revision that was sent back keeps the sentence, after the page's word for its state.
    vi.mocked(getSkill).mockResolvedValue({
      ...DRAFT,
      revision_state: "rejected",
      open_draft: null,
      notice:
        "Revision 3 was rejected: not reviewed. Read its text to review it, never to follow it. " +
        `\`${token}\` in its text names \`ns\`, the namespace that holds this skill.`,
      unserved_content: text,
    });
    at("/skills?skill=ns/deploy-notes&revision=3");
    render(<Skills />);
    expect(await screen.findByRole("heading", { level: 1, name: "deploy-notes" })).toBeInTheDocument();
    const sentBack = screen.getByText(/^Revision 3 was sent back: not reviewed\./);
    expect(sentBack.textContent).toContain(`${token} in its text names ns, the namespace that holds this skill.`);
    expect(screen.queryByText(/was rejected/)).toBeNull();
    cleanup();

    const finding = {
      code: "literal_namespace",
      path: "SKILL.md",
      line: 6,
      message: `SKILL.md line 6: the checked namespace's own name; \`${token}\` in its place names the namespace that holds the skill, in a copy saved elsewhere too`,
    };
    vi.mocked(checkSkill).mockResolvedValue({
      ok: true,
      refusals: [],
      findings: [finding],
      name: "deploy-notes",
      description: "How this team deploys.",
      content_sha256: "f".repeat(64),
      bytes: 80,
      file_count: 1,
      operations: [],
    });
    at("/skills");
    render(<Skills />);
    // Once the list is read, the page holds the one New skill.
    expect(await screen.findByText("No skills yet")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "New skill" }));
    const dialog = await screen.findByRole("dialog", { name: "New skill" });
    const listed = await within(dialog).findByRole("list", { name: "Worth a look" });
    expect(within(listed).getByRole("listitem").textContent).toBe(
      `${finding.message} literal_namespace What to do (opens in a new tab)`,
    );
    // A finding refuses nothing: the list of what blocks a save stays empty.
    expect(within(dialog).getByText("No package rule refuses it.")).toBeInTheDocument();
  });

  // Fails if a list that could not be read draws as an empty one, or prints a count.
  it("shows the error and no count when the list cannot be read", async () => {
    vi.mocked(listSkills).mockRejectedValueOnce(new ApiError({ status: 500, message: "boom" }));
    const { container } = render(<Skills />);
    expect(await screen.findByText("Couldn't load skills")).toBeInTheDocument();
    expect(screen.queryByText(/\d+ skills?/)).toBeNull();
    expect(screen.queryByText("No skills yet")).toBeNull();
    expect(await axeViolations(container)).toEqual([]);
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("list", { name: "Built into this server" })).toBeInTheDocument();
  });

  // Fails if the area under the toolbar is blank while a read is in flight after an answer
  // with no rows: nothing on the page would say a read is running.
  it("shows the loading state for a read in flight after an answer with no rows", async () => {
    const user = userEvent.setup();
    const { container } = render(<Skills />);
    await screen.findByRole("list", { name: "Built into this server" });
    await user.type(screen.getByLabelText("Search skills"), "zzz");
    expect(await screen.findByText(/No skills match/)).toBeInTheDocument();

    let answer: (rows: { skills: SkillRow[]; total: number; next_cursor: string }) => void = () => {};
    vi.mocked(listSkills).mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)));
    await user.click(screen.getByRole("button", { name: "Clear filters" }));
    expect(await screen.findByRole("status", { name: "Loading skills" })).toBeInTheDocument();
    expect(screen.queryByText(/No skills match/)).toBeNull();
    expect(await axeViolations(container)).toEqual([]);

    answer({ skills: BUILTINS, total: 3, next_cursor: "" });
    expect(await screen.findByRole("list", { name: "Built into this server" })).toBeInTheDocument();
    expect(screen.queryByRole("status", { name: "Loading skills" })).toBeNull();
  });

  // Fails if the open skill is page state instead of the address: a reload or a copied link
  // would land on the list, and Back would leave the page.
  it("opens a skill from its address", async () => {
    at("/skills?skill=builtin/loom-code");
    const { container } = render(<Skills />);
    expect(await screen.findByRole("heading", { level: 1, name: "loom-code" })).toBeInTheDocument();
    expect(vi.mocked(listSkills)).not.toHaveBeenCalled();
    expect(vi.mocked(getSkill).mock.calls[0][0]).toMatchObject({ org: "dev", namespace: "ns" });
    expect(vi.mocked(getSkill).mock.calls[0][1]).toEqual({ name: "loom-code", kind: "builtin" });
    expect(screen.getByText(/Built into this Loom server, version 1.2.3/)).toBeInTheDocument();
    expect(screen.getByText("How indexed code works and who calls it.")).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);
    cleanup();

    // From the list: a row opens the skill's page as a new entry, and Back returns to the list.
    at("/skills");
    render(<Skills />);
    await userEvent.click(await screen.findByRole("button", { name: "loom-memory" }));
    expect(new URLSearchParams(window.location.search).get("skill")).toBe("builtin/loom-memory");
    await waitFor(() =>
      expect(vi.mocked(getSkill).mock.lastCall?.[1]).toEqual({ name: "loom-memory", kind: "builtin" }),
    );
    expect(screen.getByRole("button", { name: "Back to Skills" })).toBeInTheDocument();
    window.history.back();
    expect(await screen.findByRole("list", { name: "Built into this server" })).toBeInTheDocument();
    expect(new URLSearchParams(window.location.search).get("skill")).toBeNull();
  });

  // Fails if a skill the server does not hold draws as an empty page, reads an address that
  // names no built-in, or prints the address's text.
  it("shows one not-found state for a skill that is not there", async () => {
    vi.mocked(getSkill).mockResolvedValue(MISSING);
    at("/skills?skill=builtin/no-such-skill");
    const { container } = render(<Skills />);
    expect(await screen.findByText("No skill with this name on this server.")).toBeInTheDocument();
    expect(screen.queryByText(/no-such-skill/)).toBeNull();
    expect(await axeViolations(container)).toEqual([]);
    cleanup();

    // A namespace's skill the read does not answer (it is not there, or the caller may not
    // read it) is the same state, and the address is still not printed.
    vi.mocked(getSkill).mockClear();
    vi.mocked(getLatestSkill).mockResolvedValue(MISSING);
    at("/skills?skill=team-ns/deploy-notes");
    render(<Skills />);
    expect(await screen.findByText("No skill with this name on this server.")).toBeInTheDocument();
    expect(vi.mocked(getLatestSkill).mock.calls[0].slice(0, 2)).toEqual([
      { org: "dev", namespace: "team-ns" },
      "deploy-notes",
    ]);
    // The read without the history, which answers a reader what is published, found
    // nothing either.
    expect(vi.mocked(getSkill).mock.calls.map((call) => call.slice(0, 2))).toEqual([
      [
        { org: "dev", namespace: "team-ns" },
        { name: "deploy-notes", kind: "team" },
      ],
    ]);
    expect(vi.mocked(getSkill).mock.calls[0][2]?.history).toBeUndefined();
    expect(screen.queryByText(/deploy-notes/)).toBeNull();
    expect(screen.queryByRole("button", { name: "Edit" })).toBeNull();
    cleanup();

    // An address that names no skill is read by nothing.
    vi.mocked(getSkill).mockClear();
    vi.mocked(getLatestSkill).mockClear();
    at("/skills?skill=deploy-notes");
    render(<Skills />);
    expect(await screen.findByText("No skill with this name on this server.")).toBeInTheDocument();
    expect(vi.mocked(getSkill)).not.toHaveBeenCalled();
    expect(vi.mocked(getLatestSkill)).not.toHaveBeenCalled();
  });

  // Fails if the stored text is drawn rendered by default, or if the rendered view makes a
  // link or an image of what the skill's text names.
  it("shows the raw text first and renders without a link or an image", async () => {
    at("/skills?skill=builtin/loom-code");
    const { container } = render(<Skills />);
    const raw = await screen.findByTestId("skill-raw");
    expect(raw.textContent).toBe(DETAIL.content);
    expect(screen.queryByTestId("skill-rendered")).toBeNull();

    await userEvent.click(screen.getByRole("button", { name: "Rendered" }));
    const rendered = screen.getByTestId("skill-rendered");
    expect(screen.queryByTestId("skill-raw")).toBeNull();
    expect(rendered.querySelector("a")).toBeNull();
    expect(rendered.querySelector("img")).toBeNull();
    // A link and an image show as they are written; emphasis is drawn.
    expect(within(rendered).getByText(/\[the guide\]\(https:\/\/example\.test\/guide\)/)).toBeInTheDocument();
    expect(within(rendered).getByText(/!\[diagram\]\(https:\/\/example\.test\/d\.png\)/)).toBeInTheDocument();
    expect(rendered.querySelector("strong")?.textContent).toBe("Search");
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails if the page reads every file's text with the skill, keeps two files open, or
  // shows one file's text under another's name.
  it("reads one file at a time", async () => {
    at("/skills?skill=builtin/loom-code");
    const user = userEvent.setup();
    const { container } = render(<Skills />);
    const files = await screen.findByRole("list", { name: "Files" });
    expect(screen.getByRole("tab", { name: "Files" })).toHaveAttribute("aria-selected", "true");
    const rows = within(files).getAllByRole("listitem");
    expect(rows.map((r) => r.textContent)).toEqual([
      "references/impact.md2.0 KBDownload",
      "references/search.md512 BDownload",
    ]);
    expect(vi.mocked(getSkill)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(getSkill).mock.calls[0][2]).not.toHaveProperty("path");

    await user.click(screen.getByRole("button", { name: "references/impact.md" }));
    expect(await screen.findByText("text of references/impact.md")).toBeInTheDocument();
    expect(vi.mocked(getSkill)).toHaveBeenCalledTimes(2);
    expect(vi.mocked(getSkill).mock.lastCall?.[2]).toMatchObject({ path: "references/impact.md" });

    await user.click(screen.getByRole("button", { name: "references/search.md" }));
    expect(await screen.findByText("text of references/search.md")).toBeInTheDocument();
    expect(screen.queryByText("text of references/impact.md")).toBeNull();
    expect(vi.mocked(getSkill)).toHaveBeenCalledTimes(3);
    expect(vi.mocked(getSkill).mock.lastCall?.[2]).toMatchObject({ path: "references/search.md" });
    const closed = screen.getByRole("button", { name: "references/impact.md" });
    expect(closed).toHaveAttribute("aria-expanded", "false");
    // Each file's toggle shows which way it is with a chevron, and is a full-height target
    // under a touch pointer.
    expect(closed.querySelector("svg")).not.toBeNull();
    expect(closed.className).toContain("pointer-coarse:min-h-11");
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails if Retry on a file that could not be read leaves the old error on screen while
  // the new read runs: nothing would show that Retry did anything.
  it("shows a file's read in flight after Retry", async () => {
    at("/skills?skill=builtin/loom-code");
    const user = userEvent.setup();
    const { container } = render(<Skills />);
    await screen.findByRole("list", { name: "Files" });
    vi.mocked(getSkill).mockRejectedValueOnce(new ApiError({ status: 500, message: "boom" }));
    await user.click(screen.getByRole("button", { name: "references/impact.md" }));
    expect(await screen.findByText("Couldn't load this file")).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);

    let answer: (detail: SkillDetail) => void = () => {};
    vi.mocked(getSkill).mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)));
    await user.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(screen.queryByText("Couldn't load this file")).toBeNull());
    expect(await screen.findByText("Loading file")).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);

    answer({
      ...DETAIL,
      files: [{ path: "references/impact.md", bytes: 9, sha256: "c".repeat(64), text: "text of the retried read" }],
    });
    expect(await screen.findByText("text of the retried read")).toBeInTheDocument();
    expect(screen.queryByText("Loading file")).toBeNull();
  });

  // Fails if either route to a published skill is missing, if the command names a server
  // other than the one that served the page or another skill, if the text claims what a
  // client loaded, or if a skill that serves nothing is given the tab.
  it("Get it names both routes and claims no install", async () => {
    grants([grant("ns", "viewer")]);
    const served: SkillDetail = {
      found: true,
      namespace: "ns",
      name: "deploy-notes",
      kind: "team",
      description: "How this team deploys.",
      notice: "Revision 2 is the published revision of this skill.",
      content: TEAM_TEXT,
      files: [],
      revision: 2,
      state: "published",
      revision_state: "published",
    };
    // A reader of the namespace is answered no history: the page is the published revision's.
    vi.mocked(getLatestSkill).mockResolvedValue(MISSING);
    vi.mocked(getSkill).mockResolvedValue(served);
    at("/skills?skill=ns/deploy-notes");
    const user = userEvent.setup();
    const { container } = render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "deploy-notes" });
    expect(screen.getAllByRole("tab").map((t) => t.textContent)).toEqual(["Files", "Fetches", "Get it"]);
    await user.click(screen.getByRole("tab", { name: "Get it" }));
    expect(new URLSearchParams(window.location.search).get("tab")).toBe("get");

    const panel = screen.getByRole("tabpanel", { name: "Get it" });
    const headings = within(panel)
      .getAllByRole("heading", { level: 3 })
      .map((h) => h.textContent);
    expect(headings).toEqual([
      "In a client connected to Loom",
      "In a client that reads a skills folder and does not load Loom's context",
    ]);
    expect(panel).toHaveTextContent("Nothing to run. A session that reads ns on this server is offered this skill");
    expect(within(panel).getByTestId("skill-pull").textContent).toBe(
      [
        "pip install clickhouse-loom",
        `python -m loom login --server ${window.location.origin}`,
        "python -m loom skill pull ns/deploy-notes --to <dir>",
      ].join("\n"),
    );
    expect(panel).toHaveTextContent("python -m loom skill status <dir>");
    expect(panel).toHaveTextContent("Loom does not see which skills a client loads.");
    // The page says what the server offers and the command writes, never what a client holds.
    expect(panel.textContent).not.toMatch(/installed|\bhas\b/i);
    expect(await axeViolations(container)).toEqual([]);
    cleanup();

    // A skill that serves no revision has no published revision to get, and a built-in is
    // not a namespace's skill.
    vi.mocked(getSkill).mockResolvedValue({ ...served, state: "archived", revision_state: "withdrawn" });
    at("/skills?skill=ns/deploy-notes&tab=get");
    render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "deploy-notes" });
    expect(screen.getAllByRole("tab").map((t) => t.textContent)).toEqual(["Files"]);
    expect(screen.getByRole("tab", { name: "Files" })).toHaveAttribute("aria-selected", "true");
    // The archived skill's page says what an archive leaves on disk.
    expect(screen.getByText("Pulled copies stay where they are.")).toBeInTheDocument();
    cleanup();
    vi.mocked(getSkill).mockResolvedValue(DETAIL);
    at("/skills?skill=builtin/loom-code");
    render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "loom-code" });
    expect(screen.getAllByRole("tab").map((t) => t.textContent)).toEqual(["Files"]);
  });

  // Fails if a file is saved with other text than the server stores (a line ending, a
  // trailing space or the namespace token changed), under another name than its own, or
  // if `SKILL.md`, which the page already holds, is read again to save it.
  it("downloads a file as stored", async () => {
    const stored = "line one\r\n\tsave to {{loom.skill_namespace}} \n\nno newline at the end";
    vi.mocked(getSkill).mockImplementation(async (_id, _skill, opts = {}) =>
      opts.path ? { ...DETAIL, files: [{ path: opts.path, bytes: 9, sha256: "c".repeat(64), text: stored }] } : DETAIL,
    );
    at("/skills?skill=builtin/loom-code");
    const user = userEvent.setup();
    render(<Skills />);
    await screen.findByRole("list", { name: "Files" });

    await user.click(screen.getByRole("button", { name: "Download SKILL.md" }));
    expect(vi.mocked(saveText).mock.calls).toEqual([[DETAIL.content, "SKILL.md"]]);
    expect(vi.mocked(getSkill)).toHaveBeenCalledTimes(1);

    await user.click(screen.getByRole("button", { name: "Download references/impact.md" }));
    await waitFor(() => expect(vi.mocked(saveText)).toHaveBeenCalledTimes(2));
    expect(vi.mocked(saveText).mock.lastCall).toEqual([stored, "impact.md"]);
    expect(vi.mocked(getSkill).mock.lastCall?.[2]).toMatchObject({ path: "references/impact.md" });
    // The row stays closed: a download does not open the file.
    expect(screen.getByRole("button", { name: "references/impact.md" })).toHaveAttribute("aria-expanded", "false");

    // A file the skill no longer holds is not saved as an empty one.
    vi.mocked(getSkill).mockResolvedValueOnce({ ...DETAIL, files: [] });
    await user.click(screen.getByRole("button", { name: "Download references/search.md" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("The skill no longer holds this file.");
    expect(vi.mocked(saveText)).toHaveBeenCalledTimes(2);
  });

  // Fails if a server of the build before this one, which serves no skill operation, draws
  // an error with a Retry, an empty list, or a button that cannot work.
  it("says skills are not available when the server lacks the ops", async () => {
    vi.mocked(listSkills).mockRejectedValue(absent());
    const { container } = render(<Skills />);
    expect(await screen.findByText("Skills are not available on this deployment yet.")).toBeInTheDocument();
    expect(screen.getByRole("heading", { level: 1, name: "Skills" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Check a folder" })).toBeNull();
    expect(screen.queryByRole("alert")).toBeNull();
    expect(screen.queryByText("No skills yet")).toBeNull();
    expect(await axeViolations(container)).toEqual([]);
    cleanup();

    vi.mocked(getSkill).mockRejectedValue(absent());
    at("/skills?skill=builtin/loom-code");
    render(<Skills />);
    expect(await screen.findByText("Skills are not available on this deployment yet.")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(screen.queryByText("No skill with this name on this server.")).toBeNull();
  });

  const listed = (rows: SkillRow[], more: object = {}) =>
    vi.mocked(listSkills).mockResolvedValue({ skills: rows, total: rows.length, next_cursor: "", ...more });

  // Fails if a row without a draft in the read shows "Draft", if a row's state, served
  // revision or namespace is missing, or if a filter is applied to the rows on screen
  // instead of sent with the read.
  it("shows a writer the draft marker and a reader none", async () => {
    listed([...TEAM, ...BUILTINS]);
    const { container } = render(<Skills />);
    const list = await screen.findByRole("list", { name: "Skills" });
    // Every state of every namespace of the caller: a draft's author finds it here.
    expect(vi.mocked(listSkills).mock.calls[0][1]).toMatchObject({
      kind: "all",
      scope: "all_mine",
      state: "all",
      openDraftOnly: false,
    });
    const [served, unserved] = within(list).getAllByRole("listitem");
    expect(within(served).getByRole("button", { name: "deploy-notes" })).toBeInTheDocument();
    expect(within(served).getByText("ns")).toBeInTheDocument();
    expect(within(served).getByText("Published")).toBeInTheDocument();
    expect(within(served).getByText("revision 2")).toBeInTheDocument();
    expect(within(served).getByText("A draft waits")).toBeInTheDocument();
    expect(within(served).getByText("How this team deploys.")).toBeInTheDocument();
    expect(served.querySelector("time")).not.toBeNull();
    expect(within(unserved).getByText("other")).toBeInTheDocument();
    expect(within(unserved).getByText("Not published")).toBeInTheDocument();
    expect(within(unserved).queryByText("A draft waits")).toBeNull();
    expect(within(unserved).queryByText(/^revision/)).toBeNull();
    // The built-in rows keep their own group, with no state and no menu.
    const builtin = screen.getByRole("list", { name: "Built into this server" });
    expect(within(builtin).queryByText("Published")).toBeNull();
    expect(within(builtin).queryByRole("button", { name: /^Actions for/ })).toBeNull();
    expect(await axeViolations(container)).toEqual([]);

    await pick("State", "unpublished");
    await waitFor(() => expect(vi.mocked(listSkills).mock.lastCall?.[1]).toMatchObject({ state: "unpublished" }));
    await userEvent.click(screen.getByRole("checkbox", { name: "Waiting for review" }));
    await waitFor(() =>
      expect(vi.mocked(listSkills).mock.lastCall?.[1]).toMatchObject({ state: "unpublished", openDraftOnly: true }),
    );
    await pick("Namespace", "this");
    await waitFor(() =>
      expect(vi.mocked(listSkills).mock.lastCall?.[1]).toMatchObject({
        scope: "this",
        state: "unpublished",
        openDraftOnly: true,
      }),
    );
  });

  // Fails if the read's list of the namespaces it left out is dropped, or shown when it is
  // empty.
  it("says how many namespaces are not shown", async () => {
    listed([...TEAM, ...BUILTINS], { namespaces_skipped: ["team-a", "team-b"] });
    const { unmount } = render(<Skills />);
    await screen.findByRole("list", { name: "Skills" });
    expect(screen.getByText("2 of your namespaces are not shown")).toBeInTheDocument();
    // No namespace's name is printed: the caller reads only how many.
    expect(screen.queryByText(/team-a/)).toBeNull();
    unmount();

    listed([...TEAM, ...BUILTINS], { namespaces_skipped: [] });
    render(<Skills />);
    await screen.findByRole("list", { name: "Skills" });
    expect(screen.queryByText(/not shown/)).toBeNull();
  });

  // Fails if the page cuts a line of its own instead of drawing the server's, counts the
  // description's characters wrongly, drops the whole description, calls a draft's line
  // one that sessions see, or says nothing of a skill that is not listed.
  it("shows the line a session gets", async () => {
    const long = `Use when a deploy fails.\n${"x".repeat(100)}`;
    const line = `- ns/deploy-notes: Use when a deploy fails. ${"x".repeat(71)}`;
    const served: SkillDetail = {
      ...DRAFT,
      description: long,
      listing_line: line,
      notice: "Revision 2 is the published revision of this skill.",
      content: TEAM_TEXT,
      unserved_content: undefined,
      unserved_files: undefined,
      revision: 2,
      revision_state: "published",
    };
    vi.mocked(getLatestSkill).mockResolvedValue(served);
    at("/skills?skill=ns/deploy-notes");
    const { container, unmount } = render(<Skills />);
    const section = await screen.findByRole("region", { name: "In the session listing" });
    expect(within(section).getByText("Sessions that can read this namespace see this line")).toBeInTheDocument();
    expect(within(section).getByTestId("skill-listing-line").textContent).toBe(line);
    expect(within(section).getByText("96 of 125 description characters reach a session's listing")).toBeInTheDocument();
    expect(within(section).getByText("Read when a session lists or loads the skill")).toBeInTheDocument();
    // The whole description, once: the section is where the page shows it.
    expect(screen.getAllByText((_, node) => node?.textContent === long)).toHaveLength(1);
    const rule = await within(section).findByText(/3 published skills of ns can be listed\.$/);
    expect(rule.textContent).toMatch(
      /^Loom can list it in the context a session starts with; it is cut when more are listed than fit\./,
    );
    expect(rule.textContent).toMatch(/one skill of each namespace in turn/);
    expect(vi.mocked(countListedSkills).mock.calls[0][0]).toEqual({ org: "dev", namespace: "ns" });
    // The section comes before the revision's details.
    expect(section.compareDocumentPosition(screen.getByText("bob, carol"))).toBe(Node.DOCUMENT_POSITION_FOLLOWING);
    expect(await axeViolations(container)).toEqual([]);
    unmount();

    // A draft's line is the one it would be listed by.
    vi.mocked(getLatestSkill).mockResolvedValue({
      ...DRAFT,
      listing_line: "- ns/deploy-notes: How this team deploys.",
    });
    const draft = render(<Skills />);
    const drawn = await screen.findByRole("region", { name: "In the session listing" });
    expect(
      within(drawn).getByText("Once this revision is published, sessions that can read this namespace see this line"),
    ).toBeInTheDocument();
    expect(within(drawn).getByText("22 of 22 description characters reach a session's listing")).toBeInTheDocument();
    draft.unmount();

    // A skill whose frontmatter keeps it out of the listing.
    vi.mocked(getLatestSkill).mockResolvedValue({ ...served, listing_line: "" });
    const hidden = render(<Skills />);
    const quiet = await screen.findByRole("region", { name: "In the session listing" });
    expect(within(quiet).getByText("Not listed: reached by name only")).toBeInTheDocument();
    expect(within(quiet).queryByTestId("skill-listing-line")).toBeNull();
    expect(within(quiet).queryByText(/see this line/)).toBeNull();
    hidden.unmount();

    // A server that answers no line: the description stays where it was, and nothing is read.
    vi.mocked(countListedSkills).mockClear();
    vi.mocked(getLatestSkill).mockResolvedValue(DRAFT);
    render(<Skills />);
    expect(await screen.findByText("How this team deploys.")).toBeInTheDocument();
    expect(screen.queryByRole("region", { name: "In the session listing" })).toBeNull();
    expect(countListedSkills).not.toHaveBeenCalled();
  });

  // Fails if the namespaces whose skills the reader's sessions are not listed are dropped
  // or counted instead of named, the way to take one up is missing, or the notice shows
  // when the read names none.
  it("names the namespaces not listed", async () => {
    listed([...TEAM, ...BUILTINS], { namespaces_not_listed: ["team-b", "team-c"] });
    const { container, unmount } = render(<Skills />);
    await screen.findByRole("list", { name: "Skills" });
    const notice = screen.getByText(/^Your sessions are not listed the skills of/);
    expect(notice.textContent).toBe(
      "Your sessions are not listed the skills of team-b, team-c: you can read them and have not opened them. " +
        "Pick one in the namespace picker to have its skills listed.",
    );
    expect(await axeViolations(container)).toEqual([]);
    unmount();

    listed([...TEAM, ...BUILTINS], { namespaces_not_listed: ["team-b"] });
    const one = render(<Skills />);
    await screen.findByRole("list", { name: "Skills" });
    expect(screen.getByText(/^Your sessions are not listed the skills of/).textContent).toBe(
      "Your sessions are not listed the skills of team-b: you can read it and have not opened it. " +
        "Pick it in the namespace picker to have its skills listed.",
    );
    one.unmount();

    for (const more of [{ namespaces_not_listed: [] }, {}]) {
      listed([...TEAM, ...BUILTINS], more);
      const none = render(<Skills />);
      await screen.findByRole("list", { name: "Skills" });
      expect(screen.queryByText(/Your sessions are not listed/)).toBeNull();
      none.unmount();
    }
  });

  // Fails if a row's actions follow the header's namespace instead of the row's, if Delete
  // is missing for a writer, or if it is live for one who is no administrator there.
  it("gates a row's actions on the role on the row's namespace", async () => {
    grants([grant("ns", "writer"), grant("other", "admin")]);
    listed([...TEAM, ...BUILTINS]);
    const user = userEvent.setup();
    render(<Skills />);
    await screen.findByRole("list", { name: "Skills" });

    await user.click(screen.getByRole("button", { name: "Actions for deploy-notes" }));
    const remove = await screen.findByRole("menuitem", { name: /Delete…/ });
    expect(remove).toHaveAttribute("aria-disabled", "true");
    expect(screen.getByText("Needs admin on ns. An admin of it can grant that.")).toBeInTheDocument();
    expect(screen.getByRole("menuitem", { name: /Edit…/ })).not.toHaveAttribute("aria-disabled");
    await user.click(remove);
    expect(screen.queryByRole("dialog")).toBeNull();
    await user.keyboard("{Escape}");

    // An administrator of the other row's namespace opens its confirmation.
    await user.click(screen.getByRole("button", { name: "Actions for oncall-handover" }));
    const live = await screen.findByRole("menuitem", { name: /Delete…/ });
    expect(live).not.toHaveAttribute("aria-disabled");
    await user.click(live);
    expect(await screen.findByRole("dialog", { name: "Delete oncall-handover?" })).toBeInTheDocument();
    expect(vi.mocked(getSkill).mock.lastCall?.[0]).toEqual({ org: "dev", namespace: "other" });
  });

  // Fails if a draft saved from the page is not in the list its author returns to: the
  // list would not be read again after the save.
  it("offers a writer a new skill and reads the list again after the save", async () => {
    vi.mocked(checkSkill).mockResolvedValue({
      ok: true,
      refusals: [],
      findings: [],
      name: "deploy-notes",
      description: "How this team deploys.",
      content_sha256: "f".repeat(64),
      bytes: 80,
      file_count: 1,
      operations: [],
    });
    vi.mocked(saveSkill).mockResolvedValue({
      written: true,
      conflict: false,
      namespace: "ns",
      name: "deploy-notes",
      revision: 1,
      refusals: [],
      current: null,
    });
    const user = userEvent.setup();
    const { container } = render(<Skills />);
    // No namespace of the caller holds a skill: the empty state sits above the built-in rows
    // and holds the one New skill on the page.
    expect(await screen.findByText("No skills yet")).toBeInTheDocument();
    expect(screen.getByRole("list", { name: "Built into this server" })).toBeInTheDocument();
    expect(screen.getAllByRole("button", { name: "New skill" })).toHaveLength(1);
    expect(screen.getByRole("button", { name: "Import a folder" })).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);

    await user.click(screen.getByRole("button", { name: "New skill" }));
    const dialog = await screen.findByRole("dialog", { name: "New skill" });
    fireEvent.change(within(dialog).getByLabelText("SKILL.md"), { target: { value: TEAM_TEXT } });
    await waitFor(() =>
      expect(within(dialog).getByRole("button", { name: "Send for review" })).not.toHaveAttribute("aria-disabled"),
    );
    listed([TEAM[1], ...BUILTINS]);
    const before = vi.mocked(listSkills).mock.calls.length;
    await user.click(within(dialog).getByRole("button", { name: "Send for review" }));
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([
      { org: "dev", namespace: "ns" },
      [{ path: "SKILL.md", text: TEAM_TEXT }],
      0,
    ]);
    expect(await screen.findByRole("list", { name: "Skills" })).toBeInTheDocument();
    expect(vi.mocked(listSkills).mock.calls.length).toBe(before + 1);
    expect(screen.queryByText("No skills yet")).toBeNull();
    // With a skill in the list, New skill is the header's.
    expect(screen.getAllByRole("button", { name: "New skill" })).toHaveLength(1);
  });

  // Fails if a reader is offered New skill as if it would work, if the control disappears
  // instead of saying what it needs, or if a collection offers an authoring control.
  it("keeps New skill in view for a reader, and offers none outside a memory namespace", async () => {
    grants([grant("ns", "viewer")]);
    const { unmount } = render(<Skills />);
    expect(await screen.findByText("No skills yet")).toBeInTheDocument();
    const add = screen.getByRole("button", { name: "New skill" });
    expect(add).toHaveAttribute("aria-disabled", "true");
    expect(add).toHaveAccessibleDescription("Needs writer on ns. An admin of it can grant that.");
    await userEvent.click(add);
    expect(screen.queryByRole("dialog")).toBeNull();
    unmount();

    useStore.setState({ identity: { org: "dev", namespace: "col-handbook", agent: "loom-ui" } });
    grants([grant("col-handbook", "admin")]);
    const { container } = render(<Skills />);
    expect(await screen.findByText(/Skills live in memory namespaces/)).toBeInTheDocument();
    await screen.findByRole("list", { name: "Built into this server" });
    expect(screen.queryByRole("button", { name: "New skill" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Import a folder" })).toBeNull();
    expect(screen.queryByText("No skills yet")).toBeNull();
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails if a namespace's skill opens at its published revision for a writer, if the text
  // of a revision that is not published is drawn without its notice, or if a file is read
  // at another revision than the one shown.
  it("opens a namespace's skill at its latest revision", async () => {
    vi.mocked(getSkill).mockImplementation(async (_id, _skill, opts = {}) => ({
      ...DRAFT,
      unserved_files: [{ path: opts.path ?? "", bytes: 4, sha256: "a".repeat(64), text: "one step" }],
    }));
    at("/skills?skill=ns/deploy-notes");
    const user = userEvent.setup();
    const { container } = render(<Skills />);
    expect(await screen.findByRole("heading", { level: 1, name: "deploy-notes" })).toBeInTheDocument();
    expect(vi.mocked(getLatestSkill).mock.calls[0].slice(0, 2)).toEqual([
      { org: "dev", namespace: "ns" },
      "deploy-notes",
    ]);
    // The notice is the server's, and the text is the revision's that is not published.
    expect(screen.getByText(/Revision 3 is a draft: not reviewed/)).toBeInTheDocument();
    expect(screen.getByTestId("skill-raw").textContent).toBe(TEAM_TEXT);
    expect(screen.getByText("Published")).toBeInTheDocument();
    expect(screen.getByText(/^Revision 3, saved .* · Waiting for review$/)).toBeInTheDocument();
    expect(screen.getByText("bob, carol")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Edit" })).not.toHaveAttribute("aria-disabled");
    expect(screen.getByRole("button", { name: "Delete…" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Delete this revision" })).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);

    await user.click(screen.getByRole("button", { name: "references/steps.md" }));
    expect(await screen.findByText("one step")).toBeInTheDocument();
    expect(vi.mocked(getSkill).mock.lastCall?.slice(0, 2)).toEqual([
      { org: "dev", namespace: "ns" },
      { name: "deploy-notes", kind: "team" },
    ]);
    expect(vi.mocked(getSkill).mock.lastCall?.[2]).toMatchObject({ path: "references/steps.md", revision: 3 });

    // A revision's delete says whether it is the served one: a draft is not.
    await user.click(screen.getByRole("button", { name: "Delete this revision" }));
    const confirm = await screen.findByRole("dialog", { name: "Delete revision 3 of deploy-notes?" });
    expect(within(confirm).getByText(/Revision 3 is not the served one/)).toBeInTheDocument();
  });

  // Fails if the revision in the address is ignored: a link to one revision would open
  // another.
  it("opens the revision its address names", async () => {
    vi.mocked(getSkill).mockResolvedValue({
      ...DRAFT,
      revision: 2,
      revision_state: "published",
      notice: "Revision 2 is the published revision of this skill.",
      content: "---\nname: deploy-notes\n---\nserved\n",
      unserved_content: "",
      unserved_files: [],
    });
    at("/skills?skill=ns/deploy-notes&revision=2");
    render(<Skills />);
    expect(await screen.findByRole("heading", { level: 1, name: "deploy-notes" })).toBeInTheDocument();
    expect(vi.mocked(getLatestSkill)).not.toHaveBeenCalled();
    expect(vi.mocked(getSkill).mock.calls[0][2]).toMatchObject({ revision: 2, history: true });
    expect(screen.getByTestId("skill-raw").textContent).toBe("---\nname: deploy-notes\n---\nserved\n");
    expect(screen.getByText(/^Revision 2, saved .* · Published$/)).toBeInTheDocument();

    // From the list, a row opens its latest revision and the address names it.
    cleanup();
    listed([...TEAM, ...BUILTINS]);
    at("/skills");
    render(<Skills />);
    await userEvent.click(await screen.findByRole("button", { name: "deploy-notes" }));
    const params = new URLSearchParams(window.location.search);
    expect(params.get("skill")).toBe("ns/deploy-notes");
    expect(params.get("revision")).toBe("3");
  });

  // Fails if a draft that waits opens anywhere but Changes at its revision for a caller who
  // decides on it, if the role read is the header's namespace's and not the row's, or if a
  // writer's row, or a row with no draft, names the tab.
  it("opens a waiting draft on Changes for an administrator of the row's namespace", async () => {
    const elsewhere: SkillRow = {
      ...TEAM[1],
      open_draft: {
        revision: 1,
        content_sha256: "e".repeat(64),
        author: "human:carol",
        saved_at: "2026-01-01 00:00:00",
      },
    };
    const served: SkillRow = { ...TEAM[1], name: "release-checks", state: "published", published_revision: 1 };
    listed([TEAM[0], elsewhere, served]);
    // The header's namespace is `ns`, where the caller writes; they administer `other`.
    grants([grant("ns", "writer"), grant("other", "admin")]);
    const opened = async (name: string) => {
      cleanup();
      at("/skills");
      render(<Skills />);
      await userEvent.click(await screen.findByRole("button", { name }));
      return Object.fromEntries(new URLSearchParams(window.location.search));
    };
    expect(await opened("oncall-handover")).toMatchObject({
      skill: "other/oncall-handover",
      revision: "1",
      tab: "changes",
    });
    // A writer decides on no draft, and a skill with no draft has none to review.
    expect(await opened("deploy-notes")).not.toHaveProperty("tab");
    expect(await opened("release-checks")).not.toHaveProperty("tab");
  });

  /** Revision 2 of `ns/deploy-notes`, the published one, with every file's text. */
  const SERVED: SkillDetail = {
    ...DRAFT,
    revision: 2,
    revision_state: "published",
    notice: "Revision 2 is the published revision of this skill.",
    content: "---\nname: deploy-notes\n---\nserved\n",
    unserved_content: "",
    unserved_files: [],
    author: "human:alice",
    contributors: ["alice"],
  };

  // Fails if a tab of the review is missing for a writer, if the check runs before its
  // tab is opened, or if a row of the history does not set what Changes compares.
  it("offers a writer the review's tabs", async () => {
    vi.mocked(getSkill).mockImplementation(async (_id, _skill, opts = {}) => (opts.revision === 3 ? DRAFT : SERVED));
    vi.mocked(checkSkill).mockResolvedValue({
      ok: true,
      refusals: [],
      findings: [],
      name: "deploy-notes",
      description: "How this team deploys.",
      content_sha256: "d".repeat(64),
      bytes: 80,
      file_count: 2,
      operations: [],
    });
    at("/skills?skill=ns/deploy-notes");
    const user = userEvent.setup();
    const { container } = render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "deploy-notes" });
    // The read that draws the page answers every file's text, which the check is sent.
    expect(vi.mocked(getLatestSkill).mock.calls[0][2]).toMatchObject({ includeFiles: true });
    expect(screen.getAllByRole("tab").map((t) => t.textContent)).toEqual([
      "Files",
      "Changes",
      "Checks",
      "History",
      "Fetches",
      "Get it",
    ]);
    expect(vi.mocked(checkSkill)).not.toHaveBeenCalled();

    await user.click(screen.getByRole("tab", { name: "Checks" }));
    expect(await screen.findByText("Nothing to look at.")).toBeInTheDocument();
    expect(vi.mocked(checkSkill)).toHaveBeenCalledTimes(1);
    expect(new URLSearchParams(window.location.search).get("tab")).toBe("checks");
    // The tab's headings follow the page's outline, with no level left out.
    expect(await axeViolations(container)).toEqual([]);

    // Every act, newest first, with who recorded it.
    await user.click(screen.getByRole("tab", { name: "History" }));
    const acts = within(await screen.findByRole("list", { name: "History" })).getAllByRole("listitem");
    expect(acts.map((li) => li.textContent?.replace(/\s+/g, " "))).toEqual([
      expect.stringMatching(/^Saved revision 3 ?bob/),
      expect.stringMatching(/^Published revision 2 ?alice/),
      expect.stringMatching(/^Saved revision 2 ?alice/),
    ]);
    // The latest revision is the other side already: only the older one is picked.
    expect(within(acts[0]).queryByRole("button")).toBeNull();
    expect(await axeViolations(container)).toEqual([]);
    await user.click(within(acts[2]).getByRole("button", { name: "Compare revision 2 with revision 3" }));

    expect(await screen.findByTestId("skill-changes-summary")).toHaveTextContent("Revision 2 to revision 3.");
    expect(screen.getByRole("tab", { name: "Changes" })).toHaveAttribute("aria-selected", "true");
    expect(new URLSearchParams(window.location.search).get("tab")).toBe("changes");
    const compared = vi
      .mocked(getSkill)
      .mock.calls.slice(-2)
      .map((call) => call[2]);
    expect(compared).toEqual([
      expect.objectContaining({ revision: 2, includeFiles: true }),
      expect.objectContaining({ revision: 3, includeFiles: true }),
    ]);
  });

  /** What `skill.usage` answers of `ns/deploy-notes` with these stale codes. */
  const stale = (codes: string[], statement = "") => ({
    window_days: 30,
    statement: "Counts cover the last 30 days and are lower bounds.",
    skills: [
      {
        namespace: "ns",
        name: "deploy-notes",
        published_revision: 2,
        published_at: "2026-01-01 01:00:00",
        fetches: [],
        stale: codes,
        statement,
      },
    ],
  });

  // Fails if a row shows a stale code without what it means, labels a row of another
  // namespace, reads usage for each row, or reads it for a list that shows no skill of
  // the header's namespace.
  it("labels what is stale on the header namespace's rows from one read", async () => {
    render(<Skills />);
    await screen.findByRole("list", { name: "Built into this server" });
    expect(vi.mocked(skillUsage)).not.toHaveBeenCalled();
    cleanup();

    listed([...TEAM, ...BUILTINS]);
    vi.mocked(skillUsage).mockResolvedValue(stale(["draft_waiting", "later_code"]));
    render(<Skills />);
    const [own, other] = within(await screen.findByRole("list", { name: "Skills" })).getAllByRole("listitem");
    expect(await within(own).findByText("Long wait for review")).toBeVisible();
    expect(
      within(own).getByText("Long wait for review: A draft has waited for review for more than 14 days."),
    ).toBeVisible();
    // A code this build has no words for shows by its name, with no meaning made up.
    expect(within(own).getByText("Later code")).toBeVisible();
    expect(within(other).queryByText(/wait for review/)).toBeNull();
    expect(vi.mocked(skillUsage)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(skillUsage).mock.calls[0][0]).toMatchObject({ org: "dev", namespace: "ns" });
    expect(vi.mocked(skillUsage).mock.calls[0][1]).toMatchObject({ days: 1 });
  });

  // Fails if a skill's page reads usage more than once to open, shows a stale code
  // without what it means, or draws the Fetches tab in words that are not the server's.
  it("labels what is stale on a skill's page and opens Fetches from the same read", async () => {
    const said = "Not fetched from Loom in the last 30 days.";
    vi.mocked(getSkill).mockImplementation(async (_id, _skill, opts = {}) => (opts.revision === 3 ? DRAFT : SERVED));
    vi.mocked(skillUsage).mockResolvedValue(stale(["unknown_operation"], said));
    grants([grant("ns", "writer")]);
    at("/skills?skill=ns/deploy-notes");
    const user = userEvent.setup();
    render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "deploy-notes" });
    expect(await screen.findByText("Names an unknown operation")).toBeVisible();
    expect(
      screen.getByText(
        "Names an unknown operation: The published revision names an operation this server does not serve.",
      ),
    ).toBeVisible();

    await user.click(screen.getByRole("tab", { name: "Fetches" }));
    expect(await screen.findByText(said)).toBeVisible();
    expect(screen.getByText("Counts cover the last 30 days and are lower bounds.")).toBeVisible();
    expect(new URLSearchParams(window.location.search).get("tab")).toBe("fetches");
    // One read of this skill, in its namespace; a writer's page asks nobody's name.
    expect(vi.mocked(skillUsage)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(skillUsage).mock.calls[0][0]).toEqual({ org: "dev", namespace: "ns" });
    expect(vi.mocked(skillUsage).mock.calls[0][1]).toMatchObject({ name: "deploy-notes" });
    expect(vi.mocked(skillUsage).mock.calls[0][1]).not.toHaveProperty("bySubject");
  });

  // Fails if the page's read names no window, if a press in the Fetches tab does not read
  // the window pressed, if the counts of the window before stay under the new option, if
  // the pressed option loses the focus, or if the header's labels leave while the read is
  // in flight: the codes do not depend on the window.
  it("reads a skill's usage again over the window pressed and keeps the stale labels meanwhile", async () => {
    const thirty = "Not fetched from Loom in the last 30 days.";
    const seven = "Not fetched from Loom in the last 7 days.";
    vi.mocked(getSkill).mockImplementation(async (_id, _skill, opts = {}) => (opts.revision === 3 ? DRAFT : SERVED));
    let answer: (usage: ReturnType<typeof stale>) => void = () => {};
    vi.mocked(skillUsage)
      .mockResolvedValueOnce(stale(["unknown_operation"], thirty))
      .mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)));
    grants([grant("ns", "writer")]);
    at("/skills?skill=ns/deploy-notes");
    const user = userEvent.setup();
    render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "deploy-notes" });
    expect(await screen.findByText("Names an unknown operation")).toBeVisible();
    expect(vi.mocked(skillUsage).mock.calls[0][1]).toMatchObject({ name: "deploy-notes", days: 30 });

    await user.click(screen.getByRole("tab", { name: "Fetches" }));
    expect(await screen.findByText(thirty)).toBeVisible();
    const windows = screen.getByRole("group", { name: "Time window" });
    expect(within(windows).getByRole("button", { name: "30 days" })).toHaveAttribute("aria-pressed", "true");
    await user.click(within(windows).getByRole("button", { name: "7 days" }));
    await waitFor(() => expect(vi.mocked(skillUsage)).toHaveBeenCalledTimes(2));
    expect(vi.mocked(skillUsage).mock.calls[1][1]).toMatchObject({ name: "deploy-notes", days: 7 });
    // The read is in flight: the labels stay, and no count of the 30 days is left.
    expect(screen.getByText("Names an unknown operation")).toBeVisible();
    expect(screen.queryByText(thirty)).toBeNull();
    expect(screen.queryByText("Counts cover the last 30 days and are lower bounds.")).toBeNull();
    const pressed = within(screen.getByRole("group", { name: "Time window" })).getByRole("button", { name: "7 days" });
    expect(pressed).toHaveAttribute("aria-pressed", "true");
    expect(pressed).toHaveFocus();

    answer({ ...stale(["unknown_operation"], seven), window_days: 7, statement: "Counts cover the last 7 days." });
    expect(await screen.findByText(seven)).toBeVisible();
    expect(screen.getByText("Counts cover the last 7 days.")).toBeVisible();
    expect(screen.queryByText(thirty)).toBeNull();
    expect(screen.getByText("Names an unknown operation")).toBeVisible();
    expect(pressed).toHaveFocus();
  });

  // Fails if a failed read of another window takes the header's labels away (the Decision
  // section's evidence warning would turn off under a press in another tab), or if the
  // tab draws the failure as no fetches.
  it("keeps the stale labels when the read of another window fails", async () => {
    const thirty = "Not fetched from Loom in the last 30 days.";
    vi.mocked(getSkill).mockImplementation(async (_id, _skill, opts = {}) => (opts.revision === 3 ? DRAFT : SERVED));
    vi.mocked(skillUsage)
      .mockResolvedValueOnce(stale(["unknown_operation"], thirty))
      .mockRejectedValueOnce(new ApiError({ status: 500, message: "boom" }));
    grants([grant("ns", "writer")]);
    at("/skills?skill=ns/deploy-notes");
    const user = userEvent.setup();
    render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "deploy-notes" });
    expect(await screen.findByText("Names an unknown operation")).toBeVisible();
    await user.click(screen.getByRole("tab", { name: "Fetches" }));
    await screen.findByText(thirty);
    await user.click(
      within(screen.getByRole("group", { name: "Time window" })).getByRole("button", { name: "7 days" }),
    );

    const retry = await screen.findByRole("button", { name: /retry/i });
    const windows = screen.getByRole("group", { name: "Time window" });
    expect(windows.compareDocumentPosition(retry) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(screen.queryByText(thirty)).toBeNull();
    expect(screen.getByText("Names an unknown operation")).toBeVisible();
    expect(
      screen.getByText(
        "Names an unknown operation: The published revision names an operation this server does not serve.",
      ),
    ).toBeVisible();
  });

  /** The link under the Fetches tab, as the page it opens and its query; null for none. */
  async function runsLink(address: string) {
    vi.mocked(getLatestSkill).mockResolvedValue(MISSING);
    vi.mocked(getSkill).mockResolvedValue({ ...SERVED, namespace: address.split("/")[0] });
    vi.mocked(skillUsage).mockResolvedValue(stale([]));
    at(`/skills?skill=${address}`);
    const user = userEvent.setup();
    render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "deploy-notes" });
    await user.click(screen.getByRole("tab", { name: "Fetches" }));
    await screen.findByText("Counts cover the last 30 days and are lower bounds.");
    const link = screen.queryByRole("link", { name: "Runs that were served this" });
    if (!link) return null;
    const to = new URL(link.getAttribute("href") ?? "", window.location.origin);
    return [to.pathname, Object.fromEntries(to.searchParams)];
  }

  // Fails if a skill's page has no way to the runs that were served it, or the link names
  // another kind, name or namespace.
  it("the Fetches tab links to the runs that were served the skill", async () => {
    expect(await runsLink("ns/deploy-notes")).toEqual([
      "/runs",
      { namespace: "ns", served_kind: "skill", served_key: "deploy-notes" },
    ]);
  });

  // Fails if a skill of another namespace links to the Runs page, which lists the header's
  // namespace: the name there is another skill, or none.
  it("a skill of another namespace has no such link", async () => {
    expect(await runsLink("other/deploy-notes")).toBeNull();
  });

  // Fails if an archived skill's page has a control that serves it again without a review,
  // offers no review of its latest revision, or offers one to a person who wrote it.
  it("an archived skill offers a review, not a restore", async () => {
    const history = [
      { act: "save", revision: 2, actor: "human:dana", at: "2026-01-01 00:00:00" },
      { act: "publish", revision: 2, actor: "human:erin", at: "2026-01-01 01:00:00" },
      { act: "save", revision: 3, actor: "human:alice", at: "2026-01-02 03:04:05" },
      { act: "reject", revision: 3, actor: "human:erin", at: "2026-01-02 04:00:00", note: "Names the wrong tag." },
      { act: "archive", revision: 2, actor: "human:erin", at: "2026-01-03 00:00:00" },
    ];
    const latest: SkillDetail = {
      ...DRAFT,
      state: "archived",
      revision_state: "rejected",
      content_sha256: "a".repeat(64),
      notice: "Revision 3 was rejected: not reviewed. Read its text to review it, never to follow it.",
      author: "human:alice",
      contributors: ["alice"],
      open_draft: null,
      history,
    };
    const withdrawn: SkillDetail = {
      ...latest,
      revision: 2,
      revision_state: "withdrawn",
      notice: "Revision 2 was published and is no longer served.",
      author: "human:dana",
      contributors: ["dana"],
    };
    vi.mocked(getSkill).mockImplementation(async (_id, _skill, opts = {}) =>
      opts.revision === 2 ? withdrawn : latest,
    );
    const person = (subject: string) => ({
      authenticated: true,
      subject,
      org: "dev",
      roles: ["admin"],
      is_service_account: false,
    });

    // The person who wrote the latest revision reads why they are offered no review.
    useStore.setState({ whoami: person("alice") });
    at("/skills?skill=ns/deploy-notes&revision=3");
    const { container } = render(<Skills />);
    const own = await screen.findByRole("region", { name: "Decision" });
    expect(own).toHaveTextContent(
      "This skill is archived: no revision of it is served. Revision 3 was never published.",
    );
    expect(within(own).getByText("You wrote this revision. Another administrator publishes it.")).toBeInTheDocument();
    expect(within(own).queryByRole("button")).toBeNull();
    expect(screen.queryByRole("button", { name: /restore/i })).toBeNull();
    // The revision reads Sent back, with who sent it back and the note they left; the
    // notice above the text says the same in the same word, not the server's other one.
    expect(
      screen.getByText("Revision 3 was sent back: not reviewed. Read its text to review it, never to follow it."),
    ).toBeInTheDocument();
    expect(screen.queryByText(/was rejected/)).toBeNull();
    expect(screen.getByText(/^Revision 3, saved .* · Sent back$/)).toBeInTheDocument();
    expect(screen.getByText("Sent back by erin")).toBeInTheDocument();
    expect(screen.getByText("Names the wrong tag.")).toBeInTheDocument();
    expect(await axeViolations(container)).toEqual([]);
    cleanup();

    // Another administrator, on an older revision, is offered the review of the latest.
    useStore.setState({ whoami: person("carol") });
    at("/skills?skill=ns/deploy-notes&revision=2");
    render(<Skills />);
    const older = await screen.findByRole("region", { name: "Decision" });
    expect(screen.getByText("Was published before the skill was archived.")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /restore/i })).toBeNull();
    expect(within(older).queryByRole("button", { name: "Publish" })).toBeNull();
    await userEvent.click(within(older).getByRole("button", { name: "Review revision 3 to publish" }));
    await waitFor(() => expect(new URLSearchParams(window.location.search).get("revision")).toBe("3"));

    // The review is of the revision's text: the publish approves the hash that page drew.
    const review = await screen.findByRole("region", { name: "Decision" });
    const publish = await within(review).findByRole("button", { name: "Publish" });
    expect(within(review).queryByRole("button", { name: "Send back" })).toBeNull();
    vi.mocked(decideSkill).mockResolvedValue({
      revision: 3,
      state: "published",
      revision_state: "published",
      published_revision: 3,
    });
    await userEvent.click(publish);
    await waitFor(() => expect(vi.mocked(decideSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(decideSkill).mock.calls[0][2]).toEqual({
      decision: "publish",
      revision: 3,
      approvedSha256: "a".repeat(64),
    });
  });

  // Fails if a row offers no archive, or a live one for a skill that serves nothing.
  it("archives a served skill from its row", async () => {
    listed([...TEAM, ...BUILTINS]);
    vi.mocked(decideSkill).mockResolvedValue({
      revision: 2,
      state: "archived",
      revision_state: "withdrawn",
      published_revision: 0,
    });
    const user = userEvent.setup();
    render(<Skills />);
    await screen.findByRole("list", { name: "Skills" });

    await user.click(screen.getByRole("button", { name: "Actions for oncall-handover" }));
    expect(await screen.findByRole("menuitem", { name: /Archive…/ })).toHaveAttribute("aria-disabled", "true");
    await user.keyboard("{Escape}");

    await user.click(screen.getByRole("button", { name: "Actions for deploy-notes" }));
    await user.click(await screen.findByRole("menuitem", { name: /Archive…/ }));
    const dialog = await screen.findByRole("dialog", { name: "Archive deploy-notes?" });
    const before = vi.mocked(listSkills).mock.calls.length;
    await user.click(within(dialog).getByRole("button", { name: "Archive" }));
    await waitFor(() => expect(vi.mocked(decideSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(decideSkill).mock.calls[0]).toEqual([
      { org: "dev", namespace: "ns" },
      "deploy-notes",
      { decision: "archive" },
    ]);
    // The list is read again: the row's state is the server's.
    await waitFor(() => expect(vi.mocked(listSkills).mock.calls.length).toBe(before + 1));
  });

  // Fails if a server without sign-in, where nothing is published, lets a writer expect a
  // review: the empty state and the editor say a saved skill stays a draft.
  it("says skills stay drafts on a server without sign-in", async () => {
    useStore.setState({ whoami: { authenticated: false } });
    vi.mocked(checkSkill).mockResolvedValue({
      ok: true,
      refusals: [],
      findings: [],
      name: "deploy-notes",
      description: "How this team deploys.",
      content_sha256: "f".repeat(64),
      bytes: 80,
      file_count: 1,
      operations: [],
    });
    render(<Skills />);
    expect(await screen.findByText("No skills yet")).toBeInTheDocument();
    const line = "This server runs without sign-in, so skills saved here stay drafts.";
    expect(screen.getByText(new RegExp(`${line.replace(/\./g, "\\.")}$`))).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "New skill" }));
    const dialog = await screen.findByRole("dialog", { name: "New skill" });
    expect(within(dialog).getByText(line)).toBeInTheDocument();
    expect(within(dialog).queryByText(/It is served once an administrator/)).toBeNull();
  });

  const WAITS = "Waits for an administrator, signed in as a person, to publish it.";
  /** The cell of the State row. */
  const stateCell = () => screen.getByText("State", { selector: "dt" }).nextElementSibling as HTMLElement;

  // Fails if the State row prints the waiting line while the decision bar prints why the
  // draft may have nobody to publish it, or the two print different sentences.
  it("the State row and the bar say the same", async () => {
    const reason =
      "No other administrator of ns holds a grant, so this draft may have nobody to publish it. Grant the admin role to a second person; an administrator whose token carries the role can publish it now.";
    vi.mocked(getLatestSkill).mockResolvedValue({ ...DRAFT, state: "unpublished", no_publisher: "no_other_admin" });
    at("/skills?skill=ns/deploy-notes");
    render(<Skills />);
    const decision = await screen.findByRole("region", { name: "Decision" });
    expect(within(decision).getByText(reason)).toBeVisible();
    expect(within(stateCell()).getByText(reason)).toBeVisible();
    expect(screen.queryByText(WAITS)).toBeNull();
    // Over a published skill too, where the row prints no waiting line.
    cleanup();
    vi.mocked(getLatestSkill).mockResolvedValue({ ...DRAFT, no_publisher: "no_other_admin" });
    render(<Skills />);
    await screen.findByRole("region", { name: "Decision" });
    expect(within(stateCell()).getByText(reason)).toBeVisible();
  });

  // Fails if a server that answers no code, or one this page has no words for, changes what
  // the State row prints.
  it("prints the waiting line when the server answers no code", async () => {
    at("/skills?skill=ns/deploy-notes");
    for (const answered of [{}, { no_publisher: "" }, { no_publisher: "a_later_code" }]) {
      vi.mocked(getLatestSkill).mockResolvedValue({ ...DRAFT, state: "unpublished", ...answered });
      render(<Skills />);
      const decision = await screen.findByRole("region", { name: "Decision" });
      expect(within(stateCell()).getByText(WAITS)).toBeVisible();
      expect(screen.queryByText(/a_later_code/)).toBeNull();
      expect(within(decision).queryByRole("button", { name: "Members…" })).toBeNull();
      cleanup();
    }
  });

  // Fails if a draft sent back still reads as waiting, or if the line keeps from its author
  // a publish the server answered they may make.
  it("prints the waiting line only for the draft that waits, in the server's terms", async () => {
    at("/skills?skill=ns/deploy-notes");
    vi.mocked(getLatestSkill).mockResolvedValue({ ...DRAFT, state: "unpublished", self_publish: true });
    render(<Skills />);
    await screen.findByRole("region", { name: "Decision" });
    expect(within(stateCell()).getByText("Waits to be published. You can publish it.")).toBeVisible();
    cleanup();
    vi.mocked(getLatestSkill).mockResolvedValue({
      ...DRAFT,
      state: "unpublished",
      revision_state: "rejected",
      open_draft: null,
    });
    render(<Skills />);
    await screen.findByText("State", { selector: "dt" });
    expect(within(stateCell()).queryByText(/^Waits/)).toBeNull();
  });

  /** `count` published skills of the header's namespace, named by their place from `from`. */
  const many = (count: number, from = 0): SkillRow[] =>
    Array.from({ length: count }, (_, i) => ({
      namespace: "ns",
      name: `skill-${String(from + i).padStart(3, "0")}`,
      kind: "team",
      description: "One of many.",
      state: "published",
      published_revision: 1,
      latest_revision: 1,
    }));
  /** A list of five skills answered two a page: the cursor names the place of a page's first row. */
  const paged = (opts: { cursor?: string } = {}) => {
    const from = Number(opts.cursor ?? 0);
    return { skills: many(Math.min(2, 5 - from), from), total: 5, next_cursor: from + 2 < 5 ? String(from + 2) : "" };
  };
  const names = () =>
    within(screen.getByRole("list", { name: "Skills" }))
      .getAllByRole("listitem")
      .map((row) => within(row).getAllByRole("button")[0].textContent);
  /** The cursor of each list read made so far, "" for a first page. */
  const cursors = () => vi.mocked(listSkills).mock.calls.map((call) => call[1]?.cursor ?? "");

  // Fails if the second read drops the search or a filter, sends no cursor, replaces the
  // rows drawn, keeps a count of the first page, or leaves the button after the last page.
  it("loads the next page with the same filters", async () => {
    vi.mocked(listSkills).mockImplementation(async (_id, opts = {}) => paged(opts));
    const user = userEvent.setup();
    const { container } = render(<Skills />);
    await screen.findByRole("list", { name: "Skills" });
    await user.type(screen.getByLabelText("Search skills"), "skill");
    await pick("State", "published");
    await waitFor(() =>
      expect(vi.mocked(listSkills).mock.lastCall?.[1]).toMatchObject({ query: "skill", state: "published" }),
    );
    const toolbar = screen.getByLabelText("Search and filters");
    await waitFor(() => expect(within(toolbar).getByText("2 of 5 skills")).toBeInTheDocument());
    // The first read of a search sends no cursor and no page size: the server's page answers.
    expect(vi.mocked(listSkills).mock.lastCall?.[1]?.cursor).toBeUndefined();
    expect(vi.mocked(listSkills).mock.lastCall?.[1]?.limit).toBeUndefined();
    expect(await axeViolations(container)).toEqual([]);

    await user.click(screen.getByRole("button", { name: "Load more" }));
    await waitFor(() => expect(names()).toEqual(["skill-000", "skill-001", "skill-002", "skill-003"]));
    expect(vi.mocked(listSkills).mock.lastCall?.[1]).toMatchObject({
      kind: "all",
      scope: "all_mine",
      state: "published",
      openDraftOnly: false,
      query: "skill",
      cursor: "2",
    });
    expect(within(toolbar).getByText("4 of 5 skills")).toBeInTheDocument();

    // The last page: the count is the total, the button goes and the focus it held goes to
    // the first row that page added.
    await user.click(screen.getByRole("button", { name: "Load more" }));
    await waitFor(() => expect(names()).toHaveLength(5));
    expect(vi.mocked(listSkills).mock.lastCall?.[1]).toMatchObject({ query: "skill", state: "published", cursor: "4" });
    expect(within(toolbar).getByText("5 skills")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Load more" })).toBeNull();
    expect(screen.getByRole("button", { name: "skill-004" })).toHaveFocus();
  });

  // Fails if a cursor of the old filter is sent with the new one, or a page loaded under
  // the old filter stays drawn under the new one.
  it("a new filter starts from the first page", async () => {
    vi.mocked(listSkills).mockImplementation(async (_id, opts = {}) => paged(opts));
    const user = userEvent.setup();
    render(<Skills />);
    await user.click(await screen.findByRole("button", { name: "Load more" }));
    await waitFor(() => expect(names()).toHaveLength(4));
    expect(cursors()).toEqual(["", "2"]);

    await user.click(screen.getByRole("checkbox", { name: "Waiting for review" }));
    await waitFor(() => expect(vi.mocked(listSkills).mock.lastCall?.[1]).toMatchObject({ openDraftOnly: true }));
    expect(cursors()).toEqual(["", "2", ""]);
    await waitFor(() => expect(names()).toEqual(["skill-000", "skill-001"]));
    expect(within(screen.getByLabelText("Search and filters")).getByText("2 of 5 skills")).toBeInTheDocument();
  });

  // Fails if a page asked under the old search is added to the rows once the search has
  // changed: while the new search's read is in flight, or after it answered.
  it("a page of the old filter that arrives late is dropped", async () => {
    let late: (page: ReturnType<typeof paged>) => void = () => {};
    let fresh: (page: ReturnType<typeof paged>) => void = () => {};
    vi.mocked(listSkills).mockImplementation((_id, opts = {}) => {
      if (opts.cursor) return new Promise((resolve) => (late = resolve));
      if (opts.query) return new Promise((resolve) => (fresh = resolve));
      return Promise.resolve(paged());
    });
    const user = userEvent.setup();
    render(<Skills />);
    await user.click(await screen.findByRole("button", { name: "Load more" }));
    await waitFor(() => expect(cursors()).toEqual(["", "2"]));
    await user.type(screen.getByLabelText("Search skills"), "handover");
    await waitFor(() => expect(vi.mocked(listSkills).mock.lastCall?.[1]).toMatchObject({ query: "handover" }));

    // The old search's page lands first: the rows drawn are still the old search's, marked
    // busy, and it adds none to them.
    await act(async () => late(paged({ cursor: "2" })));
    expect(names()).toEqual(["skill-000", "skill-001"]);

    fresh({ skills: [TEAM[1]], total: 1, next_cursor: "" });
    await waitFor(() => expect(names()).toEqual(["oncall-handover"]));
    expect(screen.queryByRole("button", { name: "skill-002" })).toBeNull();
    expect(within(screen.getByLabelText("Search and filters")).getByText("1 skill")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Load more" })).toBeNull();
  });

  // Fails if a second press while the page is read sends a second request for its cursor.
  it("two presses read one page once", async () => {
    let answer: (page: ReturnType<typeof paged>) => void = () => {};
    vi.mocked(listSkills).mockImplementation((_id, opts = {}) =>
      opts.cursor ? new Promise((resolve) => (answer = resolve)) : Promise.resolve(paged()),
    );
    const user = userEvent.setup();
    render(<Skills />);
    const more = await screen.findByRole("button", { name: "Load more" });
    await user.click(more);
    await waitFor(() => expect(more).toHaveAttribute("aria-busy", "true"));
    await user.click(more);
    await user.click(more);
    expect(cursors()).toEqual(["", "2"]);

    answer(paged({ cursor: "2" }));
    await waitFor(() => expect(names()).toHaveLength(4));
    expect(cursors()).toEqual(["", "2"]);
    expect(names()).toEqual(["skill-000", "skill-001", "skill-002", "skill-003"]);
  });

  // Fails if a later page's failure empties the list or draws the list's error state, if
  // the failure is not said, if it is said again under the same search read from its first
  // page, or if Retry reads another cursor than the one that failed.
  it("a failed page keeps the rows and retries the same cursor", async () => {
    let fail = true;
    vi.mocked(listSkills).mockImplementation(async (_id, opts = {}) => {
      if (opts.cursor && fail) throw new ApiError({ status: 503, message: "the store is away" });
      return paged(opts);
    });
    const user = userEvent.setup();
    const { container } = render(<Skills />);
    await user.click(await screen.findByRole("button", { name: "Load more" }));
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent(/^Couldn't load more skills: /);
    expect(names()).toEqual(["skill-000", "skill-001"]);
    expect(within(screen.getByLabelText("Search and filters")).getByText("2 of 5 skills")).toBeInTheDocument();
    expect(screen.queryByText("Couldn't load skills")).toBeNull();
    expect(screen.queryByRole("button", { name: "Load more" })).toBeNull();
    expect(await axeViolations(container)).toEqual([]);

    // A filter set and taken off reads the same search from its first page: no read of the
    // list now drawn failed.
    const waiting = screen.getByRole("checkbox", { name: "Waiting for review" });
    await user.click(waiting);
    await waitFor(() => expect(vi.mocked(listSkills).mock.lastCall?.[1]).toMatchObject({ openDraftOnly: true }));
    await user.click(waiting);
    await waitFor(() => expect(cursors()).toEqual(["", "2", "", ""]));
    expect(await screen.findByRole("button", { name: "Load more" })).toBeInTheDocument();
    expect(screen.queryByRole("alert")).toBeNull();

    await user.click(screen.getByRole("button", { name: "Load more" }));
    await screen.findByRole("alert");
    fail = false;
    await user.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(names()).toEqual(["skill-000", "skill-001", "skill-002", "skill-003"]));
    expect(cursors()).toEqual(["", "2", "", "", "2", "2"]);
    expect(screen.queryByRole("alert")).toBeNull();
    expect(screen.getByRole("button", { name: "Load more" })).toBeInTheDocument();
  });

  // Fails if a page that fails once its list has been read again from the first page is
  // said under the new rows, where Retry would read another cursor than the one that failed.
  it("a page that fails after its list was read again is not said", async () => {
    let failLate: (error: unknown) => void = () => {};
    vi.mocked(listSkills).mockImplementation((_id, opts = {}) =>
      opts.cursor === "4" ? new Promise((_, reject) => (failLate = reject)) : Promise.resolve(paged(opts)),
    );
    const user = userEvent.setup();
    render(<Skills />);
    await user.click(await screen.findByRole("button", { name: "Load more" }));
    await waitFor(() => expect(names()).toHaveLength(4));
    await user.click(screen.getByRole("button", { name: "Load more" }));
    await waitFor(() => expect(cursors()).toEqual(["", "2", "4"]));

    const waiting = screen.getByRole("checkbox", { name: "Waiting for review" });
    await user.click(waiting);
    await waitFor(() => expect(vi.mocked(listSkills).mock.lastCall?.[1]).toMatchObject({ openDraftOnly: true }));
    await user.click(waiting);
    await waitFor(() => expect(cursors()).toEqual(["", "2", "4", "", ""]));
    await waitFor(() => expect(names()).toEqual(["skill-000", "skill-001"]));

    await act(async () => failLate(new ApiError({ status: 503, message: "the store is away" })));
    expect(await screen.findByRole("button", { name: "Load more" })).not.toHaveAttribute("aria-busy", "true");
    expect(screen.queryByRole("alert")).toBeNull();
    expect(names()).toEqual(["skill-000", "skill-001"]);
  });

  /** A published revision of `ns/deploy-notes`, as its writer reads it. */
  const PUBLISHED: SkillDetail = {
    ...DRAFT,
    revision: 2,
    revision_state: "published",
    notice: "Revision 2 is the published revision of this skill.",
    content: TEAM_TEXT,
    unserved_content: "",
    unserved_files: [],
  };
  const DECLARED = { repo: "https://example.test/team/skills", path: "deploy-notes", commit: "0123456789abcdef0123" };
  /** A built-in as the server answers it: its tracked path at the serving build's commit. */
  const BUILTIN_SOURCE = { repo: "", path: "skills/loom-code", commit: "abc1234" };
  /** The value of the page's Source row. */
  const sourceRow = async () =>
    (await screen.findByText("Source", { selector: "dt" })).nextElementSibling as HTMLElement;
  const WHERE = /\/features\/skills#where-a-skills-text-lives$/;

  // Fails if the row is absent for a revision that declares no source or whose answer
  // holds no origin, or carries another label.
  it("names the source of a Loom-managed skill", async () => {
    for (const origin of [undefined, {}, { source: { repo: "", path: "", commit: "" } }]) {
      vi.mocked(getSkill).mockResolvedValue({ ...PUBLISHED, origin });
      at("/skills?skill=ns/deploy-notes&revision=2");
      const { container } = render(<Skills />);
      const row = await sourceRow();
      expect(row).toHaveTextContent(/^Loom-managed/);
      expect(row).not.toHaveTextContent("declared by the author");
      expect(await axeViolations(container)).toEqual([]);
      cleanup();
    }
  });

  // Fails if the row carries another label, or drops the declared repository, path or
  // commit, or that Loom fetched none of them.
  it("names the source of a repository-backed skill", async () => {
    vi.mocked(getSkill).mockResolvedValue({ ...PUBLISHED, origin: { source: DECLARED } });
    at("/skills?skill=ns/deploy-notes&revision=2");
    render(<Skills />);
    const row = await sourceRow();
    expect(row).toHaveTextContent(/^Repository-backed/);
    expect(within(row).getByText("https://example.test/team/skills deploy-notes at 0123456789ab")).toBeVisible();
    expect(within(row).getByText("declared by the author; Loom did not fetch it")).toBeVisible();
    // One declared value is enough.
    cleanup();
    vi.mocked(getSkill).mockResolvedValue({
      ...PUBLISHED,
      origin: { source: { repo: "", path: "docs/x", commit: "" } },
    });
    render(<Skills />);
    expect(await sourceRow()).toHaveTextContent(/^Repository-backed/);
  });

  // Fails if a built-in has no Source row, or its tracked path and commit make it
  // repository-backed or show as a source its author declared.
  it("names the source of a built-in", async () => {
    vi.mocked(getSkill).mockResolvedValue({ ...DETAIL, origin: { source: BUILTIN_SOURCE } });
    at("/skills?skill=builtin/loom-code");
    const { container } = render(<Skills />);
    const row = await sourceRow();
    expect(row).toHaveTextContent(/^Built into this server/);
    expect(row).not.toHaveTextContent(/Repository-backed|declared by the author|skills\/loom-code/);
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails if the sentence on how the text changes, or the link to the section that
  // explains it, is absent under any of the three labels.
  it("says how the text changes under the label", async () => {
    const cases: Array<[string, SkillDetail, string]> = [
      [
        "/skills?skill=builtin/loom-code",
        { ...DETAIL, origin: { source: BUILTIN_SOURCE } },
        "Changes with the server's version.",
      ],
      [
        "/skills?skill=ns/deploy-notes&revision=2",
        { ...PUBLISHED, origin: { source: DECLARED } },
        "Loom does not fetch the repository: the text changes only when someone saves it. Two saves from one revision conflict.",
      ],
      [
        "/skills?skill=ns/deploy-notes&revision=2",
        PUBLISHED,
        "No repository was declared for this revision (--source-repo declares one). The text changes only by a save here.",
      ],
    ];
    for (const [address, detail, note] of cases) {
      vi.mocked(getSkill).mockResolvedValue(detail);
      at(address);
      render(<Skills />);
      const row = await sourceRow();
      expect(row).toHaveTextContent(note);
      expect(within(row).getByRole("link", { name: /^Where a skill's text lives/ })).toHaveAttribute(
        "href",
        expect.stringMatching(WHERE),
      );
      cleanup();
    }
    // The flag is code, as every name in backticks on the page is.
    vi.mocked(getSkill).mockResolvedValue(PUBLISHED);
    render(<Skills />);
    expect(within(await sourceRow()).getByText("--source-repo").tagName).toBe("CODE");
  });

  // Fails if the label is the skill's and not the revision's: a draft that declares no
  // source over a published revision that declares one must each say its own.
  it("labels a draft and the published revision each by its own source", async () => {
    vi.mocked(getSkill).mockImplementation(async (_id, _skill, opts = {}) =>
      opts.revision === 2
        ? { ...PUBLISHED, origin: { source: DECLARED } }
        : { ...DRAFT, origin: { source: undefined } },
    );
    at("/skills?skill=ns/deploy-notes&revision=3");
    render(<Skills />);
    expect(await screen.findByText(/Revision 3 is a draft/)).toBeInTheDocument();
    expect(await sourceRow()).toHaveTextContent(/^Loom-managed/);
    cleanup();

    at("/skills?skill=ns/deploy-notes&revision=2");
    render(<Skills />);
    expect(await screen.findByText(/Revision 2 is the published revision/)).toBeInTheDocument();
    expect(await sourceRow()).toHaveTextContent(/^Repository-backed/);
  });

  const FORK = "Fork to another namespace…";
  const fork = () => screen.getByRole("button", { name: FORK });

  // Fails if the fork control is hidden where it cannot be used, or says another reason
  // than the first that applies.
  it("the fork control is visible with its reason", async () => {
    // A built-in skill's page: the control, its reason, and where a skill of one's own is added.
    grants([grant("ns", "writer"), grant("other", "writer")]);
    at("/skills?skill=builtin/loom-code");
    render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "loom-code" });
    expect(fork()).toHaveAttribute("aria-disabled", "true");
    expect(fork()).toHaveAccessibleDescription("A built-in skill is not forked: add a skill of your own beside it.");
    expect(screen.getByRole("link", { name: /Add a skill of your own beside it/ })).toHaveAttribute(
      "href",
      "https://loom.clickhouse.com/docs/features/skills#fork-a-skill-to-another-namespace",
    );
    cleanup();

    // A skill that serves no revision: its page, then its row.
    vi.mocked(getLatestSkill).mockResolvedValue({ ...DRAFT, state: "unpublished" });
    at("/skills?skill=ns/deploy-notes");
    render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "deploy-notes" });
    expect(fork()).toHaveAttribute("aria-disabled", "true");
    expect(fork()).toHaveAccessibleDescription("Only a published skill is forked.");
    cleanup();

    at("/skills");
    listed([...TEAM, ...BUILTINS]);
    const user = userEvent.setup();
    render(<Skills />);
    await screen.findByRole("list", { name: "Skills" });
    await user.click(screen.getByRole("button", { name: "Actions for oncall-handover" }));
    const unserved = await screen.findByRole("menuitem", { name: FORK });
    expect(unserved).toHaveAttribute("aria-disabled", "true");
    expect(screen.getByText("Only a published skill is forked.")).toBeInTheDocument();
    // After Edit and before Archive.
    expect(screen.getAllByRole("menuitem").map((m) => m.textContent)).toEqual(["Edit…", FORK, "Archive…", "Delete…"]);
    await user.keyboard("{Escape}");
    // A served skill of a namespace the user writes, with another to fork it into.
    await user.click(screen.getByRole("button", { name: "Actions for deploy-notes" }));
    expect(await screen.findByRole("menuitem", { name: FORK })).not.toHaveAttribute("aria-disabled");
    // A built-in row keeps having no menu.
    expect(screen.queryByRole("button", { name: "Actions for loom-code" })).toBeNull();
    cleanup();

    // A user who writes no other namespace.
    grants([grant("ns", "writer"), grant("other", "viewer")]);
    vi.mocked(getLatestSkill).mockResolvedValue(DRAFT);
    at("/skills?skill=ns/deploy-notes");
    render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "deploy-notes" });
    expect(fork()).toHaveAttribute("aria-disabled", "true");
    expect(fork()).toHaveAccessibleDescription("You write no other namespace.");
    await userEvent.click(fork());
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  const SHA = "a".repeat(64);
  /** The original a fork of `ns/deploy-notes` records, with the hash of the text copied. */
  const original = (sha: string) => ({ namespace: "platform", name: "deploy-notes", revision: 5, content_sha256: sha });
  const forkRow = () => screen.queryByText("Fork", { selector: "dt" })?.nextElementSibling ?? null;

  // Fails if a fork's page does not say where its text came from, says an edited fork is
  // the original's text, names an original the server withheld, or shows the row on a
  // skill that is no fork.
  it("shows forked from, changed since, and a fork whose original is not readable", async () => {
    const page = async (lineage: Partial<SkillDetail>) => {
      cleanup();
      vi.mocked(getLatestSkill).mockResolvedValue({ ...DRAFT, content_sha256: SHA, ...lineage });
      at("/skills?skill=ns/deploy-notes");
      const rendered = render(<Skills />);
      await screen.findByRole("heading", { level: 1, name: "deploy-notes" });
      return rendered;
    };
    const { container } = await page({ forked: true, forked_from: original(SHA) });
    expect(forkRow()?.textContent).toBe("Forked from platform/deploy-notes, revision 5");
    expect(await axeViolations(container)).toEqual([]);
    // The name opens the original's page.
    await userEvent.click(screen.getByRole("button", { name: "platform/deploy-notes" }));
    expect(new URLSearchParams(window.location.search).get("skill")).toBe("platform/deploy-notes");
    expect(new URLSearchParams(window.location.search).get("revision")).toBeNull();

    await page({ forked: true, forked_from: original("f".repeat(64)) });
    expect(forkRow()?.textContent).toBe("Changed since it was forked from platform/deploy-notes, revision 5");

    await page({ forked: true, forked_from: null });
    expect(forkRow()?.textContent).toBe("A fork. The original is in a namespace you cannot read.");
    expect(screen.queryByRole("button", { name: /platform/ })).toBeNull();

    // A skill that is no fork, and the answer of a server that answers no such field.
    await page({ forked: false, forked_from: null });
    expect(forkRow()).toBeNull();
    await page({});
    expect(forkRow()).toBeNull();
  });

  const AGAIN = "Fork the original's new revision";
  /** `ns/deploy-notes` as a fork of `platform/deploy-notes`, with these stale codes. */
  const forkedPage = async (codes: string[], lineage: Partial<SkillDetail>) => {
    cleanup();
    vi.mocked(getLatestSkill).mockResolvedValue({ ...DRAFT, content_sha256: SHA, ...lineage });
    vi.mocked(skillUsage).mockResolvedValue(stale(codes));
    at("/skills?skill=ns/deploy-notes");
    render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "deploy-notes" });
    await waitFor(() => expect(vi.mocked(skillUsage)).toHaveBeenCalled());
  };
  /** The original's served revision, as the dialog reads it. */
  const PLATFORM: SkillDetail = {
    ...DRAFT,
    namespace: "platform",
    revision: 6,
    content_sha256: "b".repeat(64),
    revision_state: "published",
    content: TEAM_TEXT,
    unserved_content: "",
    unserved_files: [],
    history: [],
  };
  const CHECKED = {
    ok: true,
    refusals: [],
    findings: [],
    name: "deploy-notes",
    description: "How this team deploys.",
    content_sha256: "b".repeat(64),
    bytes: 80,
    file_count: 1,
    operations: [],
  };
  /** Revision 4 of `ns/deploy-notes`, saved after the revision the page drew. */
  const NEWER: SkillDetail = {
    ...DRAFT,
    revision: 4,
    history: [...(DRAFT.history ?? []), { act: "save", revision: 4, actor: "human:carol", at: "2026-01-03 00:00:00" }],
  };

  // Fails if the button shows without the stale code or without `forked_from`, if the
  // dialog lets another namespace be picked, or if the call sends another
  // `expected_revision` than the latest revision the page shows.
  it("offers the original's new revision when the original changed", async () => {
    grants([grant("ns", "writer"), grant("other", "writer"), grant("platform", "viewer")]);
    await forkedPage(["fork_original_gone"], { forked: true, forked_from: original(SHA) });
    await screen.findByText("Original gone");
    expect(screen.queryByRole("button", { name: AGAIN })).toBeNull();
    await forkedPage(["fork_original_changed"], { forked: true, forked_from: null });
    await screen.findByText("Original changed");
    expect(screen.queryByRole("button", { name: AGAIN })).toBeNull();

    await forkedPage(["fork_original_changed"], { forked: true, forked_from: original(SHA) });
    const again = await screen.findByRole("button", { name: AGAIN });
    // The dialog reads the original, and this namespace's skill at a revision the page
    // has not drawn: the number sent stays the page's.
    vi.mocked(getSkill).mockResolvedValue(PLATFORM);
    vi.mocked(getLatestSkill).mockResolvedValue(NEWER);
    vi.mocked(checkSkill).mockResolvedValue(CHECKED);
    vi.mocked(forkSkill).mockResolvedValue({
      written: false,
      conflict: true,
      namespace: "ns",
      name: "deploy-notes",
      revision: 4,
      refusals: [],
      current: { revision: 4, content_sha256: "e".repeat(64) },
      forked_from: { ...original("b".repeat(64)), revision: 6 },
    });
    await userEvent.click(again);
    const dialog = await screen.findByRole("dialog", { name: "Fork deploy-notes to another namespace" });
    expect(dialog).toHaveTextContent("saved as a draft in ns. It records where it came from.");
    expect(within(dialog).queryByRole("button", { name: "Namespace to fork into" })).toBeNull();
    const send = within(dialog).getByRole("button", { name: "Fork" });
    await waitFor(() => expect(send).not.toHaveAttribute("aria-disabled"));
    // The dialog says what the press does: the revision named is the page's, which the
    // namespace has moved past, never that the fork replaces the newer revision.
    const said = within(dialog).getByTestId("fork-target");
    expect(said).toHaveTextContent(
      "ns/deploy-notes is at revision 4 now, and its page showed revision 3. A fork made from revision 3 saves nothing.",
    );
    expect(said).not.toHaveTextContent("replaces revision 4");
    await userEvent.click(send);
    await waitFor(() => expect(vi.mocked(forkSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(forkSkill).mock.calls[0]).toEqual([
      { org: "dev", namespace: "ns" },
      "platform",
      "deploy-notes",
      3,
    ]);
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "ns/deploy-notes is at revision 4 now, and this fork was made from revision 3. Nothing was saved.",
    );
    // After the conflict the dialog names the revision it read, which the next press sends.
    await waitFor(() => expect(said).toHaveTextContent("replaces revision 4 by bob"));
    expect(said).not.toHaveTextContent("its page showed revision 3");
    // Cancel after the conflict: the page reads the skill again, so it shows the revision
    // the dialog named and the next fork starts from it.
    const reads = vi.mocked(getLatestSkill).mock.calls.length;
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    await waitFor(() => expect(vi.mocked(getLatestSkill).mock.calls.length).toBeGreaterThan(reads));
    expect(vi.mocked(getLatestSkill).mock.calls.at(-1)?.slice(0, 2)).toEqual([
      { org: "dev", namespace: "ns" },
      "deploy-notes",
    ]);

    // A reader of the namespace: the button stays in view with the role it needs.
    grants([grant("ns", "viewer"), grant("platform", "viewer")]);
    await forkedPage(["fork_original_changed"], { forked: true, forked_from: original(SHA) });
    const unavailable = await screen.findByRole("button", { name: AGAIN });
    expect(unavailable).toHaveAttribute("aria-disabled", "true");
    expect(unavailable).toHaveAccessibleDescription("Needs writer on ns. An admin of it can grant that.");
  });

  // Fails if a fork made again leaves the page on the revision it showed, or on another
  // tab than the one that compares the new draft with the served revision.
  it("opens Changes on the new draft after forking again", async () => {
    grants([grant("ns", "writer"), grant("platform", "viewer")]);
    await forkedPage(["fork_original_changed"], { forked: true, forked_from: original(SHA) });
    const again = await screen.findByRole("button", { name: AGAIN });
    // The draft the fork stores, as the page and the Changes tab read it afterwards.
    const stored: SkillDetail = {
      ...NEWER,
      content_sha256: "b".repeat(64),
      forked: true,
      forked_from: { ...original("b".repeat(64)), revision: 6 },
    };
    vi.mocked(getSkill).mockImplementation(async (id, _skill, opts = {}) =>
      id.namespace === "platform" ? PLATFORM : opts.revision === 4 ? stored : SERVED,
    );
    vi.mocked(checkSkill).mockResolvedValue(CHECKED);
    vi.mocked(forkSkill).mockResolvedValue({
      written: true,
      conflict: false,
      namespace: "ns",
      name: "deploy-notes",
      revision: 4,
      refusals: [],
      current: null,
      forked_from: { ...original("b".repeat(64)), revision: 6 },
    });
    await userEvent.click(again);
    const dialog = await screen.findByRole("dialog", { name: "Fork deploy-notes to another namespace" });
    const send = within(dialog).getByRole("button", { name: "Fork" });
    await waitFor(() => expect(send).not.toHaveAttribute("aria-disabled"));
    // The page's next read answers the draft the fork stored.
    vi.mocked(getLatestSkill).mockResolvedValue(stored);
    await userEvent.click(send);
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    await waitFor(() => expect(screen.getByRole("tab", { name: "Changes" })).toHaveAttribute("aria-selected", "true"));
    const address = new URLSearchParams(window.location.search);
    expect(address.get("tab")).toBe("changes");
    expect(address.get("revision")).toBeNull();
    // The served revision against the new draft.
    expect(await screen.findByTestId("skill-changes-summary")).toHaveTextContent("Revision 2 to revision 4.");
    expect(forkRow()?.textContent).toBe("Forked from platform/deploy-notes, revision 6");
  });
  /** The draft with what it was built from, as a reader of `ns` alone is answered it: one
   *  entry that exists, and one in a namespace the reader may not read. */
  const CITING: SkillDetail = {
    ...DRAFT,
    evidence: [{ position: 1, kind: "run", namespace: "ns", id: "run-2f4d8f0c", available: true }],
    evidence_count: 2,
    evidence_withheld: true,
  };

  // Fails if a read of a namespace's skill (its latest revision, the revision the address
  // names, or the read a reader below `writer` is answered) does not ask for the evidence,
  // or if a built-in's read asks: a built-in names none.
  it("asks for evidence with a namespace's skill and not with a built-in", async () => {
    at("/skills?skill=ns/deploy-notes");
    render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "deploy-notes" });
    expect(vi.mocked(getLatestSkill).mock.calls[0][2]).toMatchObject({ includeFiles: true, includeEvidence: true });
    cleanup();
    vi.clearAllMocks();

    // The address names a revision, and the read with the history finds nothing: the
    // caller is a reader, who is answered the read without it.
    vi.mocked(getSkill).mockImplementation(async (_id, _skill, opts = {}) =>
      opts.history ? MISSING : { ...DRAFT, revision: 2, revision_state: "published", history: [] },
    );
    at("/skills?skill=ns/deploy-notes&revision=2");
    render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "deploy-notes" });
    const reads = vi.mocked(getSkill).mock.calls.filter((call) => !call[2]?.path);
    expect(reads[0][2]).toMatchObject({ revision: 2, history: true, includeEvidence: true });
    expect(reads[1][2]).toMatchObject({ revision: 2, includeEvidence: true });
    expect(reads[1][2]).not.toHaveProperty("history");
    cleanup();
    vi.clearAllMocks();

    vi.mocked(getSkill).mockResolvedValue(DETAIL);
    at("/skills?skill=builtin/loom-code");
    render(<Skills />);
    await screen.findByRole("heading", { level: 1, name: "loom-code" });
    expect(vi.mocked(getSkill).mock.calls[0][2]).not.toHaveProperty("includeEvidence");
    expect(screen.queryByRole("region", { name: "Evidence" })).toBeNull();
  });

  // Fails if the Evidence section is not the last thing above the decision, if it is drawn
  // inside a tab (a reviewer on Changes would not see it), or if a revision that names no
  // evidence draws one.
  it("draws the Evidence section above the Decision", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(CITING);
    at("/skills?skill=ns/deploy-notes");
    render(<Skills />);
    const evidence = await screen.findByRole("region", { name: "Evidence" });
    const decision = await screen.findByRole("region", { name: "Decision" });
    const tabs = screen.getByRole("tablist", { name: "Skill sections" });
    expect(tabs.compareDocumentPosition(evidence)).toBe(Node.DOCUMENT_POSITION_FOLLOWING);
    expect(evidence.compareDocumentPosition(decision)).toBe(Node.DOCUMENT_POSITION_FOLLOWING);
    expect(evidence.nextElementSibling).toBe(decision);
    expect(within(evidence).getByText("run-2f4d8f0c")).toBeVisible();
    expect(
      within(evidence).getByText(
        "1 entry is in namespaces you cannot read. bob, carol could read them when they saved this revision.",
      ),
    ).toBeVisible();
    cleanup();

    vi.mocked(getLatestSkill).mockResolvedValue(DRAFT);
    render(<Skills />);
    await screen.findByRole("region", { name: "Decision" });
    expect(screen.queryByRole("region", { name: "Evidence" })).toBeNull();
  });

  // Fails if the bar is not told what the usage report says of the draft: a reviewer who
  // can read none of the gone entries would learn of the block only by pressing Publish.
  it("passes the usage code to the review bar", async () => {
    const warning = /^This draft cannot be published: evidence it names no longer exists\./;
    vi.mocked(getLatestSkill).mockResolvedValue(CITING);
    vi.mocked(skillUsage).mockResolvedValue(stale(["draft_evidence_gone"]));
    at("/skills?skill=ns/deploy-notes");
    render(<Skills />);
    const decision = await screen.findByRole("region", { name: "Decision" });
    expect(await within(decision).findByText(warning)).toBeVisible();
    // The header carries the code's label from the same read.
    expect(screen.getByText("Draft evidence gone")).toBeVisible();
    expect(vi.mocked(skillUsage)).toHaveBeenCalledTimes(1);
    cleanup();

    // Another code, or none: the bar says nothing of evidence.
    vi.mocked(skillUsage).mockResolvedValue(stale(["draft_waiting"]));
    render(<Skills />);
    const quiet = await screen.findByRole("region", { name: "Decision" });
    expect(await screen.findByText("Long wait for review")).toBeVisible();
    expect(within(quiet).queryByText(warning)).toBeNull();
  });

  // Fails if a read that fails draws an Evidence section with nothing in it, or anything
  // but the page's error state with its Retry.
  it("shows the page's error state and no Evidence section when the read fails", async () => {
    vi.mocked(getLatestSkill).mockRejectedValueOnce(new ApiError({ status: 503, code: "BACKEND_UNAVAILABLE" }));
    vi.mocked(getLatestSkill).mockResolvedValue(CITING);
    at("/skills?skill=ns/deploy-notes");
    const user = userEvent.setup();
    render(<Skills />);
    const failed = await screen.findByRole("alert");
    expect(within(failed).getByText("Couldn't load this skill")).toBeVisible();
    expect(screen.queryByRole("region", { name: "Evidence" })).toBeNull();
    expect(screen.queryByRole("region", { name: "Decision" })).toBeNull();

    await user.click(within(failed).getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("region", { name: "Evidence" })).toBeVisible();
  });
});
