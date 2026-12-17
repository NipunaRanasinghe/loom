import { cleanup, fireEvent, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  ApiError,
  checkSkill,
  forkSkill,
  getLatestSkill,
  getSkill,
  type MyNamespaceEntry,
  type SkillCheckResponse,
  type SkillDetail,
  type SkillForkResponse,
} from "../../api";
import { ToastViewport } from "../../components/Toast";
import { resetNamespaceRoleCache } from "../../lib/namespaceRole";
import { useStore } from "../../lib/state";
import { axeViolations } from "../../test/axe";
import { forkReason, ForkSkillButton, forkTargets } from "./ForkSkill";

// Fork to another namespace: which namespaces the dialog offers, what it says of the one
// picked before anything is written, the revision it sends, and what it shows of each answer.

vi.mock("../../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api")>()),
  getSkill: vi.fn(),
  getLatestSkill: vi.fn(),
  checkSkill: vi.fn(),
  forkSkill: vi.fn(),
}));

const grant = (namespace: string, role: MyNamespaceEntry["role"]): MyNamespaceEntry => ({
  namespace,
  role,
  status: "active",
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});

/** The caller's namespaces: two it writes, and four a fork is never offered. */
const MINE: MyNamespaceEntry[] = [
  grant("platform", "writer"),
  grant("team-b", "admin"),
  grant("apps", "writer"),
  grant("readers", "viewer"),
  { ...grant("waiting", "writer"), status: "pending" },
  { ...grant("repo", "writer"), kind: "code" },
];

const SHA = "a".repeat(64);
const TEXT = "---\nname: deploy-notes\ndescription: How platform deploys.\n---\n\nSave the outcome to platform.\n";

/** The original's served revision, with every file's text. */
const ORIGINAL: SkillDetail = {
  found: true,
  namespace: "platform",
  name: "deploy-notes",
  kind: "team",
  description: "How platform deploys.",
  notice: "",
  content: TEXT,
  files: [{ path: "references/steps.md", bytes: 5, sha256: "b".repeat(64), text: "steps" }],
  revision: 3,
  content_sha256: SHA,
  state: "published",
  revision_state: "published",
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

/** The latest revision of the skill of the same name in `apps`, with other text. */
const HELD: SkillDetail = {
  ...ORIGINAL,
  namespace: "apps",
  revision: 2,
  content_sha256: "c".repeat(64),
  author: "human:ana",
  history: [
    { act: "save", revision: 1, actor: "human:ana", at: "2026-01-01 00:00:00" },
    { act: "save", revision: 2, actor: "human:ana", at: "2026-01-02 00:00:00" },
  ],
};

const CHECKED: SkillCheckResponse = {
  ok: true,
  refusals: [],
  findings: [],
  name: "deploy-notes",
  description: "How platform deploys.",
  content_sha256: SHA,
  bytes: 90,
  file_count: 2,
  operations: [],
};

const FORKED: SkillForkResponse = {
  written: true,
  conflict: false,
  namespace: "apps",
  name: "deploy-notes",
  revision: 1,
  refusals: [],
  current: null,
  forked_from: { namespace: "platform", name: "deploy-notes", revision: 3, content_sha256: SHA },
};

// Click UI's Select items carry no option role; they are addressed by value.
const items = () => [...document.querySelectorAll<HTMLElement>("[cui-select-item]")].map((el) => el.dataset.value);
const item = (value: string) => document.querySelector<HTMLElement>(`[cui-select-item][data-value="${value}"]`);
async function pick(value: string) {
  await userEvent.click(screen.getByRole("button", { name: "Namespace to fork into" }));
  await waitFor(() => expect(item(value)).not.toBeNull());
  await userEvent.click(item(value) as HTMLElement);
}

/** Opens the dialog on `platform/deploy-notes` from its page's control. */
async function open() {
  const rendered = render(
    <>
      <ForkSkillButton original={{ namespace: "platform", name: "deploy-notes" }} kind="team" state="published" />
      <ToastViewport />
    </>,
  );
  await userEvent.click(screen.getByRole("button", { name: "Fork to another namespace…" }));
  const dialog = await screen.findByRole("dialog", { name: "Fork deploy-notes to another namespace" });
  return { dialog, ...rendered };
}

const fork = (dialog: HTMLElement) => within(dialog).getByRole("button", { name: "Fork" });
/** Waits until Fork is live: both reads of the original and the read of the target answered. */
const live = (dialog: HTMLElement) => waitFor(() => expect(fork(dialog)).not.toHaveAttribute("aria-disabled"));

describe("Fork a skill", () => {
  beforeEach(() => {
    useStore.setState({
      authed: true,
      whoami: {
        authenticated: true,
        subject: "alice",
        org: "dev",
        roles: ["viewer"],
        namespaces: MINE.map((m) => m.namespace),
        is_service_account: false,
      },
      identity: { org: "dev", namespace: "team-b", agent: "loom-ui" },
      deniedNamespace: null,
      myNamespaces: MINE,
      view: "skills",
    });
    resetNamespaceRoleCache();
    window.history.replaceState(null, "", "/skills?skill=platform/deploy-notes");
    vi.mocked(getSkill).mockResolvedValue(ORIGINAL);
    vi.mocked(getLatestSkill).mockResolvedValue(MISSING);
    vi.mocked(checkSkill).mockResolvedValue(CHECKED);
    vi.mocked(forkSkill).mockResolvedValue(FORKED);
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  // Fails if a viewer-only namespace, a pending one, a namespace of another kind or the
  // skill's own is offered, or if the header's namespace is not the first.
  it("lists only memory namespaces the user writes", async () => {
    const whoami = useStore.getState().whoami;
    expect(forkTargets(whoami, MINE, "platform", "team-b")).toEqual(["team-b", "apps"]);
    expect(forkTargets(whoami, MINE, "platform", "readers")).toEqual(["apps", "team-b"]);
    expect(forkTargets(whoami, null, "platform", "team-b")).toEqual([]);

    const { dialog, container } = await open();
    expect(dialog).toHaveTextContent(
      "A fork is a copy of the published text of platform/deploy-notes, saved as a draft in the namespace you pick. It records where it came from.",
    );
    expect(fork(dialog)).toHaveAccessibleDescription("Pick the namespace to fork into.");
    await userEvent.click(screen.getByRole("button", { name: "Namespace to fork into" }));
    await waitFor(() => expect(items()).toEqual(["team-b", "apps"]));
    await userEvent.keyboard("{Escape}");
    expect(await axeViolations(container)).toEqual([]);
    expect(await axeViolations(dialog)).toEqual([]);
  });

  // Fails if the control is hidden or live where the server would refuse the fork, or
  // names another reason than the first that applies.
  it("says why a skill cannot be forked", () => {
    const whoami = useStore.getState().whoami;
    const read = { role: null, loading: false, rows: MINE };
    const published = { kind: "team" as const, state: "published" as const };
    expect(forkReason({ kind: "builtin" }, read, whoami, ["apps"])).toBe(
      "A built-in skill is not forked: add a skill of your own beside it.",
    );
    expect(forkReason({ kind: "team", state: "unpublished" }, read, whoami, ["apps"])).toBe(
      "Only a published skill is forked.",
    );
    expect(forkReason({ kind: "team", state: "archived" }, read, whoami, [])).toBe("Only a published skill is forked.");
    expect(forkReason(published, { ...read, loading: true, rows: null }, whoami, [])).toBe(
      "Your namespaces are still loading.",
    );
    expect(forkReason(published, { ...read, rows: null }, whoami, [])).toBe(
      "Your namespaces could not be read. Reload the page.",
    );
    expect(forkReason(published, read, whoami, [])).toBe("You write no other namespace.");
    expect(forkReason(published, read, whoami, ["apps"])).toBeNull();
  });

  // Fails if the dialog does not say who publishes a draft of the namespace picked.
  it("says who reviews the draft in the picked namespace", async () => {
    const { dialog } = await open();
    await pick("apps");
    expect(await within(dialog).findByTestId("fork-target")).toHaveTextContent(
      "The revision becomes visible to the writers of apps. It is served once an administrator of apps, signed in as a person, publishes it.",
    );
    // The namespace's skill of that name is read at its latest revision, in the namespace picked.
    expect(vi.mocked(getLatestSkill).mock.calls[0].slice(0, 2)).toEqual([
      { org: "dev", namespace: "apps" },
      "deploy-notes",
    ]);
    await live(dialog);
    // A namespace that holds no such skill adds nothing to that line.
    expect(within(dialog).getByTestId("fork-target").textContent).toBe(
      "The revision becomes visible to the writers of apps. It is served once an administrator of apps, signed in as a person, publishes it.",
    );
  });

  // Fails if a fork over a skill of the namespace does not say which revision it replaces
  // and that the namespace's own lines go.
  it("says the namespace's own lines are removed when the name exists there", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(HELD);
    const { dialog } = await open();
    await pick("apps");
    await live(dialog);
    const said = within(dialog).getByTestId("fork-target").textContent ?? "";
    expect(said).toMatch(
      /apps already holds deploy-notes: the fork becomes its next draft and replaces revision 2 by ana, saved .+\. Lines apps added are removed; add them back in the draft before review\./,
    );
  });

  // Fails if equal text saved by hand reads as a fork that changes the text, or as nothing to do.
  it("says equal text records where it came from", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue({ ...HELD, content_sha256: SHA });
    const { dialog } = await open();
    await pick("apps");
    await live(dialog);
    expect(within(dialog).getByTestId("fork-target")).toHaveTextContent(
      "apps/deploy-notes already holds this text. The draft records where it came from.",
    );
    expect(within(dialog).getByTestId("fork-target")).not.toHaveTextContent("Lines apps added are removed");
  });

  // Fails if a fork the server would store nothing for is offered, or is sent.
  it("offers no fork when the target holds the text and records the original", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue({
      ...HELD,
      content_sha256: SHA,
      forked: true,
      forked_from: { namespace: "platform", name: "deploy-notes", revision: 3, content_sha256: SHA },
    });
    const { dialog } = await open();
    await pick("apps");
    const nothing = "Nothing to fork: apps/deploy-notes already holds this text and records this original.";
    await waitFor(() => expect(fork(dialog)).toHaveAccessibleDescription(nothing));
    expect(within(dialog).getByTestId("fork-target")).toHaveTextContent(nothing);
    await userEvent.click(fork(dialog));
    expect(vi.mocked(forkSkill)).not.toHaveBeenCalled();
  });

  // Fails if `forkSkill` is called before the check answered, or the lines that name the
  // original's namespace are absent.
  it("lists the original's namespace named in the text before the write", async () => {
    let answer: (report: SkillCheckResponse) => void = () => {};
    vi.mocked(checkSkill).mockReturnValue(new Promise((resolve) => (answer = resolve)));
    const { dialog } = await open();
    await pick("apps");
    await waitFor(() => expect(vi.mocked(checkSkill)).toHaveBeenCalledTimes(1));
    // The original's files, checked under the original's namespace.
    expect(vi.mocked(checkSkill).mock.calls[0].slice(0, 2)).toEqual([
      { org: "dev", namespace: "platform" },
      [
        { path: "SKILL.md", text: TEXT },
        { path: "references/steps.md", text: "steps" },
      ],
    ]);
    expect(vi.mocked(getSkill).mock.calls[0].slice(0, 3)).toEqual([
      { org: "dev", namespace: "platform" },
      { name: "deploy-notes", kind: "team" },
      expect.objectContaining({ includeFiles: true }),
    ]);
    expect(vi.mocked(getSkill).mock.calls[0][2]).not.toHaveProperty("revision");
    await waitFor(() => expect(vi.mocked(getLatestSkill)).toHaveBeenCalled());
    expect(fork(dialog)).toHaveAccessibleDescription("Still reading the original.");
    await userEvent.click(fork(dialog));
    expect(vi.mocked(forkSkill)).not.toHaveBeenCalled();

    answer({
      ...CHECKED,
      findings: [
        { code: "literal_namespace", path: "SKILL.md", line: 6, message: "SKILL.md:6 names platform" },
        { code: "long_description", path: "SKILL.md", line: 3, message: "SKILL.md:3 is long" },
      ],
    });
    const named = await within(dialog).findByRole("list", { name: "Where the text names the original's namespace" });
    expect(
      within(named)
        .getAllByRole("listitem")
        .map((li) => li.textContent?.replace(/\s+/g, " ")),
    ).toEqual(["The text names platform at SKILL.md:6. Sessions of apps would be told to use it."]);
    expect(dialog).toHaveTextContent(
      "Write {{loom.skill_namespace}} in the draft to name the namespace that holds the skill.",
    );
    // The person may fork anyway.
    await live(dialog);
    expect(await axeViolations(dialog)).toEqual([]);
  });

  // Fails if `expected_revision` is not the target's latest revision the dialog read, or
  // not 0 for a skill the namespace does not hold.
  it("sends the revision it showed", async () => {
    vi.mocked(getLatestSkill).mockImplementation(async (id) => (id.namespace === "apps" ? HELD : MISSING));
    const { dialog } = await open();
    await pick("apps");
    await live(dialog);
    await userEvent.click(fork(dialog));
    await waitFor(() => expect(vi.mocked(forkSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(forkSkill).mock.calls[0]).toEqual([
      { org: "dev", namespace: "apps" },
      "platform",
      "deploy-notes",
      2,
    ]);
    cleanup();

    vi.mocked(forkSkill).mockClear();
    const again = await open();
    await pick("team-b");
    await live(again.dialog);
    await userEvent.click(fork(again.dialog));
    await waitFor(() => expect(vi.mocked(forkSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(forkSkill).mock.calls[0]).toEqual([
      { org: "dev", namespace: "team-b" },
      "platform",
      "deploy-notes",
      0,
    ]);
  });

  // Fails if a stored fork leaves the person on the original, or opens another revision
  // than the one the answer names.
  it("opens the draft after the fork", async () => {
    vi.mocked(forkSkill).mockResolvedValue({ ...FORKED, revision: 4 });
    const { dialog } = await open();
    await pick("apps");
    await live(dialog);
    await userEvent.click(fork(dialog));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    const address = new URLSearchParams(window.location.search);
    expect(address.get("skill")).toBe("apps/deploy-notes");
    expect(address.get("revision")).toBe("4");
    expect(await screen.findByText("Forked deploy-notes into apps as a draft, not served yet.")).toBeInTheDocument();
  });

  // Fails if a conflict is sent again unasked, if the target is not read again, or if the
  // next press names another revision than the one then shown.
  it("shows a conflict, reads the target again and sends nothing by itself", async () => {
    const moved: SkillDetail = {
      ...HELD,
      revision: 3,
      author: "human:carl",
      history: [...(HELD.history ?? []), { act: "save", revision: 3, actor: "human:carl", at: "2026-01-03 00:00:00" }],
    };
    vi.mocked(getLatestSkill).mockResolvedValueOnce(HELD).mockResolvedValue(moved);
    vi.mocked(forkSkill).mockResolvedValueOnce({
      ...FORKED,
      written: false,
      conflict: true,
      revision: 3,
      current: { revision: 3, content_sha256: "e".repeat(64) },
    });
    const { dialog } = await open();
    await pick("apps");
    await live(dialog);
    await userEvent.click(fork(dialog));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "apps/deploy-notes is at revision 3 now, and this fork was made from revision 2. Nothing was saved.",
    );
    await waitFor(() => expect(vi.mocked(getLatestSkill)).toHaveBeenCalledTimes(2));
    await waitFor(() =>
      expect(within(dialog).getByTestId("fork-target")).toHaveTextContent("replaces revision 3 by carl"),
    );
    expect(vi.mocked(forkSkill)).toHaveBeenCalledTimes(1);
    expect(new URLSearchParams(window.location.search).get("skill")).toBe("platform/deploy-notes");

    await live(dialog);
    await userEvent.click(fork(dialog));
    await waitFor(() => expect(vi.mocked(forkSkill)).toHaveBeenCalledTimes(2));
    expect(vi.mocked(forkSkill).mock.calls[1][3]).toBe(3);
  });

  // Fails if a refused fork or one that stored nothing closes the dialog as if it had landed.
  it("shows refusals and an answer that nothing changed", async () => {
    vi.mocked(forkSkill)
      .mockResolvedValueOnce({
        ...FORKED,
        written: false,
        refusals: [{ code: "namespace_full", path: "", line: 0, message: "apps holds 200 skills, the most it takes." }],
      })
      .mockResolvedValueOnce({ ...FORKED, written: false });
    const { dialog } = await open();
    await pick("apps");
    await live(dialog);
    await userEvent.click(fork(dialog));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "The fork was not saved. apps holds 200 skills, the most it takes.",
    );
    await userEvent.click(fork(dialog));
    await waitFor(() =>
      expect(within(dialog).getByRole("alert")).toHaveTextContent(
        "Nothing to fork: apps/deploy-notes already holds this text and records this original.",
      ),
    );
    expect(screen.getByRole("dialog")).toBe(dialog);
  });

  // Fails if a refused fork is sent a second time unasked, or the server's words are absent.
  it.each([
    [404, "RESOURCE_NOT_FOUND", "no published skill `deploy-notes` in `platform` that this token reads"],
    [503, "OVERLOADED", "the namespace is busy with another write"],
  ])("shows the server's refusal and retries nothing (%i)", async (status, code, message) => {
    vi.mocked(forkSkill).mockRejectedValue(new ApiError({ status, code, message }));
    const { dialog } = await open();
    await pick("apps");
    await live(dialog);
    await userEvent.click(fork(dialog));
    const alert = await within(dialog).findByRole("alert");
    expect(alert.textContent).toContain(message.replaceAll("`", ""));
    expect(vi.mocked(forkSkill)).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("dialog")).toBe(dialog);
  });

  // Fails if Fork is live over an original that was not read, or Retry does not read it again.
  it("keeps Fork unavailable when the original cannot be read, and reads again on Retry", async () => {
    vi.mocked(getSkill)
      .mockRejectedValueOnce(new ApiError({ status: 503, code: "OVERLOADED", message: "the server is busy" }))
      .mockResolvedValueOnce(MISSING)
      .mockResolvedValue(ORIGINAL);
    const { dialog } = await open();
    await pick("apps");
    expect(await within(dialog).findByRole("alert")).toBeVisible();
    await waitFor(() => expect(fork(dialog)).toHaveAccessibleDescription("The original could not be read."));
    await userEvent.click(fork(dialog));
    expect(vi.mocked(forkSkill)).not.toHaveBeenCalled();
    expect(vi.mocked(checkSkill)).not.toHaveBeenCalled();

    // An original that serves nothing now: said, and nothing can be sent.
    await userEvent.click(within(dialog).getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(fork(dialog)).toHaveAccessibleDescription("This skill has no published revision now."));
    expect(within(dialog).getByRole("status")).toHaveTextContent("This skill has no published revision now.");
    expect(within(dialog).queryByRole("button", { name: "Retry" })).toBeNull();
    expect(vi.mocked(getSkill)).toHaveBeenCalledTimes(2);
  });

  // Fails if a target that could not be read is forked into unread.
  it("keeps Fork unavailable when the target cannot be read, and reads again on Retry", async () => {
    vi.mocked(getLatestSkill)
      .mockRejectedValueOnce(new ApiError({ status: 503, code: "OVERLOADED", message: "the server is busy" }))
      .mockResolvedValue(HELD);
    const { dialog } = await open();
    await pick("apps");
    await waitFor(() => expect(fork(dialog)).toHaveAccessibleDescription("apps could not be read."));
    await userEvent.click(within(dialog).getByRole("button", { name: "Retry" }));
    await live(dialog);
    expect(vi.mocked(getLatestSkill)).toHaveBeenCalledTimes(2);
  });

  const noteField = () => screen.getByRole("textbox", { name: "Note (optional)" }) as HTMLTextAreaElement;

  // Fails if a typed note is not sent with the fork, is sent untrimmed, or if the field
  // says nothing of what the note is for.
  it("sends the note with the fork", async () => {
    const { dialog } = await open();
    expect(noteField()).toHaveAccessibleDescription("What the fork is for.");
    fireEvent.change(noteField(), { target: { value: "  For the apps team's deploys. " } });
    // The note is the person's own: a change of the namespace picked keeps it.
    await pick("team-b");
    await pick("apps");
    expect(noteField().value).toBe("  For the apps team's deploys. ");
    await live(dialog);
    expect(await axeViolations(dialog)).toEqual([]);
    await userEvent.click(fork(dialog));
    await waitFor(() => expect(vi.mocked(forkSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(forkSkill).mock.calls[0]).toEqual([
      { org: "dev", namespace: "apps" },
      "platform",
      "deploy-notes",
      0,
      { note: "For the apps team's deploys." },
    ]);
  });

  // Fails if a conflict, which stores nothing, drops the note, or if the press after it
  // leaves the note out.
  it("keeps the note through a conflict and sends it with the next press", async () => {
    const moved: SkillDetail = {
      ...HELD,
      revision: 3,
      history: [...(HELD.history ?? []), { act: "save", revision: 3, actor: "human:carl", at: "2026-01-03 00:00:00" }],
    };
    vi.mocked(getLatestSkill).mockResolvedValueOnce(HELD).mockResolvedValue(moved);
    vi.mocked(forkSkill).mockResolvedValueOnce({
      ...FORKED,
      written: false,
      conflict: true,
      revision: 3,
      current: { revision: 3, content_sha256: "e".repeat(64) },
    });
    const { dialog } = await open();
    await pick("apps");
    fireEvent.change(noteField(), { target: { value: "For the apps team's deploys." } });
    await live(dialog);
    await userEvent.click(fork(dialog));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent("Nothing was saved.");
    expect(noteField().value).toBe("For the apps team's deploys.");
    // The note sits above the outcome, where it was written before the press.
    expect(
      noteField().compareDocumentPosition(within(dialog).getByRole("alert")) & Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();
    await waitFor(() => expect(vi.mocked(getLatestSkill)).toHaveBeenCalledTimes(2));
    await live(dialog);
    await userEvent.click(fork(dialog));
    await waitFor(() => expect(vi.mocked(forkSkill)).toHaveBeenCalledTimes(2));
    expect(vi.mocked(forkSkill).mock.calls[1].slice(3)).toEqual([3, { note: "For the apps team's deploys." }]);
  });

  // Fails if a note the server would refuse for its length can be sent with a fork, or if
  // the button does not say why it is off.
  it("keeps Fork off while the note is too long and sends nothing", async () => {
    const { dialog } = await open();
    await pick("apps");
    await live(dialog);
    fireEvent.change(noteField(), { target: { value: "a".repeat(501) } });
    expect(fork(dialog)).toHaveAttribute("aria-disabled", "true");
    expect(fork(dialog)).toHaveAccessibleDescription("The note is over 500 characters.");
    await userEvent.click(fork(dialog));
    expect(vi.mocked(forkSkill)).not.toHaveBeenCalled();
  });
});
