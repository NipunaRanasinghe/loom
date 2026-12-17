import { cleanup, fireEvent, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("../../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api")>()),
  getSkill: vi.fn(),
  getLatestSkill: vi.fn(),
  checkSkill: vi.fn(),
  saveSkill: vi.fn(),
}));
import {
  ApiError,
  checkSkill,
  getLatestSkill,
  getSkill,
  saveSkill,
  type SkillCheckResponse,
  type SkillDetail,
  type SkillEvidenceEntry,
  type SkillSaveResponse,
} from "../../api";
import { ConfirmViewport } from "../../components/ConfirmDialog";
import { ToastViewport } from "../../components/Toast";
import { useStore } from "../../lib/state";
import { axeViolations } from "../../test/axe";
import { SkillEditor } from "./SkillEditor";

// The editor of a skill's SKILL.md: which revision it opens and saves on top of, when its
// Save is live, what a conflict and a refusal leave on screen, and what closing asks.

const act = (name: string, revision: number) => ({
  act: name,
  revision,
  actor: "human:bob",
  at: "2026-01-02 03:04:05",
});
const HISTORY = [act("save", 1), act("publish", 1), act("save", 2)];
const TEXT = "---\nname: deploy-notes\ndescription: How this team deploys.\n---\n\n# Deploy\n";

const base = {
  found: true,
  namespace: "team",
  name: "deploy-notes",
  kind: "team" as const,
  description: "How this team deploys.",
  notice: "",
  content: "",
  files: [],
  state: "published" as const,
  history: HISTORY,
};
/** The latest revision, as the read of it answers: a draft, with one other file. */
const DRAFT: SkillDetail = {
  ...base,
  revision: 2,
  revision_state: "draft",
  author: "human:bob",
  unserved_content: TEXT,
  unserved_files: [{ path: "references/steps.md", bytes: 4, sha256: "a".repeat(64), text: "one\n" }],
};

const ACCEPTED: SkillCheckResponse = {
  ok: true,
  refusals: [],
  findings: [],
  name: "deploy-notes",
  description: "How this team deploys.",
  content_sha256: "f".repeat(64),
  bytes: 120,
  file_count: 2,
  operations: [],
};
const REFUSED: SkillCheckResponse = {
  ...ACCEPTED,
  ok: false,
  refusals: [
    { code: "frontmatter_name", path: "SKILL.md", line: 2, message: "SKILL.md:2 the name is not a skill name" },
  ],
};
const SAVED: SkillSaveResponse = {
  written: true,
  conflict: false,
  namespace: "team",
  name: "deploy-notes",
  revision: 3,
  refusals: [],
  current: null,
};

const TEAM = { org: "dev", namespace: "team" };
const field = () => screen.getByLabelText("SKILL.md") as HTMLTextAreaElement;
const saveButton = () => screen.getByRole("button", { name: "Send for review" });
const type = (text: string) => fireEvent.change(field(), { target: { value: text } });
const live = () => waitFor(() => expect(saveButton()).not.toHaveAttribute("aria-disabled"));

describe("The skill editor", () => {
  beforeEach(() => {
    useStore.setState({
      authed: true,
      whoami: { authenticated: true, subject: "alice", org: "dev", roles: ["writer"] },
      // The header's namespace is another one: the editor writes to the skill's own.
      identity: { org: "dev", namespace: "ns", agent: "loom-ui" },
      deniedNamespace: null,
      myNamespaces: null,
      view: "skills",
    });
    vi.mocked(getLatestSkill).mockResolvedValue(DRAFT);
    vi.mocked(checkSkill).mockResolvedValue(ACCEPTED);
    vi.mocked(saveSkill).mockResolvedValue(SAVED);
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  // Fails if the editor opens anything but the latest revision, if the save's expected
  // revision is read again at save time (a revision saved meanwhile would be replaced
  // unseen), or if the other files are not carried as they were read.
  it("saves with the revision it opened", async () => {
    const closed = vi.fn();
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={closed} />);
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    expect(within(dialog).getByText(/^Revision 2 by bob, saved /)).toBeInTheDocument();
    expect(within(dialog).getByText(/1 other file is saved with it, unchanged/)).toBeInTheDocument();
    // The read is of the latest revision in the skill's namespace, with the files' text
    // to carry.
    expect(vi.mocked(getLatestSkill)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(getLatestSkill).mock.calls[0].slice(0, 2)).toEqual([TEAM, "deploy-notes"]);
    expect(vi.mocked(getLatestSkill).mock.calls[0][2]).toMatchObject({ includeFiles: true });
    // The check runs when the editor opens, on the text and the files it will save.
    await waitFor(() => expect(vi.mocked(checkSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(checkSkill).mock.calls[0][0]).toEqual(TEAM);
    expect(vi.mocked(checkSkill).mock.calls[0][1]).toEqual([
      { path: "SKILL.md", text: TEXT },
      { path: "references/steps.md", text: "one\n" },
    ]);
    await live();
    expect(await axeViolations(dialog)).toEqual([]);

    // A later read would answer a newer revision: the save must not make one.
    vi.mocked(getLatestSkill).mockResolvedValue({ ...DRAFT, revision: 5 });
    vi.mocked(getSkill).mockResolvedValue({ ...DRAFT, revision: 5 });
    type(`${TEXT}More.\n`);
    await waitFor(() => expect(vi.mocked(checkSkill)).toHaveBeenCalledTimes(2));
    await live();
    await userEvent.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(getLatestSkill)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(getSkill)).not.toHaveBeenCalled();
    expect(vi.mocked(saveSkill)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([
      TEAM,
      [
        { path: "SKILL.md", text: `${TEXT}More.\n` },
        { path: "references/steps.md", text: "one\n" },
      ],
      2,
    ]);
  });

  // Fails if the editor does not draw the line the check answers under the text with how
  // much of the description it carries, says nothing of a text that is not listed, or
  // draws a line for a text without a description.
  it("shows the line the text would be listed by", async () => {
    const line = "- team/deploy-notes: How this team deploys.";
    vi.mocked(checkSkill).mockResolvedValue({ ...ACCEPTED, listing_line: line });
    const { container, unmount } = render(<SkillEditor namespace="team" name="deploy-notes" onClose={vi.fn()} />);
    const section = await screen.findByRole("region", { name: "In the session listing" });
    expect(within(section).getByTestId("skill-listing-line").textContent).toBe(line);
    expect(within(section).getByText("22 of 22 description characters reach a session's listing")).toBeInTheDocument();
    // Under the text, above what the check found.
    expect(field().compareDocumentPosition(section)).toBe(Node.DOCUMENT_POSITION_FOLLOWING);
    expect(await axeViolations(container)).toEqual([]);
    unmount();

    vi.mocked(checkSkill).mockResolvedValue({ ...ACCEPTED, listing_line: "" });
    const hidden = render(<SkillEditor namespace="team" name="deploy-notes" onClose={vi.fn()} />);
    const quiet = await screen.findByRole("region", { name: "In the session listing" });
    expect(within(quiet).getByText("Not listed: reached by name only")).toBeInTheDocument();
    hidden.unmount();

    // No description: the check's own list says so, and there is no line to show.
    for (const answer of [{ ...REFUSED, description: "", listing_line: "" }, ACCEPTED]) {
      vi.mocked(checkSkill).mockResolvedValue(answer);
      const none = render(<SkillEditor namespace="team" name="deploy-notes" onClose={vi.fn()} />);
      await waitFor(() => expect(checkSkill).toHaveBeenCalled());
      await screen.findAllByText(/Blocks saving|No package rule refuses it/);
      expect(screen.queryByRole("region", { name: "In the session listing" })).toBeNull();
      none.unmount();
      vi.mocked(checkSkill).mockClear();
    }
  });

  // Fails if Save is live while the check refuses, while the check answered for text that
  // is no longer in the editor, or after a check that failed.
  it("keeps Save off while the check refuses", async () => {
    vi.mocked(checkSkill).mockResolvedValue(REFUSED);
    const user = userEvent.setup();
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={() => {}} />);
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    const blocks = await within(dialog).findByRole("list", { name: "Blocks saving" });
    expect(within(blocks).getByText(/the name is not a skill name/)).toBeInTheDocument();
    // The list is named for what it does here, not "Refused".
    expect(within(dialog).queryByRole("heading", { name: /^Refused/ })).toBeNull();
    expect(saveButton()).toHaveAttribute("aria-disabled", "true");
    expect(saveButton()).toHaveAccessibleDescription(/Blocks saving/);
    await user.click(saveButton());
    expect(vi.mocked(saveSkill)).not.toHaveBeenCalled();

    // An accepted check of the old text does not enable a save of the new text.
    vi.mocked(checkSkill).mockResolvedValue(ACCEPTED);
    type(`${TEXT}One.\n`);
    await live();
    let answer: (report: SkillCheckResponse) => void = () => {};
    vi.mocked(checkSkill).mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)));
    type(`${TEXT}Two.\n`);
    expect(saveButton()).toHaveAttribute("aria-disabled", "true");
    await waitFor(() => expect(vi.mocked(checkSkill).mock.lastCall?.[1][0].text).toBe(`${TEXT}Two.\n`));
    expect(saveButton()).toHaveAttribute("aria-disabled", "true");
    await user.click(saveButton());
    expect(vi.mocked(saveSkill)).not.toHaveBeenCalled();
    answer(ACCEPTED);
    await live();

    // A check that failed says so, and a save is not offered on the last answer before it.
    vi.mocked(checkSkill).mockRejectedValueOnce(new ApiError({ status: 500, message: "boom" }));
    type(`${TEXT}Three.\n`);
    expect(await within(dialog).findByText(/The text was not checked/)).toBeInTheDocument();
    expect(saveButton()).toHaveAttribute("aria-disabled", "true");
    await user.click(saveButton());
    expect(vi.mocked(saveSkill)).not.toHaveBeenCalled();
    expect(await axeViolations(dialog)).toEqual([]);
  });

  // Fails if a text that names another skill can be saved from this skill's editor: it
  // would be saved under that name, on top of a revision of this one.
  it("keeps Save off when the text names another skill", async () => {
    vi.mocked(checkSkill).mockResolvedValue({ ...ACCEPTED, name: "other-notes" });
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={() => {}} />);
    await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(saveButton()).toHaveAccessibleDescription(/must stay deploy-notes/));
    expect(saveButton()).toHaveAttribute("aria-disabled", "true");
  });

  // Fails if a conflict overwrites the newer revision, replaces the person's text with it,
  // or saves again on top of the revision that was already replaced, or if a save of the
  // newer revision's own text, or a cancel after the conflict, leaves the page on the
  // revision it read before the conflict.
  it("shows the newer revision on a conflict", async () => {
    const theirs = "---\nname: deploy-notes\ndescription: Theirs.\n---\n\n# Theirs\n";
    const mine = `${TEXT}Mine.\n`;
    const conflict: SkillSaveResponse = {
      ...SAVED,
      written: false,
      conflict: true,
      revision: 3,
      current: { revision: 3, content_sha256: "c".repeat(64) },
    };
    const newer: SkillDetail = {
      ...DRAFT,
      revision: 3,
      author: "human:carol",
      unserved_content: theirs,
      unserved_files: [{ path: "references/steps.md", bytes: 4, sha256: "b".repeat(64), text: "two\n" }],
      history: [...HISTORY, { ...act("save", 3), actor: "human:carol" }],
    };
    vi.mocked(saveSkill).mockResolvedValueOnce(conflict);
    const closed = vi.fn();
    const user = userEvent.setup();
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={closed} />);
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    type(mine);
    await live();
    vi.mocked(getSkill).mockResolvedValueOnce(newer);
    await user.click(saveButton());

    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      /^The latest revision of deploy-notes is revision 3 by carol, saved .*\. Merge it into your text, then save again\.$/,
    );
    expect(vi.mocked(getSkill).mock.lastCall?.slice(0, 2)).toEqual([TEAM, { name: "deploy-notes", kind: "team" }]);
    expect(vi.mocked(getSkill).mock.lastCall?.[2]).toMatchObject({ revision: 3, includeFiles: true });
    expect(within(dialog).getByTestId("skill-newer").textContent).toBe(theirs);
    // Nothing of the person's text is lost, and nothing was closed.
    expect(field().value).toBe(mine);
    expect(closed).not.toHaveBeenCalled();
    expect(await axeViolations(dialog)).toEqual([]);

    // The next save is on top of the revision shown, with that revision's other files.
    await live();
    await user.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[1]).toEqual([
      TEAM,
      [
        { path: "SKILL.md", text: mine },
        { path: "references/steps.md", text: "two\n" },
      ],
      3,
    ]);
    cleanup();

    // The person takes revision 3's text as it is: the save stores nothing and answers
    // revision 3, which the page has not read.
    closed.mockClear();
    vi.mocked(saveSkill)
      .mockResolvedValueOnce(conflict)
      .mockResolvedValueOnce({ ...SAVED, written: false, revision: 3 });
    vi.mocked(getSkill).mockResolvedValueOnce(newer);
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={closed} />);
    await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    type(mine);
    await live();
    await user.click(saveButton());
    await screen.findByTestId("skill-newer");
    type(theirs);
    await live();
    await user.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalled());
    expect(closed).toHaveBeenCalledWith(true);
    cleanup();

    // The person cancels after the conflict: the page still shows the revision the
    // conflict replaced.
    closed.mockClear();
    vi.mocked(saveSkill).mockResolvedValueOnce(conflict);
    vi.mocked(getSkill).mockResolvedValueOnce(newer);
    render(
      <>
        <SkillEditor namespace="team" name="deploy-notes" onClose={closed} />
        <ConfirmViewport />
      </>,
    );
    const left = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    type(mine);
    await live();
    await user.click(saveButton());
    await screen.findByTestId("skill-newer");
    await user.click(within(left).getByRole("button", { name: "Cancel" }));
    await user.click(
      within(await screen.findByRole("dialog", { name: "Discard changes?" })).getByRole("button", { name: "Discard" }),
    );
    await waitFor(() => expect(closed).toHaveBeenCalled());
    expect(closed).toHaveBeenCalledWith(true);
  });

  // Fails if a new skill's text can be saved under another name on the revision a
  // conflict read: the other skill would get this one's files, on top of a revision
  // number that is not its own.
  it("saves on a held name's revision under that name alone", async () => {
    const mine = TEXT.replace("# Deploy", "# Mine");
    vi.mocked(saveSkill).mockResolvedValueOnce({
      ...SAVED,
      written: false,
      conflict: true,
      revision: 2,
      current: { revision: 2, content_sha256: "c".repeat(64) },
    });
    vi.mocked(getSkill).mockResolvedValueOnce(DRAFT);
    const closed = vi.fn();
    const user = userEvent.setup();
    render(<SkillEditor namespace="team" name={null} onClose={closed} />);
    const dialog = await screen.findByRole("dialog", { name: "New skill" });
    type(mine);
    await live();
    await user.click(saveButton());
    await within(dialog).findByTestId("skill-newer");
    expect(within(dialog).getByText(/1 other file is saved with it, unchanged/)).toBeInTheDocument();

    // The text now names another skill: nothing is saved on deploy-notes's revision.
    vi.mocked(checkSkill).mockResolvedValue({ ...ACCEPTED, name: "my-notes" });
    type(mine.replace("name: deploy-notes", "name: my-notes"));
    await waitFor(() => expect(saveButton()).toHaveAccessibleDescription(/must stay deploy-notes/));
    expect(saveButton()).toHaveAttribute("aria-disabled", "true");
    await user.click(saveButton());
    expect(vi.mocked(saveSkill)).toHaveBeenCalledTimes(1);

    // Under the held name again, the save is on that revision, with its other file.
    vi.mocked(checkSkill).mockResolvedValue(ACCEPTED);
    type(mine);
    await live();
    await user.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[1]).toEqual([
      TEAM,
      [
        { path: "SKILL.md", text: mine },
        { path: "references/steps.md", text: "one\n" },
      ],
      2,
    ]);
  });

  // Fails if a new skill whose name the namespace already holds is told that a revision
  // was saved while it was edited, or is not told which skill's revision it must merge.
  it("names the skill that holds a new skill's name", async () => {
    const mine = TEXT.replace("# Deploy", "# Mine");
    vi.mocked(saveSkill).mockResolvedValueOnce({
      ...SAVED,
      written: false,
      conflict: true,
      revision: 2,
      current: { revision: 2, content_sha256: "c".repeat(64) },
    });
    vi.mocked(getSkill).mockResolvedValueOnce(DRAFT);
    const closed = vi.fn();
    const user = userEvent.setup();
    render(<SkillEditor namespace="team" name={null} onClose={closed} />);
    const dialog = await screen.findByRole("dialog", { name: "New skill" });
    type(mine);
    await live();
    await user.click(saveButton());

    const alert = await within(dialog).findByRole("alert");
    expect(alert).toHaveTextContent(
      /^The latest revision of deploy-notes is revision 2 by bob, saved .*\. Merge it into your text, then save again\.$/,
    );
    // Revision 2 was saved before this editor opened: nothing says otherwise.
    expect(alert).not.toHaveTextContent(/while you edited/);
    expect(within(dialog).getByTestId("skill-newer").textContent).toBe(TEXT);
    expect(field().value).toBe(mine);
    expect(closed).not.toHaveBeenCalled();

    // The next save is on top of the revision that holds the name.
    await live();
    await user.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[1][2]).toBe(2);
  });

  // Fails if a skill deleted while its editor is open is worded as a newer revision that
  // could not be read, or leaves an editor whose every later save conflicts.
  it("starts a skill again when it was deleted while its editor was open", async () => {
    const mine = `${TEXT}Mine.\n`;
    vi.mocked(saveSkill).mockResolvedValueOnce({
      ...SAVED,
      written: false,
      conflict: true,
      revision: 0,
      current: { revision: 0, content_sha256: "" },
    });
    const closed = vi.fn();
    const user = userEvent.setup();
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={closed} />);
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    type(mine);
    await live();
    await user.click(saveButton());

    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      /^There is no skill named deploy-notes in team now\. Nothing was saved: save again to start it as a new skill\.$/,
    );
    // There is no revision to read or to show beside the text.
    expect(vi.mocked(getSkill)).not.toHaveBeenCalled();
    expect(within(dialog).queryByTestId("skill-newer")).toBeNull();
    expect(within(dialog).getByText(/A new skill in team/)).toBeInTheDocument();
    expect(field().value).toBe(mine);
    expect(closed).not.toHaveBeenCalled();
    expect(await axeViolations(dialog)).toEqual([]);

    // The next save starts the skill, with the other files the editor opened.
    await live();
    await user.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[1]).toEqual([
      TEAM,
      [
        { path: "SKILL.md", text: mine },
        { path: "references/steps.md", text: "one\n" },
      ],
      0,
    ]);
  });

  // Fails if a latest revision the read does not answer is worded as a change made while
  // the text was edited, if the editor closes or drops the text, or if a cancel then
  // leaves the page on the revision the conflict replaced.
  it("says which revision it could not read", async () => {
    vi.mocked(saveSkill).mockResolvedValueOnce({
      ...SAVED,
      written: false,
      conflict: true,
      revision: 3,
      current: { revision: 3, content_sha256: "c".repeat(64) },
    });
    vi.mocked(getSkill).mockResolvedValueOnce({ ...base, found: false, history: [] });
    const closed = vi.fn();
    const user = userEvent.setup();
    render(
      <>
        <SkillEditor namespace="team" name="deploy-notes" onClose={closed} />
        <ConfirmViewport />
      </>,
    );
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    type(`${TEXT}Kept.\n`);
    await live();
    await user.click(saveButton());
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      /^The draft was not saved\. The latest revision of deploy-notes is revision 3, and it could not be read\.$/,
    );
    expect(within(dialog).queryByTestId("skill-newer")).toBeNull();
    expect(field().value).toBe(`${TEXT}Kept.\n`);
    expect(closed).not.toHaveBeenCalled();

    // The person cancels: revision 3 is still one the page has not read.
    await user.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await user.click(
      within(await screen.findByRole("dialog", { name: "Discard changes?" })).getByRole("button", { name: "Discard" }),
    );
    await waitFor(() => expect(closed).toHaveBeenCalled());
    expect(closed).toHaveBeenCalledWith(true);
  });

  // Fails if a save that stored nothing because the skill already holds this text, at a
  // revision the editor did not open (a repeat of a save whose answer was lost), leaves
  // the page on what it read before the save, or if a save of the text of the revision
  // the editor opened reads the page again.
  it("reads the page again when the answer names a revision it did not open", async () => {
    vi.mocked(saveSkill).mockResolvedValueOnce({ ...SAVED, written: false, revision: 3 });
    const closed = vi.fn();
    const user = userEvent.setup();
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={closed} />);
    await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    type(`${TEXT}Sent twice.\n`);
    await live();
    await user.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    cleanup();

    // The revision the editor opened already holds the text: the page shows it.
    closed.mockClear();
    vi.mocked(saveSkill).mockResolvedValueOnce({ ...SAVED, written: false, revision: 2 });
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={closed} />);
    await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    await live();
    await user.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(false));
  });

  // Fails if closing an editor with typed text drops it without asking, if an untouched
  // editor asks, or if leaving the page with typed text raises no warning.
  it("asks before dropping unsent text", async () => {
    const closed = vi.fn();
    const user = userEvent.setup();
    render(
      <>
        <SkillEditor namespace="team" name="deploy-notes" onClose={closed} />
        <ConfirmViewport />
      </>,
    );
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    const leaving = () => {
      const event = new Event("beforeunload", { cancelable: true });
      window.dispatchEvent(event);
      return event.defaultPrevented;
    };
    expect(leaving()).toBe(false);

    type(`${TEXT}Unsent.\n`);
    expect(leaving()).toBe(true);
    await user.click(within(dialog).getByRole("button", { name: "Cancel" }));
    const ask = await screen.findByRole("dialog", { name: "Discard changes?" });
    await user.click(within(ask).getByRole("button", { name: "Keep editing" }));
    expect(closed).not.toHaveBeenCalled();
    expect(field().value).toBe(`${TEXT}Unsent.\n`);

    await user.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await user.click(
      within(await screen.findByRole("dialog", { name: "Discard changes?" })).getByRole("button", { name: "Discard" }),
    );
    await waitFor(() => expect(closed).toHaveBeenCalledWith(false));
    cleanup();

    // Nothing typed: closing asks nothing.
    closed.mockClear();
    render(
      <>
        <SkillEditor namespace="team" name="deploy-notes" onClose={closed} />
        <ConfirmViewport />
      </>,
    );
    const untouched = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    await user.click(within(untouched).getByRole("button", { name: "Cancel" }));
    expect(closed).toHaveBeenCalledWith(false);
    expect(screen.queryByRole("dialog", { name: "Discard changes?" })).toBeNull();
  });

  // Fails if an editor save names a source, a note or anything but the files and the
  // revision, or if a new skill reads one first or saves on top of a revision.
  it("sends no source", async () => {
    const closed = vi.fn();
    render(<SkillEditor namespace="team" name={null} onClose={closed} />);
    const dialog = await screen.findByRole("dialog", { name: "New skill" });
    expect(within(dialog).getByText(/A new skill in team/)).toBeInTheDocument();
    expect(field().value).toMatch(/^---\nname:\ndescription:\n---\n/);
    expect(vi.mocked(getLatestSkill)).not.toHaveBeenCalled();
    type(TEXT);
    await live();
    await userEvent.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([TEAM, [{ path: "SKILL.md", text: TEXT }], 0]);
  });

  // Fails if a save the server refuses closes the editor, reads as saved, hides the
  // server's reason or drops the text.
  it("keeps the text and shows the reason when the server refuses a save", async () => {
    vi.mocked(saveSkill).mockResolvedValueOnce({
      ...SAVED,
      written: false,
      revision: 2,
      refusals: [
        { code: "skills_max", path: "", line: 0, message: "the namespace holds 200 skills, the most it takes" },
      ],
    });
    const closed = vi.fn();
    const user = userEvent.setup();
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={closed} />);
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    type(`${TEXT}Kept.\n`);
    await live();
    await user.click(saveButton());
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      /The draft was not saved\..*the namespace holds 200 skills, the most it takes/,
    );
    expect(field().value).toBe(`${TEXT}Kept.\n`);
    expect(closed).not.toHaveBeenCalled();

    // A refusal that is an error (a rollout still under way) is worded the same way.
    vi.mocked(saveSkill).mockRejectedValueOnce(
      new ApiError({ status: 503, code: "OVERLOADED", message: "not every replica stores skills yet" }),
    );
    await user.click(saveButton());
    await waitFor(() =>
      expect(within(dialog).getByRole("alert")).toHaveTextContent(/not every replica stores skills yet/),
    );
    expect(field().value).toBe(`${TEXT}Kept.\n`);
    expect(closed).not.toHaveBeenCalled();
  });

  // Fails if a skill that is not there, or that the caller may not read, opens an editor
  // on empty text that a save would start a new skill from.
  it("opens no editor for a skill it cannot read", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue({ ...base, found: false, history: [] });
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={() => {}} />);
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    expect(await within(dialog).findByText("No skill with this name on this server.")).toBeInTheDocument();
    expect(screen.queryByLabelText("SKILL.md")).toBeNull();
    expect(screen.queryByRole("button", { name: "Send for review" })).toBeNull();
    expect(vi.mocked(checkSkill)).not.toHaveBeenCalled();
  });
  const RUN: SkillEvidenceEntry = { position: 1, kind: "run", namespace: "team", id: "run-2f4d8f0c", available: true };
  const MEMORY: SkillEvidenceEntry = {
    position: 2,
    kind: "memory",
    namespace: "journal",
    id: "0b0e7a52-3c1d-4f6e-9a57-2f4d8f0c6a11",
    available: true,
  };
  const GONE: SkillEvidenceEntry = {
    position: 3,
    kind: "memory",
    namespace: "team",
    id: "5d2f1c77-9a41-4e0b-8c1d-7e6a4b3f2d10",
    available: false,
  };
  /** The draft with the entries a read answered of it. */
  const citing = (entries: SkillEvidenceEntry[], count = entries.length): SkillDetail => ({
    ...DRAFT,
    evidence: entries,
    evidence_count: count,
    evidence_withheld: count > entries.length,
  });
  /** An entry as a save names it. */
  const named = ({ kind, namespace, id }: SkillEvidenceEntry) => ({ kind, namespace, id });
  const FILES = [
    { path: "SKILL.md", text: TEXT },
    { path: "references/steps.md", text: "one\n" },
  ];
  const group = (dialog: HTMLElement) => within(dialog).getByRole("group", { name: "Evidence this draft cites" });
  const box = (id: string) => screen.getByRole("checkbox", { name: new RegExp(id) });

  // Fails if the editor does not read the revision's evidence, if a save drops an entry the
  // person left checked or keeps one they unchecked, if an entry put back is left out, if
  // an entry is sent with more than its kind, namespace and id, or if a save with every
  // entry unchecked sends no list: the server would then be told nothing of the choice.
  it("sends the kept evidence with the save", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(citing([RUN, MEMORY]));
    const closed = vi.fn();
    const user = userEvent.setup();
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={closed} />);
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    expect(vi.mocked(getLatestSkill).mock.calls[0][2]).toMatchObject({ includeFiles: true, includeEvidence: true });
    expect(
      within(group(dialog))
        .getAllByRole("checkbox")
        .map((c) => [c.getAttribute("aria-checked"), c.hasAttribute("disabled")]),
    ).toEqual([
      ["true", false],
      ["true", false],
    ]);
    expect(group(dialog)).toHaveTextContent(`Run team ${RUN.id}`);
    expect(group(dialog)).toHaveTextContent(`Memory journal ${MEMORY.id}`);
    expect(await axeViolations(dialog)).toEqual([]);

    // Taken out, put back, and the other taken out: the save names the one left checked.
    await user.click(box(RUN.id));
    await user.click(box(RUN.id));
    await user.click(box(MEMORY.id));
    expect(box(MEMORY.id)).toHaveAttribute("aria-checked", "false");
    await live();
    await user.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    // The same text with fewer entries is a save of its own.
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([TEAM, FILES, 2, { evidence: [named(RUN)] }]);
    cleanup();

    vi.mocked(saveSkill).mockClear();
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={closed} />);
    await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    await user.click(box(RUN.id));
    await user.click(box(MEMORY.id));
    await live();
    await user.click(saveButton());
    await waitFor(() => expect(vi.mocked(saveSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([TEAM, FILES, 2, { evidence: [] }]);
  });

  // Fails if a gone entry can be kept (the server refuses a save that cites a row that does
  // not exist), if it is hidden instead of drawn disabled with its reason, or if a save
  // from an untouched selection sends it.
  it("leaves a gone entry out and says so", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(citing([RUN, GONE]));
    const closed = vi.fn();
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={closed} />);
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    const gone = box(GONE.id);
    expect(gone).toHaveAttribute("aria-checked", "false");
    expect(gone).toBeDisabled();
    expect(gone).toHaveAccessibleName(`Memory team ${GONE.id} gone: a draft cannot cite it`);
    expect(box(RUN.id)).toHaveAttribute("aria-checked", "true");
    expect(
      within(dialog).getByText("1 entry no longer exists. A save from here will not carry it."),
    ).toBeInTheDocument();
    // The way out of a blocked draft: the same text, sent again, names the entry that exists.
    await live();
    await userEvent.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([TEAM, FILES, 2, { evidence: [named(RUN)] }]);
  });

  // Fails if the dialog does not say, before the save, how many entries the reader was not
  // answered and how many are gone, counts them otherwise than from the server's count and
  // answer, or says either line of a revision whose entries are all answered and exist.
  it("says which entries a save from here will not carry", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(citing([RUN, GONE, { ...GONE, position: 4, id: "gone-2" }], 6));
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={vi.fn()} />);
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    expect(
      within(dialog).getByText(
        "3 entries of revision 2 are in namespaces you cannot read. A save from here will not carry them.",
      ),
    ).toBeInTheDocument();
    expect(
      within(dialog).getByText("2 entries no longer exist. A save from here will not carry them."),
    ).toBeInTheDocument();
    cleanup();

    // Every entry is withheld: the line, and no group to pick from.
    vi.mocked(getLatestSkill).mockResolvedValue(citing([], 1));
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={vi.fn()} />);
    const none = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    expect(
      within(none).getByText(
        "1 entry of revision 2 is in namespaces you cannot read. A save from here will not carry it.",
      ),
    ).toBeInTheDocument();
    expect(within(none).queryByRole("group", { name: "Evidence this draft cites" })).toBeNull();
    cleanup();

    vi.mocked(getLatestSkill).mockResolvedValue(citing([RUN, MEMORY]));
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={vi.fn()} />);
    const all = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    expect(within(all).queryByText(/A save from here will not carry/)).toBeNull();
  });

  // Fails if a save that a server one release behind stored without its evidence reads as
  // an ordinary save, or if a save whose evidence was recorded is said to have lost it.
  it("says when the server ignored it", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(citing([RUN]));
    vi.mocked(saveSkill).mockResolvedValueOnce({ ...SAVED, ignored_args: ["evidence"] });
    const closed = vi.fn();
    render(
      <>
        <SkillEditor namespace="team" name="deploy-notes" onClose={closed} />
        <ToastViewport />
      </>,
    );
    await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    await live();
    await userEvent.click(saveButton());
    expect(
      await screen.findByText(
        "Saved revision 3 of deploy-notes as a draft. This server did not record its evidence: it is one release behind.",
      ),
    ).toBeInTheDocument();
    expect(closed).toHaveBeenCalledWith(true);
    cleanup();

    render(
      <>
        <SkillEditor namespace="team" name="deploy-notes" onClose={closed} />
        <ToastViewport />
      </>,
    );
    await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    await live();
    await userEvent.click(saveButton());
    expect(await screen.findByText("Saved revision 3 of deploy-notes as a draft, not served yet.")).toBeInTheDocument();
    expect(screen.queryByText(/did not record its evidence/)).toBeNull();
  });

  // Fails if a save of a revision that named no evidence sends the field (also as an empty
  // list), or if such a revision, an answer without the fields, or a new skill draws the
  // group.
  it("sends no evidence for a revision that named none", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(citing([]));
    const closed = vi.fn();
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={closed} />);
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    expect(within(dialog).queryByRole("group", { name: "Evidence this draft cites" })).toBeNull();
    expect(within(dialog).queryByRole("checkbox")).toBeNull();
    type(`${TEXT}More.\n`);
    await live();
    await userEvent.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([
      TEAM,
      [{ path: "SKILL.md", text: `${TEXT}More.\n` }, FILES[1]],
      2,
    ]);
    cleanup();

    // A server one release behind answers none of the fields.
    vi.mocked(getLatestSkill).mockResolvedValue(DRAFT);
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={closed} />);
    const older = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    expect(within(older).queryByRole("group", { name: "Evidence this draft cites" })).toBeNull();
    cleanup();

    render(<SkillEditor namespace="team" name={null} onClose={closed} />);
    const fresh = await screen.findByRole("dialog", { name: "New skill" });
    expect(within(fresh).queryByRole("group", { name: "Evidence this draft cites" })).toBeNull();
  });

  // Fails if closing an editor whose only change is an entry taken out drops it without
  // asking, if the question speaks of typed text, if leaving the page then raises no
  // warning, or if a selection put back as it was still asks.
  it("asks before discarding a changed selection", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(citing([RUN, MEMORY]));
    const closed = vi.fn();
    const user = userEvent.setup();
    render(
      <>
        <SkillEditor namespace="team" name="deploy-notes" onClose={closed} />
        <ConfirmViewport />
      </>,
    );
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    const leaving = () => {
      const event = new Event("beforeunload", { cancelable: true });
      window.dispatchEvent(event);
      return event.defaultPrevented;
    };
    expect(leaving()).toBe(false);

    await user.click(box(MEMORY.id));
    expect(leaving()).toBe(true);
    await user.click(within(dialog).getByRole("button", { name: "Cancel" }));
    const ask = await screen.findByRole("dialog", { name: "Discard changes?" });
    expect(within(ask).getByText("Your changes are not saved.")).toBeVisible();
    await user.click(within(ask).getByRole("button", { name: "Keep editing" }));
    expect(closed).not.toHaveBeenCalled();
    expect(box(MEMORY.id)).toHaveAttribute("aria-checked", "false");

    // Put back: nothing is unsent, and closing asks nothing.
    await user.click(box(MEMORY.id));
    expect(leaving()).toBe(false);
    await user.click(within(dialog).getByRole("button", { name: "Cancel" }));
    expect(closed).toHaveBeenCalledWith(false);
    expect(screen.queryByRole("dialog", { name: "Discard changes?" })).toBeNull();
  });

  // Fails if the read after a conflict leaves the newer revision's evidence out, if the
  // entries shown stay the replaced revision's, or if an entry unchecked before the
  // conflict stays unchecked on a revision that never showed it as a choice.
  it("starts the selection again from the newer revision after a conflict", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(citing([RUN, MEMORY]));
    vi.mocked(saveSkill).mockResolvedValueOnce({
      ...SAVED,
      written: false,
      conflict: true,
      revision: 3,
      current: { revision: 3, content_sha256: "c".repeat(64) },
    });
    const theirs: SkillEvidenceEntry = { ...MEMORY, position: 1 };
    vi.mocked(getSkill).mockResolvedValueOnce({
      ...citing([theirs, { ...GONE, position: 2 }]),
      revision: 3,
      history: [...HISTORY, act("save", 3)],
    });
    const closed = vi.fn();
    const user = userEvent.setup();
    render(<SkillEditor namespace="team" name="deploy-notes" onClose={closed} />);
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    // Position 1 is taken out of revision 2's list.
    await user.click(box(RUN.id));
    await live();
    await user.click(saveButton());

    expect(await within(dialog).findByRole("alert")).toHaveTextContent(/The latest revision of deploy-notes is/);
    expect(vi.mocked(getSkill).mock.lastCall?.[2]).toMatchObject({ revision: 3, includeEvidence: true });
    // Revision 3's entries, its position 1 checked.
    expect(within(group(dialog)).getAllByRole("checkbox")).toHaveLength(2);
    expect(within(dialog).queryByRole("checkbox", { name: new RegExp(RUN.id) })).toBeNull();
    expect(box(MEMORY.id)).toHaveAttribute("aria-checked", "true");

    await live();
    await user.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[1]).toEqual([TEAM, FILES, 3, { evidence: [named(MEMORY)] }]);
  });

  const noteField = () => screen.getByRole("textbox", { name: "Note (optional)" }) as HTMLTextAreaElement;
  const citeButton = () => screen.getByRole("button", { name: "Cite a run or a memory…" });
  const idField = (label = "Run id") => screen.getByRole("textbox", { name: label }) as HTMLInputElement;
  const addButton = () => screen.getByRole("button", { name: "Add" });
  /** Opens the editor of the draft and waits for its text. */
  const openEditor = async (closed: (saved: boolean) => void = vi.fn()) => {
    render(
      <>
        <SkillEditor namespace="team" name="deploy-notes" onClose={closed} />
        <ConfirmViewport />
      </>,
    );
    const dialog = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
    await waitFor(() => expect(field().value).toBe(TEXT));
    return dialog;
  };
  /** Types an id in the row's field and presses Add. */
  const citeById = async (id: string, label = "Run id") => {
    fireEvent.change(idField(label), { target: { value: id } });
    await userEvent.click(addButton());
  };
  const added = (id: string, kind = "run") => ({ kind, namespace: "team", id });
  const UNREADABLE = (n: number) => ({
    code: "evidence_unreadable",
    path: "",
    line: 0,
    message: `evidence entry ${n} names no row this token can read: it does not exist, or its namespace is not this token's to read`,
  });

  // Fails if a typed note is not sent, is sent with the spaces around it, or replaces the
  // evidence a save names.
  it("sends the note with the save, trimmed", async () => {
    const closed = vi.fn();
    const dialog = await openEditor(closed);
    expect(noteField()).toHaveAccessibleDescription(
      "What this revision changes and why. Reviewers read it in History.",
    );
    // Under the text and its check, where it is written after both are read.
    expect(field().compareDocumentPosition(noteField()) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    fireEvent.change(noteField(), { target: { value: "  Adds the rollback step.\n" } });
    expect(await axeViolations(dialog)).toEqual([]);
    await live();
    await userEvent.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([TEAM, FILES, 2, { note: "Adds the rollback step." }]);
    cleanup();

    vi.mocked(saveSkill).mockClear();
    vi.mocked(getLatestSkill).mockResolvedValue(citing([RUN]));
    await openEditor(closed);
    fireEvent.change(noteField(), { target: { value: "Adds the rollback step." } });
    await live();
    await userEvent.click(saveButton());
    await waitFor(() => expect(vi.mocked(saveSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([
      TEAM,
      FILES,
      2,
      { evidence: [named(RUN)], note: "Adds the rollback step." },
    ]);
  });

  // Fails if a note the server would refuse for its length can be sent, or if the control
  // does not say why it is off.
  it("keeps Send for review off while the note is too long and sends nothing", async () => {
    const dialog = await openEditor();
    await live();
    fireEvent.change(noteField(), { target: { value: "a".repeat(501) } });
    expect(within(dialog).getByText("At most 500 characters.")).toBeInTheDocument();
    expect(saveButton()).toHaveAttribute("aria-disabled", "true");
    expect(saveButton()).toHaveAccessibleDescription("The note is over 500 characters.");
    await userEvent.click(saveButton());
    expect(vi.mocked(saveSkill)).not.toHaveBeenCalled();
    fireEvent.change(noteField(), { target: { value: "a".repeat(500) } });
    await live();
  });

  // Fails if an added entry is not sent, is sent before the entries kept, or is named in
  // the header's namespace instead of the one that holds the skill.
  it("cites a run by id after the kept entries", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(citing([RUN]));
    const closed = vi.fn();
    const dialog = await openEditor(closed);
    expect(citeButton()).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByRole("textbox", { name: "Run id" })).toBeNull();
    await userEvent.click(citeButton());
    expect(citeButton()).toHaveAttribute("aria-expanded", "true");
    expect(screen.getByRole("radio", { name: "Run" })).toBeChecked();
    expect(idField()).toHaveAccessibleDescription("The id of a run in team.");
    expect(idField()).toHaveAttribute("maxlength", "128");
    // Nothing to add yet.
    expect(addButton()).toBeDisabled();
    await citeById(" run-9 ");
    expect(group(dialog)).toHaveTextContent("Run team run-9");
    expect(within(group(dialog)).getByRole("button", { name: "Remove run run-9" })).toBeInTheDocument();
    await live();
    await userEvent.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([
      TEAM,
      FILES,
      2,
      { evidence: [named(RUN), { kind: "run", namespace: "team", id: "run-9" }] },
    ]);
  });

  // Fails if a draft whose revision names no evidence, or a new skill, cannot cite an
  // entry, or if the kind chosen is not the kind sent.
  it("cites a memory on a revision that named none, and on a new skill", async () => {
    const id = "0b0e7a52-3c1d-4f6e-9a57-2f4d8f0c6a11";
    const closed = vi.fn();
    const dialog = await openEditor(closed);
    expect(within(dialog).queryByRole("group", { name: "Evidence this draft cites" })).toBeNull();
    await userEvent.click(citeButton());
    await userEvent.click(screen.getByRole("radio", { name: "Memory" }));
    expect(idField("Memory id")).toHaveAccessibleDescription("The id of a memory in team.");
    await citeById(id, "Memory id");
    expect(group(dialog)).toHaveTextContent(`Memory team ${id}`);
    await live();
    await userEvent.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([TEAM, FILES, 2, { evidence: [added(id, "memory")] }]);
    cleanup();

    vi.mocked(saveSkill).mockClear();
    render(<SkillEditor namespace="team" name={null} onClose={closed} />);
    await screen.findByRole("dialog", { name: "New skill" });
    type(TEXT);
    await userEvent.click(citeButton());
    await userEvent.click(screen.getByRole("radio", { name: "Memory" }));
    await citeById(id, "Memory id");
    await live();
    await userEvent.click(saveButton());
    await waitFor(() => expect(vi.mocked(saveSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([
      TEAM,
      [{ path: "SKILL.md", text: TEXT }],
      0,
      { evidence: [added(id, "memory")] },
    ]);
  });

  // Fails if Enter in the id field submits the editor's form, leaves the id in the field,
  // moves the focus off the field, or says nothing to a reader who cannot see the list.
  it("Enter in the id field adds the entry and saves nothing", async () => {
    const dialog = await openEditor();
    await live();
    const user = userEvent.setup();
    await user.click(citeButton());
    // Nothing typed: Enter adds nothing and sends nothing.
    await user.type(idField(), "{Enter}");
    expect(within(dialog).queryByRole("group", { name: "Evidence this draft cites" })).toBeNull();
    await user.type(idField(), "run-9{Enter}");
    expect(vi.mocked(saveSkill)).not.toHaveBeenCalled();
    expect(group(dialog)).toHaveTextContent("Run team run-9");
    expect(idField().value).toBe("");
    expect(idField()).toHaveFocus();
    expect(
      within(dialog)
        .getAllByRole("status")
        .map((s) => s.textContent),
    ).toContain("Cited run run-9.");
  });

  // Fails if Remove leaves the entry in the save, or drops the focus with the button
  // that held it.
  it("removes an added entry before the save and puts the focus on the cite button", async () => {
    const closed = vi.fn();
    const dialog = await openEditor(closed);
    await userEvent.click(citeButton());
    await citeById("run-8");
    await citeById("run-9");
    await userEvent.click(within(dialog).getByRole("button", { name: "Remove run run-8" }));
    expect(within(dialog).queryByRole("button", { name: "Remove run run-8" })).toBeNull();
    expect(citeButton()).toHaveFocus();
    await live();
    await userEvent.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([TEAM, FILES, 2, { evidence: [added("run-9")] }]);
  });

  // Fails if an entry the draft cites or the person added can be added again, if the id
  // typed is dropped with the refusal, if the refusal outlives the next keystroke or a
  // change of kind, or if an entry of another namespace with that id blocks the Add.
  it("refuses an id the draft already cites", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(citing([RUN, MEMORY]));
    const dialog = await openEditor();
    await userEvent.click(citeButton());
    await citeById(RUN.id);
    expect(idField()).toHaveAttribute("aria-invalid", "true");
    expect(idField()).toHaveAccessibleDescription("This draft already cites it. The id of a run in team.");
    expect(idField().value).toBe(RUN.id);
    expect(within(group(dialog)).queryByRole("button", { name: /^Remove / })).toBeNull();
    // The next keystroke takes the refusal away.
    fireEvent.change(idField(), { target: { value: `${RUN.id}0` } });
    expect(idField()).not.toHaveAttribute("aria-invalid");

    // An added entry is one the draft cites.
    await citeById("run-9");
    await citeById("run-9");
    expect(idField()).toHaveAttribute("aria-invalid", "true");
    expect(within(group(dialog)).getAllByRole("button", { name: /^Remove / })).toHaveLength(1);
    // The same id names another row as a memory: the change of kind takes the refusal away.
    await userEvent.click(screen.getByRole("radio", { name: "Memory" }));
    expect(idField("Memory id")).not.toHaveAttribute("aria-invalid");

    // The cited memory is in another namespace: its id in the skill's namespace is another row.
    await citeById(MEMORY.id, "Memory id");
    expect(within(group(dialog)).getByRole("button", { name: `Remove memory ${MEMORY.id}` })).toBeInTheDocument();
  });

  /** Adds run-9, has a second Add of it refused, then removes the entry from the list. */
  const refuseThenRemove = async () => {
    const dialog = await openEditor();
    await userEvent.click(citeButton());
    await citeById("run-9");
    await citeById("run-9");
    expect(idField()).toHaveAttribute("aria-invalid", "true");
    await userEvent.click(within(dialog).getByRole("button", { name: "Remove run run-9" }));
    return dialog;
  };

  // Fails if the field goes on saying the draft cites an id once the entry that held it
  // was removed from the list, with no keystroke in the field.
  it("takes the refusal off the field when the entry it names is removed", async () => {
    const dialog = await refuseThenRemove();
    expect(idField().value).toBe("run-9");
    expect(idField()).not.toHaveAttribute("aria-invalid");
    expect(idField()).toHaveAccessibleDescription("The id of a run in team.");
    expect(within(dialog).queryByText("This draft already cites it.")).toBeNull();
  });

  // Fails if an Add that adds the entry leaves an earlier refusal on the field it emptied.
  it("shows no refusal on the field an Add emptied", async () => {
    const dialog = await refuseThenRemove();
    await userEvent.click(addButton());
    expect(within(group(dialog)).getByRole("button", { name: "Remove run run-9" })).toBeInTheDocument();
    expect(idField().value).toBe("");
    expect(idField()).not.toHaveAttribute("aria-invalid");
    expect(idField()).toHaveAccessibleDescription("The id of a run in team.");
    expect(within(dialog).queryByText("This draft already cites it.")).toBeNull();
  });

  // Fails if a draft can be given more entries than a save takes, by Add or by Enter, or
  // if a box checked again after an Add lets the save send more than the bound.
  it("offers no Add at 50 entries", async () => {
    const many = Array.from({ length: 50 }, (_, i) => ({ ...RUN, position: i + 1, id: `run-${i + 1}` }));
    vi.mocked(getLatestSkill).mockResolvedValue(citing(many));
    const dialog = await openEditor();
    const user = userEvent.setup();
    await user.click(citeButton());
    fireEvent.change(idField(), { target: { value: "run-99" } });
    expect(addButton()).toHaveAttribute("aria-disabled", "true");
    expect(addButton()).toHaveAccessibleDescription("A draft cites at most 50 entries.");
    await user.click(addButton());
    await user.type(idField(), "{Enter}");
    expect(within(group(dialog)).queryByRole("button", { name: /^Remove / })).toBeNull();
    expect(idField().value).toBe("run-99");

    // One taken out makes room for one; putting it back is one too many to send.
    await user.click(box("run-50$"));
    await user.click(addButton());
    expect(within(group(dialog)).getByRole("button", { name: "Remove run run-99" })).toBeInTheDocument();
    await live();
    await user.click(box("run-50$"));
    expect(saveButton()).toHaveAttribute("aria-disabled", "true");
    expect(saveButton()).toHaveAccessibleDescription("A draft cites at most 50 entries.");
    await user.click(saveButton());
    expect(vi.mocked(saveSkill)).not.toHaveBeenCalled();
  });

  // Fails if a save can be sent while an id sits in the field: the draft would be saved
  // without an entry the person believes they cited. Fails too if the row reopens on the id
  // or the kind it was closed on.
  it("keeps Send for review off while an id is typed and not added", async () => {
    await openEditor();
    await live();
    const user = userEvent.setup();
    await user.click(citeButton());
    fireEvent.change(idField(), { target: { value: "run-9" } });
    expect(saveButton()).toHaveAttribute("aria-disabled", "true");
    expect(saveButton()).toHaveAccessibleDescription("Add the id you typed, or clear it.");
    await user.click(saveButton());
    expect(vi.mocked(saveSkill)).not.toHaveBeenCalled();
    await user.click(screen.getByRole("radio", { name: "Memory" }));
    expect(idField("Memory id").value).toBe("run-9");
    // Closing the row empties the field, and the row opens on a run again.
    await user.click(citeButton());
    expect(screen.queryByRole("textbox", { name: "Memory id" })).toBeNull();
    await live();
    await user.click(citeButton());
    expect(screen.getByRole("radio", { name: "Run" })).toBeChecked();
    expect(idField().value).toBe("");
  });

  // Fails if the refusal of an added entry is drawn on another entry, closes the dialog,
  // drops the text, the note or the entries, is also said in the alert above the footer,
  // or outlives its entry or the next save.
  it("marks the entry the server refuses and keeps the dialog", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(citing([RUN]));
    vi.mocked(saveSkill).mockResolvedValueOnce({ ...SAVED, written: false, revision: 2, refusals: [UNREADABLE(3)] });
    const closed = vi.fn();
    const dialog = await openEditor(closed);
    const user = userEvent.setup();
    type(`${TEXT}Kept.\n`);
    fireEvent.change(noteField(), { target: { value: "Adds the rollback step." } });
    await user.click(citeButton());
    await citeById("run-8");
    await citeById("run-9");
    await live();
    await user.click(saveButton());

    const mark = await within(group(dialog)).findByRole("alert");
    expect(mark).toHaveTextContent("No run with this id in this namespace. Nothing was saved.");
    // Under the second added entry, and under no other.
    expect(within(group(dialog)).getAllByRole("alert")).toHaveLength(1);
    const second = within(group(dialog)).getByRole("button", { name: "Remove run run-9" });
    expect(second.compareDocumentPosition(mark) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(within(dialog).queryByText(/The draft was not saved/)).toBeNull();
    expect(field().value).toBe(`${TEXT}Kept.\n`);
    expect(noteField().value).toBe("Adds the rollback step.");
    expect(closed).not.toHaveBeenCalled();
    expect(vi.mocked(saveSkill).mock.calls[0][3]).toEqual({
      evidence: [named(RUN), added("run-8"), added("run-9")],
      note: "Adds the rollback step.",
    });
    expect(await axeViolations(dialog)).toEqual([]);

    // The mark leaves with its entry, and the next save names the rest.
    await user.click(second);
    expect(within(group(dialog)).queryByRole("alert")).toBeNull();
    await live();
    await user.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[1][3]).toEqual({
      evidence: [named(RUN), added("run-8")],
      note: "Adds the rollback step.",
    });
  });

  // Fails if a mark outlives the save after it: the answer of that save decides anew.
  it("clears a mark when the next save is sent", async () => {
    vi.mocked(saveSkill).mockResolvedValueOnce({ ...SAVED, written: false, revision: 2, refusals: [UNREADABLE(1)] });
    let answer: (saved: SkillSaveResponse) => void = () => {};
    vi.mocked(saveSkill).mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)));
    const closed = vi.fn();
    const dialog = await openEditor(closed);
    const user = userEvent.setup();
    await user.click(citeButton());
    await citeById("run-9");
    await live();
    await user.click(saveButton());
    await within(group(dialog)).findByRole("alert");
    await user.click(saveButton());
    await waitFor(() => expect(vi.mocked(saveSkill)).toHaveBeenCalledTimes(2));
    expect(within(group(dialog)).queryByRole("alert")).toBeNull();
    answer(SAVED);
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
  });

  // Fails if a refusal of a kept entry, which may be in another namespace, is worded as
  // "in this namespace", or if a sentence that names no place marks an entry.
  it("shows the server's words for a refusal it cannot place", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(citing([RUN, MEMORY]));
    const kept = UNREADABLE(2);
    const reworded = { ...UNREADABLE(3), message: "an entry of the evidence names no row this token can read" };
    vi.mocked(saveSkill).mockResolvedValueOnce({ ...SAVED, written: false, revision: 2, refusals: [kept, reworded] });
    const closed = vi.fn();
    const dialog = await openEditor(closed);
    await userEvent.click(citeButton());
    await citeById("run-9");
    await live();
    await userEvent.click(saveButton());
    const alert = await within(dialog).findByRole("alert");
    expect(alert).toHaveTextContent(`The draft was not saved. ${kept.message} ${reworded.message}`);
    expect(within(group(dialog)).queryByRole("alert")).toBeNull();
    expect(within(dialog).queryByText(/No run with this id in this namespace/)).toBeNull();
    expect(closed).not.toHaveBeenCalled();
  });

  // Fails if closing an editor whose only change is an added entry or a typed note drops
  // it without asking, or if leaving the page then raises no warning.
  it("asks before discarding an added entry or a note", async () => {
    const closed = vi.fn();
    const dialog = await openEditor(closed);
    const user = userEvent.setup();
    const leaving = () => {
      const event = new Event("beforeunload", { cancelable: true });
      window.dispatchEvent(event);
      return event.defaultPrevented;
    };
    expect(leaving()).toBe(false);
    await user.click(citeButton());
    await citeById("run-9");
    expect(leaving()).toBe(true);
    await user.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await user.click(
      within(await screen.findByRole("dialog", { name: "Discard changes?" })).getByRole("button", {
        name: "Keep editing",
      }),
    );
    expect(closed).not.toHaveBeenCalled();
    // Removed: nothing is unsent. A note alone is unsent work too, and spaces are no note.
    await user.click(within(dialog).getByRole("button", { name: "Remove run run-9" }));
    expect(leaving()).toBe(false);
    fireEvent.change(noteField(), { target: { value: "   " } });
    expect(leaving()).toBe(false);
    fireEvent.change(noteField(), { target: { value: "Why." } });
    expect(leaving()).toBe(true);
    await user.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await user.click(
      within(await screen.findByRole("dialog", { name: "Discard changes?" })).getByRole("button", { name: "Discard" }),
    );
    await waitFor(() => expect(closed).toHaveBeenCalledWith(false));
  });

  // Fails if a conflict drops what the person added or wrote: the next save is on the
  // newer revision, with that revision's entries, then the person's own, and the note.
  it("keeps the added entries and the note through a conflict", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(citing([RUN]));
    vi.mocked(saveSkill).mockResolvedValueOnce({
      ...SAVED,
      written: false,
      conflict: true,
      revision: 3,
      current: { revision: 3, content_sha256: "c".repeat(64) },
    });
    vi.mocked(getSkill).mockResolvedValueOnce({
      ...citing([{ ...MEMORY, position: 1 }]),
      revision: 3,
      history: [...HISTORY, act("save", 3)],
    });
    const closed = vi.fn();
    const dialog = await openEditor(closed);
    const user = userEvent.setup();
    fireEvent.change(noteField(), { target: { value: "Adds the rollback step." } });
    await user.click(citeButton());
    await citeById("run-9");
    await live();
    await user.click(saveButton());
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(/The latest revision of deploy-notes is/);
    expect(noteField().value).toBe("Adds the rollback step.");
    expect(within(group(dialog)).getByRole("button", { name: "Remove run run-9" })).toBeInTheDocument();
    expect(box(MEMORY.id)).toHaveAttribute("aria-checked", "true");
    expect(within(dialog).queryByRole("checkbox", { name: new RegExp(RUN.id) })).toBeNull();

    await live();
    await user.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[1]).toEqual([
      TEAM,
      FILES,
      3,
      { evidence: [named(MEMORY), added("run-9")], note: "Adds the rollback step." },
    ]);
  });

  // Fails if an entry the person added stays as a second line once a conflict shows a
  // newer revision that cites it, or if the next save names it twice.
  it("lists once an added entry the newer revision already cites", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(citing([RUN]));
    vi.mocked(saveSkill).mockResolvedValueOnce({
      ...SAVED,
      written: false,
      conflict: true,
      revision: 3,
      current: { revision: 3, content_sha256: "c".repeat(64) },
    });
    const theirs: SkillEvidenceEntry = { position: 1, kind: "run", namespace: "team", id: "run-9", available: true };
    vi.mocked(getSkill).mockResolvedValueOnce({
      ...citing([theirs]),
      revision: 3,
      history: [...HISTORY, act("save", 3)],
    });
    const closed = vi.fn();
    const dialog = await openEditor(closed);
    const user = userEvent.setup();
    await user.click(citeButton());
    await citeById("run-9");
    await citeById("run-7");
    await live();
    await user.click(saveButton());
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(/The latest revision of deploy-notes is/);
    expect(box("run-9")).toHaveAttribute("aria-checked", "true");
    expect(within(group(dialog)).queryByRole("button", { name: "Remove run run-9" })).toBeNull();
    expect(within(group(dialog)).getByRole("button", { name: "Remove run run-7" })).toBeInTheDocument();

    await live();
    await user.click(saveButton());
    await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
    expect(vi.mocked(saveSkill).mock.calls[1]).toEqual([TEAM, FILES, 3, { evidence: [named(theirs), added("run-7")] }]);
  });

  describe("started from memories", () => {
    const BUILT =
      "---\nname:\ndescription:\n---\n\n## deploy-steps\n\nRun the migration first.\n\n## rollback\n\nRevert, then tell the channel.\n";
    const SEED = {
      text: BUILT,
      entries: [
        { kind: "memory", namespace: "team", id: "id-deploy", memoryKey: "deploy-steps" },
        { kind: "memory", namespace: "team", id: "id-rollback", memoryKey: "rollback" },
      ],
      leftOut: "",
    };
    const CITED = SEED.entries.map(({ kind, namespace, id }) => ({ kind, namespace, id }));
    const NAMED = BUILT.replace("name:", "name: deploy-notes").replace("description:", "description: How we deploy.");

    // Fails if the save sends another text than the seed's as the person left it, or an
    // evidence list other than the seed's ids, or if an entry is drawn without its key.
    it("opens with the seed's text and evidence", async () => {
      const closed = vi.fn();
      const user = userEvent.setup();
      render(<SkillEditor namespace="team" name={null} seed={SEED} onClose={closed} />);
      const dialog = await screen.findByRole("dialog", { name: "New skill" });
      expect(field().value).toBe(BUILT);
      // The check is of the seed's text, and no skill is read first.
      await waitFor(() => expect(vi.mocked(checkSkill).mock.calls[0][1]).toEqual([{ path: "SKILL.md", text: BUILT }]));
      expect(vi.mocked(getLatestSkill)).not.toHaveBeenCalled();
      const boxes = within(dialog).getAllByRole("checkbox");
      expect(boxes.map((b) => b.getAttribute("aria-label"))).toEqual([
        "Memory team deploy-steps id-deploy",
        "Memory team rollback id-rollback",
      ]);
      for (const b of boxes) expect(b).toHaveAttribute("aria-checked", "true");
      expect(await axeViolations(dialog)).toEqual([]);

      type(NAMED);
      await live();
      await user.click(saveButton());
      await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
      expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([
        TEAM,
        [{ path: "SKILL.md", text: NAMED }],
        0,
        { evidence: CITED },
      ]);
    });

    it("says how many memories were left out and why", async () => {
      const leftOut = "3 memories were left out: 2 are filed under a user, 1 is past the 50 a draft may cite.";
      render(<SkillEditor namespace="team" name={null} seed={{ ...SEED, leftOut }} onClose={vi.fn()} />);
      const dialog = await screen.findByRole("dialog", { name: "New skill" });
      expect(
        within(dialog).getByText("Started from 2 memories of team. They are named as the draft's evidence."),
      ).toBeInTheDocument();
      expect(within(dialog).getByText(leftOut)).toBeInTheDocument();
      cleanup();

      // One memory, none left out: the singular, and no sentence on what was left out.
      const one = { ...SEED, entries: SEED.entries.slice(0, 1) };
      render(<SkillEditor namespace="team" name={null} seed={one} onClose={vi.fn()} />);
      const single = await screen.findByRole("dialog", { name: "New skill" });
      expect(
        within(single).getByText("Started from 1 memory of team. It is named as the draft's evidence."),
      ).toBeInTheDocument();
      expect(within(single).queryByText(/left out/)).toBeNull();
    });

    it("says the text is the namespace's copy", async () => {
      render(<SkillEditor namespace="team" name={null} seed={SEED} onClose={vi.fn()} />);
      const dialog = await screen.findByRole("dialog", { name: "New skill" });
      expect(
        within(dialog).getByText(
          "The draft's text is a copy that team owns. Erasing a memory it was built from blocks the draft until it is saved again, and does not change the text.",
        ),
      ).toBeInTheDocument();
    });

    // Fails if the seed's text counts as unsent work: the person typed none of it.
    it("closes an untouched seeded editor without asking", async () => {
      const closed = vi.fn();
      render(
        <>
          <SkillEditor namespace="team" name={null} seed={SEED} onClose={closed} />
          <ConfirmViewport />
        </>,
      );
      const dialog = await screen.findByRole("dialog", { name: "New skill" });
      await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
      expect(closed).toHaveBeenCalledWith(false);
      expect(screen.queryByRole("dialog", { name: "Discard changes?" })).toBeNull();
    });

    // Fails if a seed changes the editor a plain New skill opens, or the editor of a skill
    // that exists.
    it("starts from the starter text without a seed", async () => {
      const closed = vi.fn();
      const user = userEvent.setup();
      render(<SkillEditor namespace="team" name={null} onClose={closed} />);
      const dialog = await screen.findByRole("dialog", { name: "New skill" });
      expect(field().value).toBe("---\nname:\ndescription:\n---\n\n");
      expect(within(dialog).queryByText(/^Started from/)).toBeNull();
      expect(within(dialog).queryByText(/is a copy that/)).toBeNull();
      expect(within(dialog).queryByRole("checkbox")).toBeNull();
      type(TEXT);
      await live();
      await user.click(saveButton());
      await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
      expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([TEAM, [{ path: "SKILL.md", text: TEXT }], 0]);
      cleanup();

      render(<SkillEditor namespace="team" name="deploy-notes" seed={SEED} onClose={vi.fn()} />);
      const existing = await screen.findByRole("dialog", { name: "Edit deploy-notes" });
      await waitFor(() => expect(field().value).toBe(TEXT));
      expect(within(existing).queryByText(/^Started from/)).toBeNull();
    });

    // Fails if a conflict swaps the seed's evidence for the evidence of the revision that
    // holds the name (the saved text would copy memories the draft does not name), or if
    // the dialog does not say that the next save drops what that revision cites.
    it("keeps the seed's evidence when the name is held", async () => {
      vi.mocked(saveSkill).mockResolvedValueOnce({
        ...SAVED,
        written: false,
        conflict: true,
        revision: 2,
        current: { revision: 2, content_sha256: "c".repeat(64) },
      });
      const theirs = { kind: "run", namespace: "team", id: "run-1", position: 1, available: true };
      vi.mocked(getSkill).mockResolvedValueOnce({ ...DRAFT, evidence: [theirs], evidence_count: 1 });
      const closed = vi.fn();
      const user = userEvent.setup();
      render(<SkillEditor namespace="team" name={null} seed={SEED} onClose={closed} />);
      const dialog = await screen.findByRole("dialog", { name: "New skill" });
      type(NAMED);
      await live();
      await user.click(saveButton());
      expect(await within(dialog).findByRole("alert")).toHaveTextContent(/The latest revision of deploy-notes is/);
      expect(within(dialog).getAllByRole("checkbox")).toHaveLength(2);
      expect(
        within(dialog).getByText(
          "Revision 2 cites 1 entry; a draft started from memories cites those memories instead.",
        ),
      ).toBeInTheDocument();

      await live();
      await user.click(saveButton());
      await waitFor(() => expect(closed).toHaveBeenCalledWith(true));
      expect(vi.mocked(saveSkill).mock.calls[1].slice(2)).toEqual([2, { evidence: CITED }]);
    });

    // Fails if a held revision that cites nothing is said to lose evidence.
    it("says nothing of the held revision's evidence when it cites none", async () => {
      vi.mocked(saveSkill).mockResolvedValueOnce({
        ...SAVED,
        written: false,
        conflict: true,
        revision: 2,
        current: { revision: 2, content_sha256: "c".repeat(64) },
      });
      vi.mocked(getSkill).mockResolvedValueOnce({ ...DRAFT, evidence: [], evidence_count: 0 });
      const user = userEvent.setup();
      render(<SkillEditor namespace="team" name={null} seed={SEED} onClose={vi.fn()} />);
      const dialog = await screen.findByRole("dialog", { name: "New skill" });
      type(NAMED);
      await live();
      await user.click(saveButton());
      expect(await within(dialog).findByRole("alert")).toHaveTextContent(/The latest revision of deploy-notes is/);
      expect(within(dialog).queryByText(/a draft started from memories cites those memories instead/)).toBeNull();
    });
  });
});
