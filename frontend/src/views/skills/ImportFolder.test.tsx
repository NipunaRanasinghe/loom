import { cleanup, fireEvent, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// jsdom's input has no folder picking: the button works only where the browser has it.
vi.hoisted(() => {
  Object.defineProperty(HTMLInputElement.prototype, "webkitdirectory", {
    value: false,
    writable: true,
    configurable: true,
  });
});
vi.mock("../../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api")>()),
  checkSkill: vi.fn(),
  getLatestSkill: vi.fn(),
  saveSkill: vi.fn(),
}));
import {
  checkSkill,
  getLatestSkill,
  saveSkill,
  type MyNamespaceEntry,
  type SkillCheckResponse,
  type SkillDetail,
  type SkillSaveResponse,
} from "../../api";
import { ToastViewport } from "../../components/Toast";
import { useStore } from "../../lib/state";
import { axeViolations } from "../../test/axe";
import { ImportFolder } from "./ImportFolder";

// Import a folder: the check runs first, the dialog names what a save would replace before
// it can be sent, and the files go to the server as they were read.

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

const NONE: SkillDetail = {
  found: false,
  namespace: "",
  name: "",
  kind: "",
  description: "",
  notice: "",
  content: "",
  files: [],
};
/** The skill's latest revision: a draft bob saved. */
const DRAFT: SkillDetail = {
  ...NONE,
  found: true,
  namespace: "ns",
  name: "deploy-notes",
  kind: "team",
  revision: 2,
  revision_state: "draft",
  author: "human:bob",
  unserved_content: "---\nname: deploy-notes\n---\n",
  history: [
    { act: "save", revision: 1, actor: "human:alice", at: "2026-01-01 00:00:00" },
    { act: "save", revision: 2, actor: "human:bob", at: "2026-01-02 03:04:05" },
  ],
};

const SAVED: SkillSaveResponse = {
  written: true,
  conflict: false,
  namespace: "ns",
  name: "deploy-notes",
  revision: 3,
  refusals: [],
  current: null,
};

/** A file as the folder picker gives it: its bytes and its path from the picked folder. */
function picked(path: string, body: BlobPart = "text"): File {
  const file = new File([body], path.split("/").pop() as string);
  Object.defineProperty(file, "webkitRelativePath", { value: path });
  return file;
}

function pick(files: File[]) {
  fireEvent.change(screen.getByLabelText("Choose a folder to import"), { target: { files } });
}

const FOLDER = [
  picked("deploy-notes/SKILL.md", "---\nname: deploy-notes\n---\n"),
  picked("deploy-notes/steps.md", "one"),
];
const saveButton = (dialog: HTMLElement) => within(dialog).getByRole("button", { name: "Send for review" });

describe("Import a folder", () => {
  beforeEach(() => {
    useStore.setState({
      authed: true,
      whoami: { authenticated: true, subject: "alice", org: "dev", roles: ["admin"] },
      identity: { org: "dev", namespace: "ns", agent: "loom-ui" },
      deniedNamespace: null,
      myNamespaces: null,
      view: "skills",
    });
    vi.mocked(checkSkill).mockResolvedValue(ACCEPTED);
    vi.mocked(getLatestSkill).mockResolvedValue(DRAFT);
    vi.mocked(saveSkill).mockResolvedValue(SAVED);
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  // Fails if the import can be sent before the read of what it replaces answered, if the
  // dialog does not say whose revision that is, or if the save is on top of another one.
  it("names the draft it replaces before the button is live", async () => {
    let answer: (detail: SkillDetail) => void = () => {};
    vi.mocked(getLatestSkill).mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)));
    const saved = vi.fn();
    const user = userEvent.setup();
    const { container } = render(<ImportFolder onSaved={saved} />);
    expect(screen.getByRole("button", { name: "Import a folder" })).not.toHaveAttribute("aria-disabled");
    pick(FOLDER);
    const dialog = await screen.findByRole("dialog", { name: "Import a folder" });
    // The check runs first; the read that follows it is of the name the folder declares.
    await waitFor(() => expect(vi.mocked(getLatestSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(checkSkill)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(getLatestSkill).mock.calls[0].slice(0, 2)).toEqual([
      { org: "dev", namespace: "ns" },
      "deploy-notes",
    ]);
    expect(saveButton(dialog)).toHaveAttribute("aria-disabled", "true");
    await user.click(saveButton(dialog));
    expect(vi.mocked(saveSkill)).not.toHaveBeenCalled();

    answer(DRAFT);
    await waitFor(() =>
      expect(dialog).toHaveTextContent(/saves a draft of deploy-notes in ns on top of revision 2 by bob, saved /),
    );
    expect(saveButton(dialog)).not.toHaveAttribute("aria-disabled");
    expect(await axeViolations(container)).toEqual([]);
    expect(await axeViolations(dialog)).toEqual([]);
    await user.click(saveButton(dialog));
    await waitFor(() => expect(saved).toHaveBeenCalledTimes(1));
    expect(vi.mocked(saveSkill).mock.calls[0][2]).toBe(2);
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  // Fails if a file's text or path differs from what was read (a trimmed line end, a
  // changed newline, a dropped folder), or if what is saved is not what was checked.
  it("carries the files unchanged", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(NONE);
    const skill = "---\r\nname: deploy-notes\r\n---\r\n\r\nTrailing spaces   \r\n";
    const steps = "é ü 𝄞\n\n\tindented\n";
    render(<ImportFolder onSaved={() => {}} />);
    pick([picked("deploy-notes/references/deep/steps.md", steps), picked("deploy-notes/SKILL.md", skill)]);
    const dialog = await screen.findByRole("dialog", { name: "Import a folder" });
    // A name the namespace does not hold: a new skill, saved on top of nothing.
    await waitFor(() => expect(dialog).toHaveTextContent(/deploy-notes is a new skill in ns/));
    await userEvent.click(saveButton(dialog));
    await waitFor(() => expect(vi.mocked(saveSkill)).toHaveBeenCalledTimes(1));
    const files = [
      { path: "SKILL.md", text: skill },
      { path: "references/deep/steps.md", text: steps },
    ];
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([{ org: "dev", namespace: "ns" }, files, 0]);
    expect(vi.mocked(checkSkill).mock.calls[0][1]).toEqual(files);
  });

  // Fails if the receipt of a save does not say the draft is not served yet and who may
  // publish it, as the server answered it, or offers its author no way to the draft where
  // the server answered that they may publish it themselves.
  it("says who publishes the draft it saved", async () => {
    vi.mocked(saveSkill).mockResolvedValueOnce({ ...SAVED, publishers: ["tom@example.com", "carol@example.com"] });
    const { unmount } = render(
      <>
        <ImportFolder onSaved={() => {}} />
        <ToastViewport />
      </>,
    );
    pick(FOLDER);
    let dialog = await screen.findByRole("dialog", { name: "Import a folder" });
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Send for review" })).toBeEnabled());
    await userEvent.click(saveButton(dialog));
    expect(
      await screen.findByText(
        "Saved revision 3 of deploy-notes as a draft, not served yet; tom@example.com or carol@example.com can publish it.",
      ),
    ).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Open draft" })).toBeNull();
    unmount();

    vi.mocked(saveSkill).mockResolvedValueOnce({ ...SAVED, self_publish: true, publishers: ["tom@example.com"] });
    render(
      <>
        <ImportFolder onSaved={() => {}} />
        <ToastViewport />
      </>,
    );
    pick(FOLDER);
    dialog = await screen.findByRole("dialog", { name: "Import a folder" });
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Send for review" })).toBeEnabled());
    await userEvent.click(saveButton(dialog));
    expect(
      await screen.findByText("Saved revision 3 of deploy-notes as a draft, not served yet. You can publish it now."),
    ).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Open draft" }));
    const address = new URLSearchParams(window.location.search);
    expect([address.get("skill"), address.get("revision"), address.get("tab")]).toEqual([
      "ns/deploy-notes",
      "3",
      "changes",
    ]);
  });

  // Fails if a folder the check refuses can be saved, or if what it would replace is read
  // for a folder that declares no skill.
  it("offers no save for a folder the check refuses", async () => {
    vi.mocked(checkSkill).mockResolvedValue({
      ...ACCEPTED,
      ok: false,
      name: "",
      refusals: [{ code: "missing_skill_md", path: "", line: 0, message: "the folder has no SKILL.md" }],
    });
    render(<ImportFolder onSaved={() => {}} />);
    pick([picked("deploy-notes/steps.md", "one")]);
    const dialog = await screen.findByRole("dialog", { name: "Import a folder" });
    const blocks = await within(dialog).findByRole("list", { name: "Blocks saving" });
    expect(within(blocks).getByText(/the folder has no SKILL.md/)).toBeInTheDocument();
    expect(saveButton(dialog)).toHaveAttribute("aria-disabled", "true");
    await userEvent.click(saveButton(dialog));
    expect(vi.mocked(getLatestSkill)).not.toHaveBeenCalled();
    expect(vi.mocked(saveSkill)).not.toHaveBeenCalled();
  });

  // Fails if a save that found a newer revision closes as saved, or stays live on the
  // revision it no longer replaces.
  it("reads what it replaces again after a conflict", async () => {
    vi.mocked(saveSkill).mockResolvedValueOnce({
      ...SAVED,
      written: false,
      conflict: true,
      current: { revision: 3, content_sha256: "c".repeat(64) },
    });
    const saved = vi.fn();
    const user = userEvent.setup();
    render(<ImportFolder onSaved={saved} />);
    pick(FOLDER);
    const dialog = await screen.findByRole("dialog", { name: "Import a folder" });
    await waitFor(() => expect(saveButton(dialog)).not.toHaveAttribute("aria-disabled"));
    vi.mocked(getLatestSkill).mockResolvedValue({
      ...DRAFT,
      revision: 3,
      author: "human:carol",
      history: [
        ...(DRAFT.history ?? []),
        { act: "save", revision: 3, actor: "human:carol", at: "2026-01-03 00:00:00" },
      ],
    });
    await user.click(saveButton(dialog));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(/Nothing was saved/);
    await waitFor(() => expect(dialog).toHaveTextContent(/on top of revision 3 by carol/));
    expect(saved).not.toHaveBeenCalled();
    await user.click(saveButton(dialog));
    await waitFor(() => expect(saved).toHaveBeenCalledTimes(1));
    expect(vi.mocked(saveSkill).mock.calls[1][2]).toBe(3);
  });

  // Fails if an import that stored nothing because the skill already holds these files, at
  // a revision the dialog did not read (a repeat of a save whose answer was lost), leaves
  // the list on the rows read before it, or if one answered at the revision the dialog
  // read reads the list again.
  it("reads the list again when the answer names a revision it did not read", async () => {
    vi.mocked(saveSkill).mockResolvedValueOnce({ ...SAVED, written: false, revision: 3 });
    const saved = vi.fn();
    const user = userEvent.setup();
    render(<ImportFolder onSaved={saved} />);
    pick(FOLDER);
    const dialog = await screen.findByRole("dialog", { name: "Import a folder" });
    await waitFor(() => expect(saveButton(dialog)).not.toHaveAttribute("aria-disabled"));
    await user.click(saveButton(dialog));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(saved).toHaveBeenCalledTimes(1);

    // Revision 2, the one the dialog read, already holds the files: the list shows it.
    vi.mocked(saveSkill).mockResolvedValueOnce({ ...SAVED, written: false, revision: 2 });
    pick(FOLDER);
    const again = await screen.findByRole("dialog", { name: "Import a folder" });
    await waitFor(() => expect(saveButton(again)).not.toHaveAttribute("aria-disabled"));
    await user.click(saveButton(again));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(vi.mocked(saveSkill)).toHaveBeenCalledTimes(2);
    expect(saved).toHaveBeenCalledTimes(1);
  });

  // Fails if the control is absent, or opens the picker, for an account that cannot save.
  it("stays in view with the reason for a reader", async () => {
    const viewer: MyNamespaceEntry = {
      namespace: "ns",
      role: "viewer",
      status: "active",
      visibility: "private",
      description: "",
      joined_at: null,
      is_new: false,
    };
    useStore.setState({
      whoami: { authenticated: true, subject: "alice", org: "dev", roles: ["viewer"], namespaces: ["ns"] },
      myNamespaces: [viewer],
    });
    const opened = vi.spyOn(HTMLInputElement.prototype, "click").mockImplementation(() => {});
    render(<ImportFolder onSaved={() => {}} />);
    const button = screen.getByRole("button", { name: "Import a folder" });
    expect(button).toHaveAttribute("aria-disabled", "true");
    expect(button).toHaveAccessibleDescription("Needs writer on ns. An admin of it can grant that.");
    await userEvent.click(button);
    expect(opened).not.toHaveBeenCalled();
    opened.mockRestore();
  });
  // Fails if an import over a revision that names evidence does not say that the draft it
  // stores names none, counts the entries otherwise than by the server's count (which
  // holds the ones this reader is not answered), says the line of a revision that names
  // none, or sends evidence of its own.
  it("says an imported folder cites none", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue({
      ...DRAFT,
      evidence: [{ position: 1, kind: "run", namespace: "ns", id: "run-2f4d8f0c", available: true }],
      evidence_count: 3,
      evidence_withheld: true,
    });
    render(<ImportFolder onSaved={() => {}} />);
    pick(FOLDER);
    const dialog = await screen.findByRole("dialog", { name: "Import a folder" });
    const line = await within(dialog).findByText("Revision 2 cites 3 entries; an imported folder cites none.");
    // The read of the revision a save replaces asks for its evidence.
    expect(vi.mocked(getLatestSkill).mock.calls[0][2]).toMatchObject({ includeEvidence: true });
    // Under the line that names that revision.
    const replaced = within(dialog).getByText(/saves a draft of/);
    expect(replaced.compareDocumentPosition(line)).toBe(Node.DOCUMENT_POSITION_FOLLOWING);
    expect(await axeViolations(dialog)).toEqual([]);
    await userEvent.click(saveButton(dialog));
    await waitFor(() => expect(vi.mocked(saveSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(saveSkill).mock.calls[0]).toHaveLength(3);
    cleanup();

    vi.mocked(getLatestSkill).mockResolvedValue({ ...DRAFT, evidence: [], evidence_count: 1, evidence_withheld: true });
    render(<ImportFolder onSaved={() => {}} />);
    pick(FOLDER);
    const one = await screen.findByRole("dialog", { name: "Import a folder" });
    expect(
      await within(one).findByText("Revision 2 cites 1 entry; an imported folder cites none."),
    ).toBeInTheDocument();
    cleanup();

    // A revision that names none, and an answer without the fields: no such line.
    vi.mocked(getLatestSkill).mockResolvedValue(DRAFT);
    render(<ImportFolder onSaved={() => {}} />);
    pick(FOLDER);
    const none = await screen.findByRole("dialog", { name: "Import a folder" });
    await waitFor(() => expect(none).toHaveTextContent(/saves a draft of deploy-notes in ns on top of revision 2/));
    expect(within(none).queryByText(/an imported folder cites none/)).toBeNull();
  });

  const noteField = () => screen.getByRole("textbox", { name: "Note (optional)" }) as HTMLTextAreaElement;
  const FILES = [
    { path: "SKILL.md", text: "---\nname: deploy-notes\n---\n" },
    { path: "steps.md", text: "one" },
  ];

  // Fails if a typed note is not sent with the import, or is sent with the spaces around it.
  it("sends the note with the save", async () => {
    vi.mocked(getLatestSkill).mockResolvedValue(NONE);
    render(<ImportFolder onSaved={() => {}} />);
    pick(FOLDER);
    const dialog = await screen.findByRole("dialog", { name: "Import a folder" });
    await waitFor(() => expect(saveButton(dialog)).not.toHaveAttribute("aria-disabled"));
    expect(noteField()).toHaveAccessibleDescription(
      "What this revision changes and why. Reviewers read it in History.",
    );
    fireEvent.change(noteField(), { target: { value: " Imported from the runbook folder. " } });
    expect(await axeViolations(dialog)).toEqual([]);
    await userEvent.click(saveButton(dialog));
    await waitFor(() => expect(vi.mocked(saveSkill)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(saveSkill).mock.calls[0]).toEqual([
      { org: "dev", namespace: "ns" },
      FILES,
      0,
      { note: "Imported from the runbook folder." },
    ]);
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());

    // The next import starts without the note of the one saved.
    pick(FOLDER);
    await screen.findByRole("dialog", { name: "Import a folder" });
    await waitFor(() => expect(noteField().value).toBe(""));
  });

  // Fails if a folder that cannot be saved asks for a note, or if the note sits above the
  // check it is written after.
  it("offers the note only for a folder the check accepts", async () => {
    vi.mocked(checkSkill).mockResolvedValueOnce({
      ...ACCEPTED,
      ok: false,
      name: "",
      refusals: [{ code: "missing_skill_md", path: "", line: 0, message: "the folder has no SKILL.md" }],
    });
    render(<ImportFolder onSaved={() => {}} />);
    pick([picked("deploy-notes/steps.md", "one")]);
    const refused = await screen.findByRole("dialog", { name: "Import a folder" });
    await within(refused).findByRole("list", { name: "Blocks saving" });
    expect(screen.queryByRole("textbox", { name: "Note (optional)" })).toBeNull();
    cleanup();

    render(<ImportFolder onSaved={() => {}} />);
    pick(FOLDER);
    const dialog = await screen.findByRole("dialog", { name: "Import a folder" });
    const checks = await within(dialog).findByRole("heading", { name: "Checks" });
    expect(checks.compareDocumentPosition(noteField()) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  // Fails if a conflict, which stores nothing, drops the note the person wrote, or if the
  // save after it leaves the note out.
  it("keeps the note when the skill changed meanwhile", async () => {
    vi.mocked(saveSkill).mockResolvedValueOnce({
      ...SAVED,
      written: false,
      conflict: true,
      current: { revision: 3, content_sha256: "c".repeat(64) },
    });
    const user = userEvent.setup();
    render(<ImportFolder onSaved={() => {}} />);
    pick(FOLDER);
    const dialog = await screen.findByRole("dialog", { name: "Import a folder" });
    await waitFor(() => expect(saveButton(dialog)).not.toHaveAttribute("aria-disabled"));
    fireEvent.change(noteField(), { target: { value: "Imported from the runbook folder." } });
    vi.mocked(getLatestSkill).mockResolvedValue({ ...DRAFT, revision: 3 });
    await user.click(saveButton(dialog));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(/Nothing was saved/);
    expect(noteField().value).toBe("Imported from the runbook folder.");
    await waitFor(() => expect(saveButton(dialog)).not.toHaveAttribute("aria-disabled"));
    await user.click(saveButton(dialog));
    await waitFor(() => expect(vi.mocked(saveSkill)).toHaveBeenCalledTimes(2));
    expect(vi.mocked(saveSkill).mock.calls[1].slice(2)).toEqual([3, { note: "Imported from the runbook folder." }]);
  });

  // Fails if a note the server would refuse for its length can be sent with an import.
  it("keeps Send for review off while the note is too long and sends nothing", async () => {
    render(<ImportFolder onSaved={() => {}} />);
    pick(FOLDER);
    const dialog = await screen.findByRole("dialog", { name: "Import a folder" });
    await waitFor(() => expect(saveButton(dialog)).not.toHaveAttribute("aria-disabled"));
    fireEvent.change(noteField(), { target: { value: "a".repeat(501) } });
    expect(saveButton(dialog)).toHaveAttribute("aria-disabled", "true");
    expect(saveButton(dialog)).toHaveAccessibleDescription("The note is over 500 characters.");
    await userEvent.click(saveButton(dialog));
    expect(vi.mocked(saveSkill)).not.toHaveBeenCalled();
  });
});
