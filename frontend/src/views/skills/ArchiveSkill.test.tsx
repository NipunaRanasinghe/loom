import { cleanup, fireEvent, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ApiError, decideSkill, listGrants, type MyNamespaceEntry, type SkillState } from "../../api";
import { resetNamespaceRoleCache } from "../../lib/namespaceRole";
import { useStore } from "../../lib/state";
import { axeViolations } from "../../test/axe";
import { ArchiveSkillButton } from "./ArchiveSkill";

// Archive: who the control is live for, what its confirmation shows, and what it sends.

vi.mock("../../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api")>()),
  decideSkill: vi.fn(),
  listGrants: vi.fn(),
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

function control(onArchived = vi.fn(), state: SkillState = "published") {
  return {
    onArchived,
    ...render(
      <ArchiveSkillButton target={{ namespace: "ns", name: "deploy-notes" }} state={state} onArchived={onArchived} />,
    ),
  };
}

describe("Archive a skill", () => {
  beforeEach(() => {
    useStore.setState({
      authed: true,
      whoami: { authenticated: true, subject: "alice", org: "dev", roles: ["admin"], is_service_account: false },
      identity: { org: "dev", namespace: "ns", agent: "loom-ui" },
      deniedNamespace: null,
      myNamespaces: null,
    });
    resetNamespaceRoleCache();
    vi.mocked(listGrants).mockResolvedValue({
      rows: [
        { subject: "alice", role: "admin", status: "active", granted_at: "2026-01-01 00:00:00", granted_by: "root" },
        { subject: "frank", role: "viewer", status: "active", granted_at: "2026-01-01 00:00:00", granted_by: "alice" },
        { subject: "gina", role: "viewer", status: "pending", granted_at: "2026-01-01 00:00:00", granted_by: "gina" },
      ],
    });
    vi.mocked(decideSkill).mockResolvedValue({
      revision: 2,
      state: "archived",
      revision_state: "withdrawn",
      published_revision: 0,
    });
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  // Fails if the confirmation leaves out who is served the skill, or what publishing it
  // again takes, or if the archive sends more than the decision.
  it("shows the reach and what publishing again needs", async () => {
    const user = userEvent.setup();
    const { onArchived, container } = control();
    await user.click(screen.getByRole("button", { name: "Archive…" }));
    const dialog = await screen.findByRole("dialog", { name: "Archive deploy-notes?" });
    expect(dialog).toHaveTextContent("Readers of ns stop getting deploy-notes: no revision of it is served.");
    // A folder the command wrote is not removed by an archive, and the confirmation says so.
    expect(dialog).toHaveTextContent("Pulled copies stay where they are.");
    expect(dialog).toHaveTextContent(
      "Publishing it again needs a human administrator: one other than the contributors of its latest revision where the namespace requires independent review.",
    );
    // The grants in force on the skill's namespace; one that waits for approval reads nothing.
    const readers = await within(dialog).findByRole("list", { name: "Who can read this namespace" });
    expect(
      within(readers)
        .getAllByRole("listitem")
        .map((li) => li.textContent),
    ).toEqual(["alice admin", "frank viewer"]);
    expect(vi.mocked(listGrants).mock.calls[0][0]).toEqual({ org: "dev", namespace: "ns" });
    expect(within(dialog).getByText("People who can read this namespace also read its memories.")).toBeVisible();
    // The dialog is drawn outside the control's container: each is checked.
    expect(await axeViolations(container)).toEqual([]);
    expect(await axeViolations(dialog)).toEqual([]);
    expect(vi.mocked(decideSkill)).not.toHaveBeenCalled();

    await user.click(within(dialog).getByRole("button", { name: "Archive" }));
    await waitFor(() => expect(onArchived).toHaveBeenCalledTimes(1));
    expect(vi.mocked(decideSkill).mock.calls).toEqual([
      [{ org: "dev", namespace: "ns" }, "deploy-notes", { decision: "archive" }],
    ]);
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  // Fails if the control is live for a writer, who the server refuses, or opens the
  // confirmation for one.
  it("stays in view with the role it needs for a writer", async () => {
    useStore.setState({
      whoami: { authenticated: true, subject: "bob", org: "dev", roles: ["viewer"], namespaces: ["ns"] },
      myNamespaces: [grant("ns", "writer")],
    });
    control();
    const archive = screen.getByRole("button", { name: "Archive…" });
    expect(archive).toHaveAttribute("aria-disabled", "true");
    expect(archive).toHaveAccessibleDescription("Needs admin on ns. An admin of it can grant that.");
    await userEvent.click(archive);
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(vi.mocked(listGrants)).not.toHaveBeenCalled();
  });

  // Fails if an archive is offered where the server refuses it: a skill that serves nothing.
  it.each<[SkillState, RegExp]>([
    ["unpublished", /^No revision of this skill was published, so there is nothing to archive\./],
    ["archived", /^This skill is archived already\.$/],
  ])("is unavailable for a skill that is %s", (state, reason) => {
    control(vi.fn(), state);
    const archive = screen.getByRole("button", { name: "Archive…" });
    expect(archive).toHaveAttribute("aria-disabled", "true");
    expect(archive).toHaveAccessibleDescription(reason);
  });

  // Fails if a refused archive closes the confirmation as if it had landed.
  it("shows the server's refusal and archives nothing", async () => {
    vi.mocked(decideSkill).mockRejectedValueOnce(
      new ApiError({
        status: 409,
        code: "PRECONDITION_FAILED",
        message:
          "no revision of this skill was ever served, so there is nothing to archive; `skill.delete` removes a draft or the whole skill",
      }),
    );
    const user = userEvent.setup();
    const { onArchived } = control();
    await user.click(screen.getByRole("button", { name: "Archive…" }));
    const dialog = await screen.findByRole("dialog", { name: "Archive deploy-notes?" });
    await user.click(within(dialog).getByRole("button", { name: "Archive" }));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "no revision of this skill was ever served, so there is nothing to archive",
    );
    expect(onArchived).not.toHaveBeenCalled();
  });

  const noteField = () => screen.getByRole("textbox", { name: "Note (optional)" }) as HTMLTextAreaElement;

  // Fails if the reason an administrator typed is not sent with the decision, is sent
  // untrimmed, or if the field says nothing of what the note is for.
  it("sends the note with the archive", async () => {
    const user = userEvent.setup();
    const { onArchived } = control();
    await user.click(screen.getByRole("button", { name: "Archive…" }));
    const dialog = await screen.findByRole("dialog", { name: "Archive deploy-notes?" });
    expect(noteField()).toHaveAccessibleDescription("Why the skill is archived.");
    // After who stops being served, before the outcome.
    const readers = await within(dialog).findByRole("list", { name: "Who can read this namespace" });
    expect(readers.compareDocumentPosition(noteField()) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    fireEvent.change(noteField(), { target: { value: "  Replaced by the runbook.  " } });
    expect(await axeViolations(dialog)).toEqual([]);
    await user.click(within(dialog).getByRole("button", { name: "Archive" }));
    await waitFor(() => expect(onArchived).toHaveBeenCalledTimes(1));
    expect(vi.mocked(decideSkill).mock.calls).toEqual([
      [{ org: "dev", namespace: "ns" }, "deploy-notes", { decision: "archive", note: "Replaced by the runbook." }],
    ]);
  });

  // Fails if a note the server would refuse for its length can be sent with an archive,
  // or if the button does not say why it is off.
  it("keeps Archive off while the note is too long", async () => {
    const user = userEvent.setup();
    control();
    await user.click(screen.getByRole("button", { name: "Archive…" }));
    const dialog = await screen.findByRole("dialog", { name: "Archive deploy-notes?" });
    const archive = within(dialog).getByRole("button", { name: "Archive" });
    fireEvent.change(noteField(), { target: { value: "a".repeat(501) } });
    expect(archive).toHaveAttribute("aria-disabled", "true");
    expect(archive).toHaveAccessibleDescription("The note is over 500 characters.");
    await user.click(archive);
    expect(vi.mocked(decideSkill)).not.toHaveBeenCalled();
    fireEvent.change(noteField(), { target: { value: "a".repeat(500) } });
    expect(archive).not.toHaveAttribute("aria-disabled");
  });

  // Fails if a refusal of the note closes the dialog, hides the server's reason, or drops
  // the note the person would correct.
  it("keeps the dialog and the note when the server refuses the archive", async () => {
    vi.mocked(decideSkill).mockRejectedValueOnce(
      new ApiError({ status: 422, code: "VALIDATION_ERROR", message: "note holds a hidden character" }),
    );
    const user = userEvent.setup();
    const { onArchived } = control();
    await user.click(screen.getByRole("button", { name: "Archive…" }));
    const dialog = await screen.findByRole("dialog", { name: "Archive deploy-notes?" });
    fireEvent.change(noteField(), { target: { value: "Replaced by the runbook." } });
    await user.click(within(dialog).getByRole("button", { name: "Archive" }));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent("note holds a hidden character");
    expect(noteField().value).toBe("Replaced by the runbook.");
    expect(onArchived).not.toHaveBeenCalled();

    await user.click(within(dialog).getByRole("button", { name: "Archive" }));
    await waitFor(() => expect(onArchived).toHaveBeenCalledTimes(1));
    expect(vi.mocked(decideSkill).mock.calls[1][2]).toEqual({ decision: "archive", note: "Replaced by the runbook." });
  });
});
