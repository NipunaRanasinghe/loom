import { act, cleanup, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  browseNamespaces,
  type BrowseEntry,
  type JoinResponse,
  type MyNamespaceEntry,
  type joinNamespace as JoinNamespace,
} from "../api";
import { useStore } from "../lib/state";
import { invalidateShared, sharedMine } from "../lib/sharedReads";
import { toast } from "../components/Toast";
import { confirmAction } from "../components/ConfirmDialog";
import { Browse } from "./Browse";

// The page reads the caller's memberships through the shared list_mine read, which other
// components hold for 30 s: a join, a withdraw or a leave drops it, so the row shows the new
// standing and the next reader asks the server again.

const browse: BrowseEntry[] = [
  {
    namespace: "alpha",
    description: "",
    kind: "memory",
    owner_email: "",
    member_count: 1,
    created_at: "",
    join_policy: "open",
  },
];
const entry = (status: "active" | "pending"): MyNamespaceEntry => ({
  namespace: "alpha",
  role: "viewer",
  status,
  visibility: "public",
  description: "",
  joined_at: null,
  is_new: false,
  kind: "memory",
});
const listMine = vi.fn<() => Promise<MyNamespaceEntry[]>>();
const cancelNamespaceRequest = vi.fn(async () => ({}));
const leaveNamespace = vi.fn(async () => ({}));
const joinNamespace = vi.fn<typeof JoinNamespace>(async () => ({
  joined: true,
  namespace: "alpha",
  role: "viewer",
  status: "active",
  joined_at: "",
}));
vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return {
    ...actual,
    browseNamespaces: vi.fn(async () => browse),
    listMine: () => listMine(),
    cancelNamespaceRequest: () => cancelNamespaceRequest(),
    leaveNamespace: () => leaveNamespace(),
    joinNamespace: (...args: Parameters<typeof JoinNamespace>) => joinNamespace(...args),
  };
});
vi.mock("../components/ConfirmDialog", () => ({ confirmAction: vi.fn(async () => true) }));
vi.mock("../components/Toast", () => ({ toast: vi.fn(), toastError: vi.fn() }));

const row = () => screen.getByRole("button", { name: "alpha" }).closest<HTMLElement>(".list-row") as HTMLElement;

beforeEach(() => {
  invalidateShared();
  browse[0].join_policy = "open";
  vi.mocked(toast).mockClear();
  cancelNamespaceRequest.mockClear();
  listMine.mockReset();
  // A reply queued by a test that stopped early must not answer the next one.
  joinNamespace.mockReset();
  useStore.setState({
    authed: true,
    whoami: { authenticated: true, subject: "alice", org: "acme" },
    identity: { org: "acme", namespace: "team", agent: "loom-ui" },
    view: "browse",
  });
});
afterEach(() => {
  cleanup();
  useStore.setState({ identity: null });
});

describe("Namespaces in your org: a membership change reads list_mine again", () => {
  it("a withdrawn request leaves the row", async () => {
    listMine.mockResolvedValueOnce([entry("pending")]).mockResolvedValue([]);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Withdraw request" }));
    await waitFor(() => expect(within(row()).getByRole("button", { name: "Join" })).toBeInTheDocument());
    expect(listMine).toHaveBeenCalledTimes(2);
  });

  it("keeps the standing it read when the read after a join fails", async () => {
    browse.push({ ...browse[0], namespace: "beta" });
    try {
      const repository: MyNamespaceEntry = { ...entry("active"), namespace: "code-acme", kind: "code" };
      listMine.mockResolvedValueOnce([entry("active"), repository]).mockRejectedValue(new Error("unavailable"));
      const user = userEvent.setup();
      render(<Browse />);
      expect(await screen.findByText(/1 repository available/)).toBeInTheDocument();
      await user.click(await screen.findByRole("button", { name: "Join" }));
      await user.click(await screen.findByRole("radio", { name: "Viewer" }));
      await user.click(screen.getByRole("button", { name: "Join as viewer" }));
      await waitFor(() => expect(listMine).toHaveBeenCalledTimes(2));
      // The read has landed once the list is no longer busy.
      await waitFor(() => expect(screen.getByTestId("browse-list")).not.toHaveAttribute("aria-busy"));
      expect(within(row()).getByRole("button", { name: "Actions for alpha" })).toBeInTheDocument();
      expect(within(row()).queryByRole("button", { name: "Join" })).toBeNull();
      // The caller's own repository still counts.
      expect(screen.getByText(/1 repository available/)).toBeInTheDocument();
    } finally {
      browse.pop();
    }
  });

  it("keeps the standing it read through a Retry whose membership read fails", async () => {
    vi.mocked(browseNamespaces).mockRejectedValueOnce(new Error("unavailable"));
    listMine.mockResolvedValueOnce([entry("active")]).mockRejectedValue(new Error("unavailable"));
    const user = userEvent.setup();
    render(<Browse />);
    const retry = await screen.findByRole("button", { name: "Retry" });
    // The membership the failed page read has expired by the time Retry is pressed.
    invalidateShared();
    await user.click(retry);
    await waitFor(() => expect(listMine).toHaveBeenCalledTimes(2));
    await waitFor(() => expect(screen.getByTestId("browse-list")).not.toHaveAttribute("aria-busy"));
    expect(within(row()).queryByRole("button", { name: "Join" })).toBeNull();
  });

  it("shows none of another org's standing when this org's membership read fails", async () => {
    listMine.mockResolvedValueOnce([{ ...entry("active"), role: "admin" }]).mockRejectedValue(new Error("unavailable"));
    render(<Browse />);
    expect(await screen.findByRole("heading", { name: /Namespaces you manage/ })).toBeInTheDocument();
    invalidateShared();
    act(() => useStore.setState({ identity: { org: "beta", namespace: "team", agent: "loom-ui" } }));
    await waitFor(() => expect(listMine).toHaveBeenCalledTimes(2));
    await waitFor(() => expect(screen.getByTestId("browse-list")).not.toHaveAttribute("aria-busy"));
    expect(screen.queryByRole("heading", { name: /Namespaces you manage/ })).toBeNull();
    expect(within(row()).getByRole("button", { name: "Join" })).toBeInTheDocument();
  });

  it("drops a join's read that answers after the org changed", async () => {
    let answer: (rows: MyNamespaceEntry[]) => void = () => {};
    listMine
      .mockResolvedValueOnce([])
      .mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)))
      .mockResolvedValue([]);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Join" }));
    await user.click(await screen.findByRole("radio", { name: "Viewer" }));
    await user.click(screen.getByRole("button", { name: "Join as viewer" }));
    await waitFor(() => expect(listMine).toHaveBeenCalledTimes(2));
    act(() => useStore.setState({ identity: { org: "beta", namespace: "team", agent: "loom-ui" } }));
    await waitFor(() => expect(listMine).toHaveBeenCalledTimes(3));
    await waitFor(() => expect(screen.getByTestId("browse-list")).not.toHaveAttribute("aria-busy"));
    // The first org's membership answers last, and is not this org's.
    await act(async () => {
      answer([entry("active")]);
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    expect(within(row()).getByRole("button", { name: "Join" })).toBeInTheDocument();
  });

  it("reads nothing for a join that answers after the org changed", async () => {
    let answer: (reply: JoinResponse) => void = () => {};
    joinNamespace.mockImplementationOnce(() => new Promise<JoinResponse>((resolve) => (answer = resolve)));
    listMine
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce([])
      .mockResolvedValue([entry("active")]);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Join" }));
    await user.click(await screen.findByRole("radio", { name: "Viewer" }));
    await user.click(screen.getByRole("button", { name: "Join as viewer" }));
    await waitFor(() => expect(joinNamespace).toHaveBeenCalled());
    act(() => useStore.setState({ identity: { org: "beta", namespace: "team", agent: "loom-ui" } }));
    await waitFor(() => expect(listMine).toHaveBeenCalledTimes(2));
    await waitFor(() => expect(screen.getByTestId("browse-list")).not.toHaveAttribute("aria-busy"));
    await act(async () => {
      answer({ joined: true, namespace: "alpha", role: "viewer", status: "active", joined_at: "" });
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    // The first org's read would answer that alpha is joined; the page shows the second org.
    expect(listMine).toHaveBeenCalledTimes(2);
    expect(within(row()).getByRole("button", { name: "Join" })).toBeInTheDocument();
  });

  it("a left namespace offers Join again", async () => {
    listMine.mockResolvedValueOnce([entry("active")]).mockResolvedValue([]);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Actions for alpha" }));
    await user.click(within(await screen.findByRole("menu")).getByRole("menuitem", { name: "Leave" }));
    await waitFor(() => expect(within(row()).getByRole("button", { name: "Join" })).toBeInTheDocument());
    expect(listMine).toHaveBeenCalledTimes(2);
  });

  it.each([
    [
      "a row's Join",
      async (user: ReturnType<typeof userEvent.setup>) => {
        await user.click(await screen.findByRole("button", { name: "Join" }));
        await user.click(await screen.findByRole("radio", { name: "Viewer" }));
        await user.click(screen.getByRole("button", { name: "Join as viewer" }));
      },
    ],
    [
      "a request for a typed name",
      async (user: ReturnType<typeof userEvent.setup>) => {
        await screen.findByRole("button", { name: "Join" });
        await user.type(screen.getByLabelText("Search namespaces"), "secret-ops");
        await user.click(await screen.findByRole("button", { name: "Request access" }));
      },
    ],
  ])("%s reads list_mine again", async (_, join) => {
    listMine.mockResolvedValue([]);
    const user = userEvent.setup();
    render(<Browse />);
    await join(user);
    await waitFor(() => expect(joinNamespace).toHaveBeenCalled());
    await waitFor(async () => {
      await sharedMine("acme");
      expect(listMine).toHaveBeenCalledTimes(2);
    });
  });
});

describe("Namespaces in your org: a join that waits says what the caller holds meanwhile", () => {
  it.each<
    [string, MyNamespaceEntry[], string, string, string, Omit<JoinResponse, "pending_admins" | "joined_at">, string]
  >([
    [
      "a caller with no grant has no access",
      [],
      "Join",
      "Writer",
      "The request itself gives no access until an admin approves it.",
      { joined: false, namespace: "alpha", role: "writer", status: "pending", requested_role: "writer" },
      "Your writer request on alpha is awaiting approval from ann.",
    ],
    [
      "a member keeps the role they hold",
      [{ ...entry("active"), role: "writer" }],
      "Request upgrade",
      "Admin",
      "You keep your current access meanwhile.",
      { joined: true, namespace: "alpha", role: "writer", status: "pending", requested_role: "admin" },
      "You keep your writer access; your admin request on alpha is awaiting approval from ann.",
    ],
  ])("%s", async (_, rows, open, pick, warning, reply, said) => {
    listMine.mockResolvedValue(rows);
    joinNamespace.mockResolvedValueOnce({ ...reply, pending_admins: ["ann"], joined_at: "" });
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: open }));
    await user.click(await screen.findByRole("radio", { name: pick }));
    expect(screen.getByRole("dialog")).toHaveTextContent(warning);
    await user.click(screen.getByRole("button", { name: `Request ${pick.toLowerCase()}` }));
    expect(joinNamespace).toHaveBeenCalledWith("acme", "alpha", { role: pick.toLowerCase() });
    await waitFor(() => expect(toast).toHaveBeenCalledWith(said, "ok"));
  });

  it.each([
    ["a platform admin", { roles: ["platform_admin"] }],
    ["a token whose `*` claim does not name the namespace", { roles: ["writer"], namespaces: ["*"] }],
  ])("tells %s who holds a grant that they keep their current access, which may exceed it", async (_, claims) => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", ...claims } });
    listMine.mockResolvedValue([{ ...entry("active"), role: "writer" }]);
    joinNamespace.mockResolvedValueOnce({
      joined: true,
      namespace: "alpha",
      role: "writer",
      status: "pending",
      requested_role: "admin",
      pending_admins: ["ann"],
      joined_at: "",
    });
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Request upgrade" }));
    await user.click(await screen.findByRole("radio", { name: "Admin" }));
    await user.click(screen.getByRole("button", { name: "Request admin" }));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        "You keep your current access; your admin request on alpha is awaiting approval from ann.",
        "ok",
      ),
    );
  });
});

describe("Namespaces in your org: the join dialog follows the namespace's rule", () => {
  it("starts a newcomer at viewer, which an open namespace grants at once", async () => {
    listMine.mockResolvedValue([]);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Join" }));
    expect(screen.getByRole("radio", { name: "Viewer" })).toBeChecked();
    await user.click(screen.getByRole("button", { name: "Join as viewer" }));
    await waitFor(() => expect(joinNamespace).toHaveBeenCalledWith("acme", "alpha", { role: "viewer" }));
  });

  it("asks for approval of a viewer join where the rule is approval, whatever requires_approval says", async () => {
    browse[0].join_policy = "approval";
    browse[0].requires_approval = false;
    try {
      listMine.mockResolvedValue([]);
      const user = userEvent.setup();
      render(<Browse />);
      await user.click(await screen.findByRole("button", { name: "Join" }));
      expect(screen.getByRole("button", { name: "Request viewer" })).toBeInTheDocument();
      expect(screen.getByRole("dialog")).toHaveTextContent("This namespace requires admin approval for every join");
    } finally {
      delete browse[0].requires_approval;
    }
  });
});

describe("Namespaces in your org: a token's claim and a request are no grant", () => {
  it.each([
    [false, "Join as viewer"],
    [true, "Request viewer"],
  ])(
    "tells a caller whose access is the token's claim alone that a grant caps it (approval: %s)",
    async (requires, viewerButton) => {
      browse[0].join_policy = requires ? "approval" : "open";
      // `namespace.list_mine` lists a `jwt` row only where the token's claim names the namespace.
      useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", namespaces: ["alpha"] } });
      listMine.mockResolvedValue([{ ...entry("active"), role: "jwt" }]);
      const user = userEvent.setup();
      render(<Browse />);
      // A claim is no grant: the row offers a join, and the dialog is a newcomer's.
      const join = await screen.findByRole("button", { name: "Join" });
      await user.hover(join);
      await waitFor(() =>
        expect(join).toHaveAccessibleDescription("Your token gives you access here — join or request a role"),
      );
      await user.click(join);
      const dialog = screen.getByRole("dialog");
      expect(dialog).toHaveTextContent("Join alpha");
      expect(dialog).toHaveTextContent("Your token gives you access here.");
      const caps = "Your access here comes from your token, and a grant here caps it";
      // Whatever role is picked, the row a join writes caps the claim.
      await user.click(await screen.findByRole("radio", { name: "Writer" }));
      expect(dialog).toHaveTextContent(caps);
      expect(screen.getByRole("button", { name: "Request writer" })).toBeInTheDocument();
      // The notice says what the request does to the claim; the request's alert does not say it again.
      expect(dialog).toHaveTextContent("Your writer request waits in the admin queue");
      expect(dialog).not.toHaveTextContent("You keep your current access meanwhile.");
      expect(dialog).not.toHaveTextContent("The request itself gives no access");
      await user.click(screen.getByRole("radio", { name: "Viewer" }));
      expect(dialog).toHaveTextContent(caps);
      expect(screen.getByRole("button", { name: viewerButton })).toBeInTheDocument();
    },
  );

  it("says nothing of a platform admin's access, which no grant caps, and shows no cap notice", async () => {
    useStore.setState({
      whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["platform_admin"], namespaces: ["alpha"] },
    });
    listMine.mockResolvedValue([{ ...entry("active"), role: "jwt" }]);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Join" }));
    const dialog = screen.getByRole("dialog");
    await user.click(await screen.findByRole("radio", { name: "Writer" }));
    expect(dialog).toHaveTextContent("Your writer request waits in the admin queue");
    expect(dialog).not.toHaveTextContent("You keep your current access meanwhile.");
    expect(dialog).not.toHaveTextContent("The request itself gives no access");
    expect(dialog).not.toHaveTextContent("a grant here caps it");
  });

  it.each([
    ["a platform admin", { roles: ["platform_admin"] }],
    ["a token whose `*` claim no grant caps", { roles: ["writer"], namespaces: ["*"] }],
    [
      "a service account, which may read through its creator's grant",
      { subject: "sa:bot", roles: ["writer"], namespaces: ["alpha"], is_service_account: true },
    ],
  ])("says nothing of the access of %s with no row", async (_, claims) => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", ...claims } });
    listMine.mockResolvedValue([]);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Join" }));
    const dialog = screen.getByRole("dialog");
    await user.click(await screen.findByRole("radio", { name: "Writer" }));
    expect(dialog).toHaveTextContent("Your writer request waits in the admin queue");
    expect(dialog).not.toHaveTextContent("You keep your current access meanwhile.");
    expect(dialog).not.toHaveTextContent("The request itself gives no access");
  });

  it("tells a `*` claim that names the namespace, with no row, that a request gives no access", async () => {
    // A withdrawn request leaves its row capping the claim at nothing, and no `jwt` row.
    useStore.setState({
      whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["writer"], namespaces: ["*", "alpha"] },
    });
    listMine.mockResolvedValue([]);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Join" }));
    const dialog = screen.getByRole("dialog");
    await user.click(await screen.findByRole("radio", { name: "Writer" }));
    expect(dialog).toHaveTextContent("The request itself gives no access until an admin approves it.");
  });

  it("shows the cap notice to a `*` claim that names the namespace, beside its `jwt` row", async () => {
    useStore.setState({
      whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["writer"], namespaces: ["*", "alpha"] },
    });
    listMine.mockResolvedValue([{ ...entry("active"), role: "jwt" }]);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Join" }));
    const dialog = screen.getByRole("dialog");
    await user.click(await screen.findByRole("radio", { name: "Writer" }));
    expect(dialog).toHaveTextContent("Your access here comes from your token, and a grant here caps it");
    expect(dialog).not.toHaveTextContent("You keep your current access meanwhile.");
    expect(dialog).not.toHaveTextContent("The request itself gives no access");
  });

  it.each([
    ["a person's token", "alice", false, true],
    // The server reads a creator only for an `sa:` subject, so a person's token is capped
    // whatever its `sa` claim says (`loom mint-token` sets it unless told otherwise).
    ["a person's token marked a service account's", "alice", true, true],
    // A service account reads through its creator's live grant, a delegated token always and an
    // account that inherits its creator's grants where its own row grants nothing live, which no
    // token shows.
    ["a service account's token", "sa:bot", true, false],
  ])(
    "shows %s beside its `jwt` row the cap notice only where a row caps it, in the join dialog and on the Request access card",
    async (_, subject, sa, capped) => {
      useStore.setState({
        whoami: {
          authenticated: true,
          subject,
          org: "acme",
          roles: ["writer"],
          namespaces: ["alpha", "secret-ops"],
          is_service_account: sa,
        },
      });
      listMine.mockResolvedValue([
        { ...entry("active"), role: "jwt" },
        { ...entry("active"), namespace: "secret-ops", role: "jwt" },
      ]);
      const user = userEvent.setup();
      render(<Browse />);
      await user.click(await screen.findByRole("button", { name: "Join" }));
      const dialog = screen.getByRole("dialog");
      await user.click(await screen.findByRole("radio", { name: "Writer" }));
      expect(dialog).toHaveTextContent("Your writer request waits in the admin queue");
      expect(dialog.textContent?.includes("a grant here caps it")).toBe(capped);
      expect(dialog).not.toHaveTextContent("The request itself gives no access");
      await user.click(screen.getByRole("button", { name: "Cancel" }));
      await user.type(screen.getByLabelText("Search namespaces"), "secret-ops");
      expect(await screen.findByRole("button", { name: "Request access" })).toBeEnabled();
      expect(screen.queryByText(/a grant here caps it/) !== null).toBe(capped);
    },
  );

  it.each<[string, Partial<MyNamespaceEntry>]>([
    ["the token's claim", { role: "jwt" }],
    ["the creator's grant a client token inherits", { role: "writer", inherited: true }],
  ])("offers no Leave where the caller's access is %s", async (_label, row) => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", namespaces: ["alpha"] } });
    listMine.mockResolvedValue([{ ...entry("active"), ...row }]);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Actions for alpha" }));
    const menu = await screen.findByRole("menu");
    expect(within(menu).getByRole("menuitem", { name: "Copy name" })).toBeInTheDocument();
    expect(within(menu).queryByRole("menuitem", { name: "Leave" })).toBeNull();
  });

  it("tells a caller whose access to a typed name is the token's claim that a request caps it", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", namespaces: ["secret-ops"] } });
    listMine.mockResolvedValue([{ ...entry("active"), namespace: "secret-ops", role: "jwt" }]);
    const user = userEvent.setup();
    render(<Browse />);
    await screen.findByRole("button", { name: "Join" });
    await user.type(screen.getByLabelText("Search namespaces"), "secret-ops");
    expect(await screen.findByRole("button", { name: "Request access" })).toBeEnabled();
    expect(screen.getByText(/Your access here comes from your token, and a grant here caps it/)).toBeInTheDocument();
  });

  it.each([
    ["a token whose claim names it, capped at an ended request", { namespaces: ["secret-ops"] }, true],
    ["a caller with no claim there", {}, true],
    // A platform admin is offered no card: their reach admins every namespace.
    ["a token whose `*` claim no grant caps", { roles: ["writer"], namespaces: ["*"] }, false],
  ])("tells %s, with no row on a typed name, whether a request that waits gives access", async (_, claims, told) => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", ...claims } });
    // list_mine lists no row for a claim capped at a grant that is no longer live.
    listMine.mockResolvedValue([]);
    const user = userEvent.setup();
    render(<Browse />);
    await screen.findByRole("button", { name: "Join" });
    await user.type(screen.getByLabelText("Search namespaces"), "secret-ops");
    expect(await screen.findByRole("button", { name: "Request access" })).toBeEnabled();
    expect(
      screen.queryByText("A request that waits for an admin gives no access until one approves it.") !== null,
    ).toBe(told);
    expect(screen.queryByText(/a grant here caps it/)).toBeNull();
  });

  it.each([
    ["a newcomer", { whoami: {}, rows: [] }, true],
    [
      "a token's claim beside its `jwt` row, which reads the cap notice",
      { whoami: { namespaces: ["alpha"] }, rows: [{ role: "jwt" }] },
      false,
    ],
    ["a platform admin", { whoami: { roles: ["platform_admin"] }, rows: [] }, false],
  ])(
    "tells %s asking for viewer where every join needs approval whether the request gives access",
    async (_, at, told) => {
      browse[0].join_policy = "approval";
      useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", ...at.whoami } });
      listMine.mockResolvedValue(at.rows.map((r) => ({ ...entry("active"), ...r }) as MyNamespaceEntry));
      const user = userEvent.setup();
      render(<Browse />);
      await user.click(await screen.findByRole("button", { name: "Join" }));
      const dialog = screen.getByRole("dialog");
      await user.click(await screen.findByRole("radio", { name: "Viewer" }));
      expect(dialog).toHaveTextContent("This namespace requires admin approval for every join");
      expect(dialog.textContent?.includes("The request itself gives no access until an admin approves it.")).toBe(told);
    },
  );

  it("offers no guide on a row whose request is all the caller has there", async () => {
    listMine.mockResolvedValue([{ ...entry("pending"), role: "writer" }]);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Actions for alpha" }));
    const menu = await screen.findByRole("menu");
    expect(within(menu).queryByRole("menuitem", { name: "Guide" })).toBeNull();
  });
});

describe("Namespaces in your org: a row shows the standing a change leaves", () => {
  it.each<[string, MyNamespaceEntry[]]>([
    ["a token's claim", [{ ...entry("active"), role: "jwt" }]],
    ["no row", []],
  ])("shows a join granted at once over %s as the role it gave", async (_, before) => {
    listMine.mockResolvedValueOnce(before).mockResolvedValue([entry("active")]);
    joinNamespace.mockResolvedValueOnce({
      joined: true,
      namespace: "alpha",
      role: "viewer",
      status: "active",
      joined_at: "",
    });
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Join" }));
    await user.click(await screen.findByRole("radio", { name: "Viewer" }));
    await user.click(screen.getByRole("button", { name: "Join as viewer" }));
    // A viewer grant now stands, read back from the server: the row offers more, and a Leave.
    const upgrade = await within(row()).findByRole("button", { name: "Request upgrade" });
    await user.hover(upgrade);
    await waitFor(() => expect(upgrade).toHaveAccessibleDescription("You're a viewer — request writer or admin"));
    await user.click(screen.getByRole("button", { name: "Actions for alpha" }));
    expect(within(await screen.findByRole("menu")).getByRole("menuitem", { name: "Leave" })).toBeInTheDocument();
  });

  it("reads a namespace named like an object key as any other", async () => {
    browse[0].namespace = "constructor";
    try {
      listMine.mockResolvedValue([{ ...entry("pending"), namespace: "constructor" }]);
      const user = userEvent.setup();
      render(<Browse />);
      await user.click(await screen.findByRole("button", { name: "Withdraw request" }));
      expect(vi.mocked(confirmAction).mock.lastCall?.[0].message).toBe(
        "The admins stop seeing it. You can ask again any time.",
      );
    } finally {
      browse[0].namespace = "alpha";
    }
  });

  it("offers a writer only admin", async () => {
    listMine.mockResolvedValue([{ ...entry("active"), role: "writer" }]);
    const user = userEvent.setup();
    render(<Browse />);
    const upgrade = await screen.findByRole("button", { name: "Request upgrade" });
    await user.hover(upgrade);
    await waitFor(() => expect(upgrade).toHaveAccessibleDescription("You're a writer — request admin"));
  });

  it.each<[string, MyNamespaceEntry[], string[], string, string[]?]>([
    [
      "a member",
      [{ ...entry("active"), pending_role: "writer" }],
      [],
      "Keeps your current access; the request just leaves the admin queue.",
    ],
    [
      "a caller whose request is all they have",
      [entry("pending")],
      [],
      "The admins stop seeing it. You can ask again any time.",
    ],
    [
      "a caller whose token names the namespace",
      [entry("pending")],
      ["alpha"],
      "The admins stop seeing it. Your token's access here does not come back: the withdrawn request still caps it. You can ask again any time.",
    ],
    [
      "a platform admin whose token names the namespace",
      [entry("pending")],
      ["alpha"],
      "The admins stop seeing it. You can ask again any time.",
      ["platform_admin"],
    ],
  ])("tells %s what withdrawing leaves", async (_, rows, named, said, roles = []) => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles, namespaces: named } });
    listMine.mockResolvedValue(rows);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Withdraw request" }));
    expect(vi.mocked(confirmAction).mock.lastCall?.[0].message).toBe(said);
  });
});

describe("Browse: delegated token directory actions", () => {
  const delegated = () =>
    useStore.setState({ whoami: { authenticated: true, subject: "token", org: "acme", delegated: true } });
  const hint = "Not joinable with this token — the account that created it joins";

  it.each([false, true])("does not offer a delegated token a join (approval: %s)", async (approval) => {
    delegated();
    browse[0].join_policy = approval ? "approval" : "open";
    listMine.mockResolvedValue([]);
    const user = userEvent.setup();
    render(<Browse />);
    const name = await screen.findByRole("button", { name: "alpha" });
    expect(await screen.findByText(hint)).toBeInTheDocument();
    expect(within(row()).queryByRole("button", { name: "Join" })).toBeNull();
    expect(name).toHaveAttribute("aria-disabled", "true");
    expect(name).toHaveAccessibleDescription(hint);
    name.focus();
    expect(name).toHaveFocus();
    await user.keyboard("{Enter}");
    await user.keyboard(" ");
    await user.click(name);
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(joinNamespace).not.toHaveBeenCalled();
  });

  it("keeps membership and Leave but does not offer an upgrade", async () => {
    delegated();
    listMine.mockResolvedValue([entry("active")]);
    const user = userEvent.setup();
    render(<Browse />);
    expect(await screen.findByText(hint)).toBeInTheDocument();
    expect(within(row()).queryByRole("button", { name: "Request upgrade" })).toBeNull();
    await user.click(within(row()).getByRole("button", { name: "Actions for alpha" }));
    expect(within(await screen.findByRole("menu")).getByRole("menuitem", { name: "Leave" })).toBeInTheDocument();
  });

  it("preserves pending request withdrawal", async () => {
    delegated();
    listMine.mockResolvedValueOnce([entry("pending")]).mockResolvedValue([]);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Withdraw request" }));
    expect(cancelNamespaceRequest).toHaveBeenCalled();
    expect(await screen.findByText(hint)).toBeInTheDocument();
  });

  it("preserves withdrawal of a pending upgrade alongside a held role", async () => {
    delegated();
    listMine.mockResolvedValue([{ ...entry("active"), pending_role: "writer" }]);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Withdraw request" }));
    expect(cancelNamespaceRequest).toHaveBeenCalled();
  });

  it("keeps Join when delegated is absent and upgrade for an ordinary member", async () => {
    listMine.mockResolvedValueOnce([]).mockResolvedValue([entry("active")]);
    const user = userEvent.setup();
    render(<Browse />);
    await user.click(await screen.findByRole("button", { name: "Join" }));
    expect(await screen.findByRole("dialog")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Cancel" }));
    invalidateShared();
    act(() => useStore.setState({ identity: { org: "beta", namespace: "team", agent: "loom-ui" } }));
    expect(await screen.findByRole("button", { name: "Request upgrade" })).toBeInTheDocument();
  });
});
