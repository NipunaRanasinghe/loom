import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../../test/rtl";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { listCollections, type AdminUserRow, type AdminUsersResult } from "../../api";
import { invalidateShared } from "../../lib/sharedReads";
import { useStore } from "../../lib/state";
import { Users } from "./Users";
import { ApiError } from "../../lib/errors";
import { ToastViewport } from "../../components/Toast";

// The page reads up to 1,000 accounts at a time, adds the next ones on "Load more
// accounts", and pages them in Click UI's Table, 50 at a time. A filter starts again from
// the first page; the first read is the Table's header over a skeleton. An answer whose
// note says the listing could not check which namespaces the reader can read is a read
// that failed, and the page then holds no earlier answer as current: a read in flight
// draws the loading state. Any other note is shown above the accounts.

const adminListUsers = vi.fn();
const changeOrgAdmin = vi.fn();
const confirmAction = vi.fn();
vi.mock("../../components/ConfirmDialog", () => ({ confirmAction: (...a: unknown[]) => confirmAction(...a) }));
vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return {
    ...actual,
    adminListUsers: (...a: unknown[]) => adminListUsers(...a),
    changeOrgAdmin: (...a: unknown[]) => changeOrgAdmin(...a),
    listCollections: vi.fn(async () => ({
      collections: [{ namespace: "col-r", parent: "", personal: false, role: "admin", title: "Research" }],
      next_cursor: null,
    })),
  };
});

const user = (i: number, pending = false): AdminUserRow => ({
  subject: `user-${i}@example.com`,
  contact_email: "",
  grants: [
    {
      namespace: "team",
      role: "viewer",
      is_owner: false,
      granted_at: null,
      ...(pending ? { pending_role: "writer" } : {}),
    },
  ],
  is_platform_admin: false,
  last_active: null,
  has_password_auth: true,
});
const result = (users: AdminUserRow[]): AdminUsersResult => ({
  users,
  total: users.length,
  total_pending_elevations: users.filter((u) => u.grants.some((g) => g.pending_role)).length,
  total_active_last_7d: 0,
  platform_admins_configured: [],
});

const bodyRows = () =>
  within(screen.getByRole("table", { name: "Users" }))
    .getAllByRole("row")
    .slice(1);

beforeEach(() => {
  adminListUsers.mockReset();
  changeOrgAdmin.mockReset();
  confirmAction.mockReset();
  localStorage.clear();
  useStore.setState({
    identity: { org: "acme", namespace: "team", agent: "loom-ui" },
    whoami: { authenticated: true, subject: "op@example.com", org: "acme", roles: ["org_admin"], namespaces: [] },
  });
});
afterEach(() => {
  cleanup();
  useStore.setState({ identity: null, whoami: null, myNamespaces: null });
  invalidateShared();
});

describe("Users gate", () => {
  // admin.users requires ORG_ADMIN: the page opened by URL without it reads nothing.
  it.each(["ADMIN", "WRITER"])("opened by URL with only %s, it sends no admin.users read", async (role) => {
    useStore.setState({
      whoami: { authenticated: true, subject: "op@example.com", org: "acme", roles: [role], namespaces: [] },
    });
    render(<Users />);
    expect(screen.getByText("Operators only")).toBeInTheDocument();
    await new Promise((r) => setTimeout(r, 20));
    expect(adminListUsers).not.toHaveBeenCalled();
  });

  it("tells a caller without the role which accounts the view lists", () => {
    useStore.setState({
      whoami: { authenticated: true, subject: "op@example.com", org: "acme", roles: ["ADMIN"], namespaces: [] },
    });
    render(<Users />);
    expect(
      screen.getByText(
        "The Users view lists the accounts with a grant or a namespace of their own in the org, outside the restricted namespaces an admin cannot read. It's gated to platform / org admins — the operators running this Loom. Your token doesn't carry that role.",
      ),
    ).toBeInTheDocument();
  });
});

describe("Users table", () => {
  // The count's live region is there before the first read answers, so the count is said.
  it("mounts its count region before the read answers", async () => {
    adminListUsers.mockImplementation(() => new Promise((r) => setTimeout(() => r(result([user(1), user(2)])), 50)));
    render(<Users />);
    const bar = document.querySelector<HTMLElement>('[role="group"][aria-label="Filters and count"]');
    const live = bar?.querySelector('[aria-live="polite"]');
    expect(live).toBeEmptyDOMElement();
    await waitFor(() => expect(live).toHaveTextContent("1–2 of 2"));
  });

  it("reads up to 1,000 accounts and shows them 50 to a page", async () => {
    adminListUsers.mockResolvedValue(result(Array.from({ length: 120 }, (_, i) => user(i + 1))));
    render(<Users />);
    await screen.findByText("user-1@example.com");
    expect(adminListUsers.mock.calls[0][0].limit).toBe(1000);
    expect(bodyRows()).toHaveLength(50);
    expect(screen.getByRole("navigation", { name: "Users pages" })).toHaveTextContent("1–50 of 120");

    fireEvent.click(screen.getByRole("button", { name: "Next page" }));
    expect(await screen.findByText("user-51@example.com")).toBeInTheDocument();
    expect(screen.queryByText("user-1@example.com")).toBeNull();
    expect(document.getElementById("users-list")).toHaveFocus();
  });

  it("starts a filter from its first page, and draws no pager for one page", async () => {
    const users = Array.from({ length: 120 }, (_, i) => user(i + 1, i < 3));
    adminListUsers.mockResolvedValue(result(users));
    render(<Users />);
    await screen.findByText("user-1@example.com");
    fireEvent.click(screen.getByRole("button", { name: "Next page" }));
    await screen.findByText("user-51@example.com");
    fireEvent.click(screen.getByRole("button", { name: /Pending elevation/ }));
    expect(await screen.findByText("user-1@example.com")).toBeInTheDocument();
    expect(bodyRows()).toHaveLength(3);
    expect(screen.queryByRole("navigation", { name: "Users pages" })).toBeNull();
  });

  it("draws the first read as the table's header over a skeleton, marked busy", async () => {
    adminListUsers.mockReturnValue(new Promise(() => {}));
    render(<Users />);
    const table = await screen.findByRole("table", { name: "Users" });
    expect(table).toHaveAttribute("aria-busy", "true");
    // The first read waits 300 ms before its loader shows, like every loader
    // (ui/LoadingSkeleton), under the header row already in place.
    expect(within(table).queryByText("Loading data")).toBeNull();
    expect(within(table).getByRole("status", { name: "Loading users" })).toBeInTheDocument();
    expect(within(table).getByRole("columnheader", { name: "Subject" })).toBeInTheDocument();
  });
});

const toolbar = () => document.querySelector<HTMLElement>('[role="group"][aria-label="Filters and count"]');

describe("Users count, times and failure", () => {
  it("says the list holds the first 1,000 accounts when the org has more", async () => {
    adminListUsers.mockResolvedValue({
      ...result(Array.from({ length: 1000 }, (_, i) => user(i + 1))),
      total: 3421,
    });
    render(<Users />);
    await screen.findByText("user-1@example.com");
    expect(toolbar()).toHaveTextContent("the first 1,000 of 3,421 accounts");
    expect(screen.getByRole("button", { name: /All/ })).toHaveTextContent("All1,000");
  });

  it("adds the next accounts after its cursor on Load more", async () => {
    adminListUsers
      .mockResolvedValueOnce({ ...result([user(1), user(2)]), total: 3, next_cursor: "c1" })
      .mockResolvedValueOnce({ ...result([user(3)]), total: 3, next_cursor: null });
    render(<Users />);
    await screen.findByText("user-1@example.com");
    expect(toolbar()).toHaveTextContent("the first 2 of 3 accounts");
    fireEvent.click(screen.getByRole("button", { name: "Load more accounts" }));
    expect(await screen.findByText("user-3@example.com")).toBeInTheDocument();
    expect(adminListUsers.mock.calls[1][0]).toMatchObject({ cursor: "c1", limit: 1000 });
    expect(bodyRows()).toHaveLength(3);
    expect(toolbar()).toHaveTextContent("1–3 of 3");
    expect(toolbar()).not.toHaveTextContent("the first");
    expect(screen.queryByRole("button", { name: "Load more accounts" })).toBeNull();
  });

  it("adds nothing from a server that does not page", async () => {
    adminListUsers
      .mockResolvedValueOnce({ ...result([user(1), user(2)]), total: 3, next_cursor: "c1" })
      .mockResolvedValueOnce({ ...result([user(1), user(2)]), total: 3, ignored_args: ["cursor"] });
    render(<Users />);
    await screen.findByText("user-1@example.com");
    fireEvent.click(screen.getByRole("button", { name: "Load more accounts" }));
    await waitFor(() => expect(adminListUsers).toHaveBeenCalledTimes(2));
    await act(async () => {});
    expect(bodyRows()).toHaveLength(2);
  });

  it("counts the page in the toolbar, once", async () => {
    adminListUsers.mockResolvedValue(result(Array.from({ length: 120 }, (_, i) => user(i + 1))));
    render(<Users />);
    await screen.findByText("user-1@example.com");
    expect(toolbar()).toHaveTextContent("1–50 of 120");
    expect(screen.queryByText(/accounts? shown/)).toBeNull();
    // The All filter keeps its count.
    expect(screen.getByRole("button", { name: /All/ })).toHaveTextContent("All120");
  });

  it("shows last activity as a list time", async () => {
    const at = new Date(Date.now() - 3 * 3600_000).toISOString();
    adminListUsers.mockResolvedValue(result([{ ...user(1), last_active: at }]));
    render(<Users />);
    const time = await screen.findByText("3h ago");
    expect(time.tagName).toBe("TIME");
  });

  it("says a failed read failed, with Retry, and draws no filters or count", async () => {
    adminListUsers.mockRejectedValueOnce(new ApiError({ status: 503, message: "down", requestId: "req-7" }));
    render(<Users />);
    expect(await screen.findByText("Couldn't load users")).toBeInTheDocument();
    expect(screen.getByText(/req-7/)).toBeInTheDocument();
    expect(screen.queryByText("No accounts to show")).toBeNull();
    adminListUsers.mockResolvedValue(result([user(1)]));
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByText("user-1@example.com")).toBeInTheDocument();
  });
});

const UNREAD_LINE = "Loom couldn't check which namespaces you can read just now, so it listed no account. Try again.";
/** The answer of a listing that could not check which namespaces the reader can read; its
 *  note may carry a reason after the effect. */
const unread = (reason = ""): AdminUsersResult => ({
  ...result([]),
  next_cursor: null,
  degraded: [`identity: restricted_unread${reason}`],
});
const countRegion = () => toolbar()?.querySelector('[aria-live="polite"]');
const notice = () => screen.getByText("Part of this answer is missing:").closest<HTMLElement>('[role="status"]');

describe("Users, what the list holds", () => {
  it("describes the list as outside the restricted namespaces the reader cannot read", async () => {
    adminListUsers.mockResolvedValue(result([user(1)]));
    render(<Users />);
    await screen.findByText("user-1@example.com");
    expect(
      screen.getByText(
        "See the accounts with a grant or a namespace of their own in the organization, outside the restricted namespaces you cannot read, what they can reach, and when they were last active.",
      ),
    ).toBeInTheDocument();
  });

  it("says a complete answer with no account has no accounts to show", async () => {
    adminListUsers.mockResolvedValue(result([]));
    render(<Users />);
    expect(await screen.findByText("No accounts to show")).toBeInTheDocument();
    expect(
      screen.getByText("People who own or are granted on a namespace you can read appear here."),
    ).toBeInTheDocument();
    expect(screen.queryByRole("alert")).toBeNull();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
  });

  it("draws no notice for a complete answer", async () => {
    adminListUsers.mockResolvedValue(result([user(1)]));
    render(<Users />);
    await screen.findByText("user-1@example.com");
    expect(screen.queryByText("Part of this answer is missing:")).toBeNull();
  });
});

describe("Users, a list that could not be read", () => {
  it("says the list could not be read, with Retry, and draws no empty state, filters or count", async () => {
    adminListUsers.mockResolvedValueOnce(unread());
    render(<Users />);
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("Couldn't load users");
    expect(alert).toHaveTextContent(UNREAD_LINE);
    expect(screen.queryByText("No accounts to show")).toBeNull();
    expect(screen.queryByLabelText("Filter users")).toBeNull();
    expect(screen.queryByRole("checkbox", { name: "Include service accounts" })).toBeNull();
    expect(countRegion()).toBeEmptyDOMElement();
    expect(document.body).not.toHaveTextContent("restricted_unread");

    // A Retry answered the same way, its note carrying a reason, is the failed read again.
    let answer: (v: unknown) => void = () => {};
    adminListUsers.mockReturnValueOnce(new Promise((r) => (answer = r)));
    fireEvent.click(within(alert).getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(screen.queryByRole("alert")).toBeNull());
    await act(async () => answer(unread(" (a reason)")));
    const again = await screen.findByRole("alert");
    expect(again).toHaveTextContent("Couldn't load users");
    expect(again).toHaveTextContent(UNREAD_LINE);
    expect(screen.queryByText("No accounts to show")).toBeNull();
    expect(document.body).not.toHaveTextContent("restricted_unread");
    expect(adminListUsers).toHaveBeenCalledTimes(2);

    adminListUsers.mockResolvedValueOnce(result([user(1)]));
    fireEvent.click(within(again).getByRole("button", { name: "Retry" }));
    expect(await screen.findByText("user-1@example.com")).toBeInTheDocument();
    expect(screen.queryByRole("alert")).toBeNull();
    expect(adminListUsers).toHaveBeenCalledTimes(3);
  });

  it("draws a Refresh that could not be read as the failed read, with no account and no count", async () => {
    adminListUsers.mockResolvedValueOnce(result([user(1), user(2)]));
    render(<Users />);
    await screen.findByText("user-1@example.com");
    adminListUsers.mockResolvedValueOnce(unread());
    fireEvent.click(screen.getByRole("button", { name: /Refresh/ }));
    expect(await screen.findByText("Couldn't load users")).toBeInTheDocument();
    expect(screen.getByRole("alert")).toHaveTextContent(UNREAD_LINE);
    expect(screen.queryByText("user-1@example.com")).toBeNull();
    expect(screen.queryByText("No accounts to show")).toBeNull();
    expect(countRegion()).toBeEmptyDOMElement();
    // The filters and the checkbox stay, and no filter carries a figure.
    expect(screen.getByLabelText("Filter users")).toBeInTheDocument();
    expect(screen.getByRole("checkbox", { name: "Include service accounts" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /All/ })).toHaveTextContent(/^All$/);
  });

  it("draws the loading state, and nothing of an earlier answer, while a Retry after such a Refresh is in flight", async () => {
    adminListUsers.mockResolvedValueOnce({
      ...result([user(1), user(2)]),
      total: 2500,
      next_cursor: "c1",
      degraded: ["identity: restricted_unverified"],
    });
    render(<Users />);
    await screen.findByText("user-1@example.com");
    adminListUsers.mockResolvedValueOnce(unread());
    fireEvent.click(screen.getByRole("button", { name: /Refresh/ }));
    const alert = await screen.findByRole("alert");
    let answer: (v: unknown) => void = () => {};
    adminListUsers.mockReturnValueOnce(new Promise((r) => (answer = r)));
    fireEvent.click(within(alert).getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(screen.queryByRole("alert")).toBeNull());
    expect(adminListUsers).toHaveBeenCalledTimes(3);
    // No account, count, notice or Load more of the earlier answer: the skeleton, marked busy.
    expect(screen.queryByText("user-1@example.com")).toBeNull();
    const table = screen.getByRole("table", { name: "Users" });
    expect(table).toHaveAttribute("aria-busy", "true");
    expect(within(table).getByRole("status", { name: "Loading users" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Load more accounts" })).toBeNull();
    expect(screen.queryByText("Part of this answer is missing:")).toBeNull();
    expect(countRegion()).toBeEmptyDOMElement();
    expect(screen.getByRole("button", { name: /All/ })).toHaveTextContent(/^All$/);
    expect(screen.getByRole("checkbox", { name: "Include service accounts" })).toBeInTheDocument();

    await act(async () => answer(result([user(3)])));
    expect(await screen.findByText("user-3@example.com")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /All/ })).toHaveTextContent("All1");
  });

  it("draws the service-accounts read that could not be read as the failed read, and Retry reads with them", async () => {
    adminListUsers.mockResolvedValueOnce(result([user(1), user(2)]));
    render(<Users />);
    await screen.findByText("user-1@example.com");
    adminListUsers.mockResolvedValueOnce(unread());
    fireEvent.click(screen.getByRole("checkbox", { name: "Include service accounts" }));
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("Couldn't load users");
    expect(screen.queryByText("user-1@example.com")).toBeNull();
    expect(countRegion()).toBeEmptyDOMElement();

    adminListUsers.mockResolvedValueOnce(result([user(3)]));
    fireEvent.click(within(alert).getByRole("button", { name: "Retry" }));
    expect(await screen.findByText("user-3@example.com")).toBeInTheDocument();
    expect(adminListUsers).toHaveBeenCalledTimes(3);
    expect(adminListUsers.mock.calls[2][0]).toMatchObject({ include_service_accounts: true });
  });

  it("adds nothing from a Load more that could not be read, says so, and sends its cursor again", async () => {
    adminListUsers
      .mockResolvedValueOnce({ ...result([user(1), user(2)]), total: 2500, next_cursor: "c1" })
      .mockResolvedValueOnce(unread())
      .mockResolvedValueOnce({ ...result([user(3)]), total: 2500, next_cursor: "c2" });
    render(
      <>
        <Users />
        <ToastViewport />
      </>,
    );
    await screen.findByText("user-1@example.com");
    fireEvent.click(screen.getByRole("button", { name: "Load more accounts" }));
    expect(
      await screen.findByText(
        "Loading more accounts failed: Loom couldn't check which namespaces you can read just now. Try again.",
      ),
    ).toBeInTheDocument();
    expect(bodyRows()).toHaveLength(2);
    expect(toolbar()).toHaveTextContent("the first 2 of 2,500 accounts");
    expect(screen.queryByText("Couldn't load users")).toBeNull();
    expect(document.body).not.toHaveTextContent("restricted_unread");

    fireEvent.click(screen.getByRole("button", { name: "Load more accounts" }));
    expect(await screen.findByText("user-3@example.com")).toBeInTheDocument();
    expect(adminListUsers.mock.calls[2][0]).toMatchObject({ cursor: "c1" });
    expect(bodyRows()).toHaveLength(3);
  });
});

describe("Users, an answer with part missing", () => {
  it("says so above the accounts, and lists a note once after Load more", async () => {
    adminListUsers
      .mockResolvedValueOnce({
        ...result([user(1), user(2)]),
        total: 3,
        next_cursor: "c1",
        degraded: ["identity: restricted_unverified", "example: part_left_out"],
      })
      // The next page carries the first note again.
      .mockResolvedValueOnce({
        ...result([user(3)]),
        total: 3,
        next_cursor: null,
        degraded: ["identity: restricted_unverified"],
      });
    render(<Users />);
    await screen.findByText("user-1@example.com");
    expect(notice()).toHaveTextContent("identity: restricted_unverified");
    expect(notice()).toHaveTextContent("example: part_left_out");
    expect(screen.queryByRole("alert")).toBeNull();
    // The notice is above the accounts.
    const table = screen.getByRole("table", { name: "Users" });
    expect(notice()?.compareDocumentPosition(table)).toBe(Node.DOCUMENT_POSITION_FOLLOWING);

    fireEvent.click(screen.getByRole("button", { name: "Load more accounts" }));
    expect(await screen.findByText("user-3@example.com")).toBeInTheDocument();
    // The note both pages carry is listed once, and the loaded page's other note stays.
    expect(within(notice() as HTMLElement).getAllByText("identity: restricted_unverified")).toHaveLength(1);
    expect(within(notice() as HTMLElement).getAllByText("example: part_left_out")).toHaveLength(1);
  });

  it("shows a later page's note after Load more", async () => {
    adminListUsers
      .mockResolvedValueOnce({ ...result([user(1), user(2)]), total: 3, next_cursor: "c1" })
      .mockResolvedValueOnce({
        ...result([user(3)]),
        total: 3,
        next_cursor: null,
        degraded: ["identity: restricted_unverified"],
      });
    render(<Users />);
    await screen.findByText("user-1@example.com");
    expect(screen.queryByText("Part of this answer is missing:")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Load more accounts" }));
    expect(await screen.findByText("user-3@example.com")).toBeInTheDocument();
    expect(notice()).toHaveTextContent("identity: restricted_unverified");
  });

  it("says so above the empty state when the answer lists no account", async () => {
    adminListUsers.mockResolvedValue({ ...result([]), degraded: ["identity: restricted_unverified"] });
    render(<Users />);
    const empty = await screen.findByText("No accounts to show");
    expect(notice()).toHaveTextContent("identity: restricted_unverified");
    expect(notice()?.compareDocumentPosition(empty)).toBe(Node.DOCUMENT_POSITION_FOLLOWING);
    expect(screen.queryByText("Couldn't load users")).toBeNull();
  });

  it("draws no notice beside a failed read", async () => {
    const noted = { ...result([user(1)]), degraded: ["identity: restricted_unverified"] };
    adminListUsers.mockResolvedValueOnce(noted);
    render(<Users />);
    await screen.findByText("user-1@example.com");
    expect(notice()).toHaveTextContent("identity: restricted_unverified");

    // A Refresh that could not be read.
    adminListUsers.mockResolvedValueOnce(unread());
    fireEvent.click(screen.getByRole("button", { name: /Refresh/ }));
    expect(await screen.findByRole("alert")).toHaveTextContent(UNREAD_LINE);
    expect(screen.queryByText("Part of this answer is missing:")).toBeNull();
    expect(document.body).not.toHaveTextContent("restricted_unverified");

    // The notice is back with the accounts, and leaves again for a Refresh that threw.
    adminListUsers.mockResolvedValueOnce(noted);
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    await screen.findByText("user-1@example.com");
    expect(notice()).toHaveTextContent("identity: restricted_unverified");
    adminListUsers.mockRejectedValueOnce(new ApiError({ status: 503, message: "down", requestId: "req-8" }));
    fireEvent.click(screen.getByRole("button", { name: /Refresh/ }));
    expect(await screen.findByRole("alert")).toHaveTextContent("Couldn't load users");
    expect(screen.queryByText("Part of this answer is missing:")).toBeNull();
  });
});

describe("Users paging while a read is in flight", () => {
  it("offers no page of the old accounts while the service-accounts read is in flight", async () => {
    adminListUsers.mockResolvedValueOnce(result(Array.from({ length: 120 }, (_, i) => user(i + 1))));
    render(<Users />);
    await screen.findByText("user-1@example.com");
    let answer: (v: unknown) => void = () => {};
    adminListUsers.mockReturnValueOnce(new Promise((r) => (answer = r)));
    fireEvent.click(screen.getByRole("checkbox", { name: "Include service accounts" }));
    await waitFor(() => expect(adminListUsers).toHaveBeenCalledTimes(2));
    // The accounts on screen were read without service accounts: no pager pages them.
    expect(screen.queryByRole("navigation", { name: "Users pages" })).toBeNull();
    await act(async () => answer(result(Array.from({ length: 130 }, (_, i) => user(i + 1)))));
    expect(await screen.findByText("user-1@example.com")).toBeInTheDocument();
    expect(screen.getByRole("navigation", { name: "Users pages" })).toHaveTextContent("1–50 of 130");
  });
});

// A read started by Refresh or Retry is dropped when a newer read overtakes it, so an answer
// for the set the page has left (service accounts in or out) never lands after the new one's.
describe("Users late answers", () => {
  it("drops a Refresh's answer that lands after the service-accounts toggle's", async () => {
    adminListUsers.mockResolvedValueOnce(result([user(1)]));
    render(<Users />);
    await screen.findByText("user-1@example.com");
    let late: (v: unknown) => void = () => {};
    adminListUsers.mockReturnValueOnce(new Promise((r) => (late = r)));
    fireEvent.click(screen.getByRole("button", { name: /Refresh/ }));
    adminListUsers.mockResolvedValueOnce(result([user(2)]));
    fireEvent.click(screen.getByRole("checkbox", { name: "Include service accounts" }));
    expect(await screen.findByText("user-2@example.com")).toBeInTheDocument();
    await act(async () => late(result([user(3)])));
    expect(screen.queryByText("user-3@example.com")).toBeNull();
    expect(screen.getByText("user-2@example.com")).toBeInTheDocument();
  });
});

describe("Users, the service-accounts toggle", () => {
  it("keeps the toolbar and draws neither the old rows nor their count until its read answers", async () => {
    adminListUsers.mockResolvedValueOnce(result([user(1), user(2)])).mockReturnValueOnce(new Promise(() => {}));
    render(<Users />);
    expect(await screen.findAllByRole("row")).not.toHaveLength(0);
    await waitFor(() => expect(bodyRows()).toHaveLength(2));
    fireEvent.click(screen.getByRole("checkbox", { name: "Include service accounts" }));
    await waitFor(() => expect(adminListUsers).toHaveBeenCalledTimes(2));
    expect(screen.getByRole("checkbox", { name: "Include service accounts" })).toBeInTheDocument();
    expect(screen.getByRole("group", { name: "Filters and count" })).not.toHaveTextContent(/of 2/);
    expect(screen.getByRole("table", { name: "Users" })).toHaveAttribute("aria-busy", "true");
  });

  it("tags a grant on a collection as a collection, by its title", async () => {
    const u = user(1);
    u.grants = [
      ...u.grants,
      { namespace: "col-r", role: "writer", is_owner: false, granted_at: null },
      { namespace: "col-hidden", role: "viewer", is_owner: false, granted_at: null },
    ];
    adminListUsers.mockResolvedValue(result([u]));
    render(<Users />);
    expect(await screen.findByText(/collection Research · writer/)).toBeInTheDocument();
    // One the viewer cannot read keeps its name, still tagged.
    expect(screen.getByText(/collection col-hidden · viewer/)).toBeInTheDocument();
    expect(screen.getByText(/team · viewer/)).toBeInTheDocument();
    // Titles repeat: the collection's place and address are in its tip.
    const tag = screen.getByText(/collection Research · writer/).closest('[role="note"]') as HTMLElement;
    tag.focus();
    expect(await screen.findByRole("tooltip")).toHaveTextContent("Library · col-r");
    // One the viewer cannot read: its place is unknown, so the tip claims none.
    tag.blur();
    const hidden = screen.getByText(/collection col-hidden · viewer/).closest('[role="note"]') as HTMLElement;
    hidden.focus();
    await waitFor(() => expect(screen.getByRole("tooltip")).toHaveTextContent(/^col-hidden$/));
  });

  it("names another person's own collection as a personal collection, never as the admin's My files", async () => {
    const u = user(1);
    u.grants = [...u.grants, { namespace: "col-me-bob", role: "admin", is_owner: true, granted_at: null }];
    adminListUsers.mockResolvedValue(result([u]));
    render(<Users />);
    expect(await screen.findByText(/^personal collection · admin · owner$/)).toBeInTheDocument();
    expect(screen.queryByText(/My files/)).toBeNull();
  });

  it("tells two of one person's collection grants that look alike apart by name", async () => {
    const u = user(1);
    u.grants = [
      ...u.grants,
      { namespace: "col-a", role: "viewer", is_owner: false, granted_at: null },
      { namespace: "col-b", role: "viewer", is_owner: false, granted_at: null },
    ];
    adminListUsers.mockResolvedValue(result([u]));
    invalidateShared();
    vi.mocked(listCollections).mockResolvedValueOnce({
      collections: [
        { namespace: "col-a", parent: "", personal: false, role: "admin", title: "Research" },
        { namespace: "col-b", parent: "", personal: false, role: "admin", title: "Research" },
      ],
      next_cursor: null,
    });
    render(<Users />);
    expect(await screen.findByText(/^collection Research \(col-a\) · viewer$/)).toBeInTheDocument();
    expect(screen.getByText(/^collection Research \(col-b\) · viewer$/)).toBeInTheDocument();
  });

  it("names a collection past the list's first page by the title the viewer's own row carries", async () => {
    const u = user(1);
    u.grants = [...u.grants, { namespace: "col-z", role: "viewer", is_owner: false, granted_at: null }];
    adminListUsers.mockResolvedValue(result([u]));
    useStore.setState({
      myNamespaces: [
        {
          namespace: "col-z",
          role: "admin",
          status: "active",
          visibility: "private",
          description: "",
          joined_at: null,
          is_new: false,
          kind: "collection",
          title: "Zeta",
        },
      ],
    });
    render(<Users />);
    expect(await screen.findByText(/^collection Zeta · viewer$/)).toBeInTheDocument();
  });

  it("names a personal collection by its address until the collection read says whose it is", async () => {
    const u = user(1);
    u.grants = [...u.grants, { namespace: "col-me-op", role: "admin", is_owner: true, granted_at: null }];
    adminListUsers.mockResolvedValue(result([u]));
    invalidateShared();
    vi.mocked(listCollections).mockReturnValueOnce(new Promise(() => {}));
    render(<Users />);
    // It could be the viewer's own (My files): neither "personal collection" nor a guess.
    expect(await screen.findByText(/^collection col-me-op · admin · owner$/)).toBeInTheDocument();
    expect(screen.queryByText(/personal collection/)).toBeNull();
  });

  it("keeps the collection tag on a shared collection whose title reads like a personal one", async () => {
    const u = user(1);
    u.grants = [...u.grants, { namespace: "col-p", role: "viewer", is_owner: false, granted_at: null }];
    adminListUsers.mockResolvedValue(result([u]));
    invalidateShared();
    vi.mocked(listCollections).mockResolvedValueOnce({
      collections: [{ namespace: "col-p", parent: "", personal: false, role: "admin", title: "personal collection" }],
      next_cursor: null,
    });
    render(<Users />);
    expect(await screen.findByText(/^collection personal collection · viewer$/)).toBeInTheDocument();
  });
});

describe("Users, org admins", () => {
  const admin = (i: number): AdminUserRow => ({ ...user(i), is_org_admin: true });
  const member = (i: number): AdminUserRow => ({ ...user(i), is_org_admin: false });

  it("marks an org admin with a badge", async () => {
    adminListUsers.mockResolvedValue(result([admin(1), member(2)]));
    render(<Users />);
    await screen.findByText("user-1@example.com");
    const [first, second] = bodyRows();
    expect(within(first).getByText("Org admin")).toBeInTheDocument();
    expect(within(second).queryByText("Org admin")).toBeNull();
  });

  // The confirm says what the role reaches; the list is read again once the server took it.
  it("makes an org admin after a confirm that says what the role does", async () => {
    adminListUsers.mockResolvedValue(result([member(1)]));
    confirmAction.mockResolvedValue(true);
    changeOrgAdmin.mockResolvedValue(undefined);
    render(<Users />);
    fireEvent.click(await screen.findByRole("button", { name: "Make org admin: user-1@example.com" }));
    await waitFor(() => expect(changeOrgAdmin).toHaveBeenCalledWith("acme", "user-1@example.com", true));
    const asked = confirmAction.mock.calls[0][0];
    expect(asked.title).toBe("Make user-1@example.com an org admin?");
    expect(asked.message).toContain("every standard namespace of acme");
    expect(asked.message).toContain("Restricted namespaces and repositories stay out of their reach");
    await waitFor(() => expect(adminListUsers).toHaveBeenCalledTimes(2));
  });

  it("removes an org admin after a danger confirm, and sends nothing when it is cancelled", async () => {
    adminListUsers.mockResolvedValue(result([admin(1)]));
    confirmAction.mockResolvedValueOnce(false).mockResolvedValueOnce(true);
    changeOrgAdmin.mockResolvedValue(undefined);
    render(<Users />);
    const remove = await screen.findByRole("button", { name: "Remove org admin: user-1@example.com" });
    fireEvent.click(remove);
    await waitFor(() => expect(confirmAction).toHaveBeenCalledTimes(1));
    expect(changeOrgAdmin).not.toHaveBeenCalled();
    fireEvent.click(remove);
    await waitFor(() => expect(changeOrgAdmin).toHaveBeenCalledWith("acme", "user-1@example.com", false));
    expect(confirmAction.mock.calls[1][0].danger).toBe(true);
  });

  it("offers the change to a platform admin of another org", async () => {
    useStore.setState({
      whoami: { authenticated: true, subject: "root@example.com", org: "root", roles: ["platform_admin"] },
    });
    adminListUsers.mockResolvedValue(result([member(1)]));
    render(<Users />);
    expect(await screen.findByRole("button", { name: "Make org admin: user-1@example.com" })).toBeInTheDocument();
  });

  // The server lets an org admin change only its own org's org admins.
  it("offers no change to an org admin of another org, nor where the server does not say or keeps none", async () => {
    useStore.setState({
      whoami: { authenticated: true, subject: "op@example.com", org: "other", roles: ["org_admin"] },
    });
    adminListUsers.mockResolvedValue(result([member(1)]));
    const { unmount } = render(<Users />);
    await screen.findByText("user-1@example.com");
    expect(screen.queryByRole("button", { name: /org admin:/ })).toBeNull();
    unmount();
    useStore.setState({
      whoami: { authenticated: true, subject: "op@example.com", org: "acme", roles: ["org_admin"] },
    });
    adminListUsers.mockResolvedValue(result([user(1), { ...user(2), is_org_admin: null }]));
    render(<Users />);
    await screen.findByText("user-1@example.com");
    expect(screen.queryByRole("button", { name: /org admin:/ })).toBeNull();
  });
});
