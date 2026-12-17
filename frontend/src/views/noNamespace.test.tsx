/** With no namespace picked (the header's "No namespace selected") the dashboard sends no op
 *  that requires one, since the server refuses a blank namespace: a view that reads only the
 *  picked namespace shows the no-namespace state, and a page that also reads the org keeps
 *  those reads while its namespace's parts say why they read nothing. */
import { Suspense } from "react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../test/rtl";

// The views load through the registry's loaders (App.tsx), so the mock keeps them.
vi.mock("./registry", async (importOriginal) => ({
  ...(await importOriginal<typeof import("./registry")>()),
  preloadView: vi.fn(),
}));
vi.mock("../lib/navigation", () => ({ goToSso: vi.fn(), reloadPage: vi.fn() }));

import App, { ViewSwitch } from "../App";
import { HeaderSearch } from "../components/HeaderSearch";
import { Header } from "../layout/Header";
import MoreSheet from "../layout/MobileMore";
import { NO_NAMESPACE_PICKED, resetNamespaceRoleCache } from "../lib/namespaceRole";
import { useNewDialogs } from "../lib/newDialogs";
import { invalidateShared } from "../lib/sharedReads";
import { generatedOpsText } from "../test/opNames";
import { type View, useStore } from "../lib/state";
import { Agents } from "./admin/Agents";
import { Audit } from "./admin/Audit";
import { Documents } from "./Documents";
import { Health } from "./admin/Health";
import { Spending } from "./admin/Spending";
import { Setup } from "./Setup";

const ANSWER = {
  rows: [],
  entries: [],
  results: [],
  formats: [],
  workers: {},
  total: 0,
  truncated: false,
  next_cursor: null,
};
/** Answers for the ops a test needs rows from; every other op gets `ANSWER`. */
let answers: Record<string, unknown> = {};

/** Every POST /v1/{op}, with its body. */
let posts: { op: string; body: Record<string, unknown> }[] = [];
/** The ops whose input requires `namespace`, from the SDK's generated table (empty in a
 *  frontend-only checkout, where only a blank or "-" one is caught). */
const requiresNamespace = new Set<string>();
beforeAll(async () => {
  const text = await generatedOpsText();
  if (text === null) return;
  const inputs = new Set<string>();
  for (const m of text.matchAll(/export interface (\w+) \{\n([\s\S]*?)\n\}/g))
    if (/^ {2}namespace: /m.test(m[2])) inputs.add(m[1]);
  for (const m of text.matchAll(/^ {2}"([a-z0-9_.]+)": \{ input: (\w+);/gm))
    if (inputs.has(m[2])) requiresNamespace.add(m[1]);
  // The table's shape changed if a read every memory page makes is not among them.
  expect(requiresNamespace.has("memory.get")).toBe(true);
});

/** The POSTs that name no namespace the server reads: a blank or "-" one, or none on an op
 *  that requires one. */
const blank = () =>
  posts.filter((p) => {
    const ns = p.body.namespace;
    if (typeof ns === "string") return ns.trim() === "" || ns.trim() === "-";
    return requiresNamespace.has(p.op);
  });

/** Lets the reads a mount, a tab or a debounced search starts reach fetch. */
const settle = () => act(() => new Promise((r) => setTimeout(r, 300)));

beforeEach(() => {
  posts = [];
  answers = {};
  resetNamespaceRoleCache();
  invalidateShared();
  useNewDialogs.setState({ memory: false, document: false });
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const path = String(input instanceof Request ? input.url : input).replace(/^https?:\/\/[^/]+/, "");
      const op = path.slice("/v1/".length).split("?")[0];
      if (init?.method === "POST" && path.startsWith("/v1/")) {
        posts.push({ op, body: JSON.parse(String(init.body ?? "{}")) as Record<string, unknown> });
      }
      return new Response(JSON.stringify(answers[op] ?? ANSWER), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    }),
  );
  // Wide enough for the header's New, which is in the More sheet below md.
  vi.stubGlobal("matchMedia", (query: string) => ({
    matches: /min-width/.test(query),
    addEventListener: () => undefined,
    removeEventListener: () => undefined,
  }));
  // An admin claim allows every namespace op, so only the missing namespace can hold a read back.
  useStore.setState({
    authed: true,
    whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"], namespaces: [] },
    identity: { org: "acme", namespace: "", agent: "loom-ui" },
    deniedNamespace: null,
    myNamespaces: [],
    reachedNamespaces: [],
  });
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  history.replaceState(null, "", "/");
});

function jwt(payload: Record<string, unknown>): string {
  const b64 = (s: string) => btoa(s).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
  return `${b64(JSON.stringify({ alg: "HS256" }))}.${b64(JSON.stringify(payload))}.sig`;
}

describe("a link into a memory with no namespace picked", () => {
  // A token that reaches only a repository index: the boot picks no namespace for it.
  const CODE_NS = "code-clickhouse";
  const codeOnly = { sub: "alice", org: "acme", namespaces: [CODE_NS], roles: ["VIEWER"] };
  beforeEach(() => {
    localStorage.clear();
    sessionStorage.clear();
    Element.prototype.scrollTo = vi.fn();
    useStore.setState({ authed: true, whoami: null, myNamespaces: null, identity: null, view: "setup" });
    localStorage.setItem("loom_token_v1", jwt(codeOnly));
    answers = {
      whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["VIEWER"], namespaces: [CODE_NS] },
      "namespace.list_mine": {
        rows: [
          {
            namespace: CODE_NS,
            role: "jwt",
            status: "active",
            visibility: "private",
            kind: "code",
            description: "",
            joined_at: null,
            is_new: false,
          },
        ],
      },
    };
  });

  for (const link of ["/memories?memory=api%2Frate-limit", "/?memory=api%2Frate-limit"]) {
    it(`${link} reads no memory with a blank namespace`, async () => {
      history.replaceState(null, "", link);
      render(<App />);
      await screen.findByText("No namespace selected", { exact: true }, { timeout: 5000 });
      await settle();
      expect(useStore.getState().identity?.namespace).toBe("");
      expect(posts.filter((p) => p.op === "memory.get")).toEqual([]);
      expect(blank()).toEqual([]);
    });
  }
});

describe("with no namespace picked", () => {
  const onlyNamespace: View[] = ["skills", "graph", "admin:review_queue", "admin:policies", "admin:suites"];
  for (const view of onlyNamespace) {
    it(`${view} shows the no-namespace state and sends nothing`, async () => {
      useStore.setState({ view });
      render(
        <Suspense fallback={null}>
          <ViewSwitch view={view} />
        </Suspense>,
      );
      expect(await screen.findByRole("heading", { name: "No namespace to read" })).toBeInTheDocument();
      await settle();
      expect(posts).toEqual([]);
    });
  }

  it("Guardrails keeps an org admin's model-call switch and org rules, and lists no patterns", async () => {
    useStore.setState({
      view: "admin:guardrails",
      whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["org_admin"], namespaces: [] },
    });
    answers = {
      "org.model_calls": { enabled: true, reason: "", updated_by: "", updated_at: null, locked: false, locked_by: "" },
      "extraction_policy.get": { policy: "", updated_by: "", updated_at: null },
    };
    render(
      <Suspense fallback={null}>
        <ViewSwitch view="admin:guardrails" />
      </Suspense>,
    );
    expect(await screen.findByRole("switch", { name: "Model calls" })).toBeInTheDocument();
    // The org's rules stay; the namespace's need a namespace.
    expect(await screen.findAllByLabelText(/^Rules for/)).toHaveLength(1);
    expect(screen.getByLabelText("Rules for the org")).toBeInTheDocument();
    expect(screen.getByText(NO_NAMESPACE_PICKED)).toBeInTheDocument();
    await settle();
    // The org's rules name no namespace by design: `namespace` is ignored for scope `org`.
    expect(blank().filter((p) => !(p.op === "extraction_policy.get" && p.body.scope === "org"))).toEqual([]);
    expect(posts.some((p) => p.op === "org.model_calls")).toBe(true);
  });

  it("Health reads no namespace's consolidations or health, and its namespace and repairs sections say why", async () => {
    const user = userEvent.setup();
    render(<Health />);
    // An admin claim opens on Is it good, where the namespace's section is.
    const section = await screen.findByRole("region", { name: "This namespace's memory" });
    expect(within(section).getByText(NO_NAMESPACE_PICKED)).toBeInTheDocument();
    // The repairs say it above their controls and on each unavailable one.
    await user.click(screen.getByRole("tab", { name: "Is it working" }));
    await user.click(screen.getByRole("button", { name: "Repairs" }));
    expect((await screen.findAllByText(NO_NAMESPACE_PICKED)).length).toBeGreaterThan(0);
    await settle();
    expect(blank()).toEqual([]);
  });

  it("Health's operation mix is the org's, with no namespace scope to pick", async () => {
    useStore.setState({
      whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["org_admin"], namespaces: [] },
    });
    answers = {
      "ops.health": {
        checks: [
          {
            name: "op_mix",
            status: "ok",
            detail: "ok",
            repair: "",
            data: { counts: { read: 1 }, window_days: 7, agents: 1 },
          },
        ],
      },
    };
    const user = userEvent.setup();
    render(<Health />);
    await user.click(await screen.findByRole("tab", { name: "Is it good" }));
    expect(await screen.findByText("org · acme")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "This namespace" })).toBeNull();
    await settle();
    // The org's mix: the read names no namespace.
    expect(posts.filter((p) => p.op === "ops.health" && "namespace" in p.body)).toEqual([]);
  });

  it("Health's projection failures are the org's, and say so: the list and Retry name no namespace", async () => {
    useStore.setState({
      whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["org_admin"], namespaces: [] },
    });
    const failure = {
      failure_id: "f1",
      namespace: "team",
      projection: "memory_chunks",
      source_operation: "memory.set",
      memory_keys: ["a/b"],
      error_type: "Timeout",
      error_message: "timed out",
      created_at: null,
    };
    answers = { "ops.projection_failures.list": { rows: [failure] } };
    const user = userEvent.setup();
    // An org admin opens on Is it working, where the projection failures are.
    render(<Health />);
    // The org is the scope: badged, each row's namespace named, and Retry says how far it reaches.
    const table = await screen.findByRole("table", { name: "Projection failures" });
    expect(screen.getByText("organization")).toBeInTheDocument();
    expect(within(table).getAllByText("Namespace").length).toBeGreaterThan(0);
    expect(within(table).getAllByText("team").length).toBeGreaterThan(0);
    await user.click(screen.getByRole("button", { name: "Retry failures across the org" }));
    await settle();
    const ops = posts.filter((p) => p.op.startsWith("ops.projection_failures."));
    expect(ops.map((p) => p.op)).toEqual(
      expect.arrayContaining(["ops.projection_failures.list", "ops.projection_failures.retry"]),
    );
    expect(ops.filter((p) => "namespace" in p.body)).toEqual([]);
  });

  it("Usage keeps the org's spend and reads no namespace's usage or coding agents", async () => {
    answers = {
      "cost.budget_status": { spent_24h_usd: 1.5, namespaces_with_spend: 2, cap_source: "uncapped" },
      "cost.agent_summary": { rows: [], total_turns: 0, total_sessions: 0, total_cost_usd: 0, unpriced_turns: 0 },
    };
    render(<Spending />);
    expect(await screen.findByText("Org-wide 24h spend")).toBeInTheDocument();
    expect(screen.getByText(NO_NAMESPACE_PICKED)).toBeInTheDocument();
    await settle();
    expect(screen.queryByText("Coding agents")).toBeNull();
    expect(screen.queryByText("No operations recorded")).toBeNull();
    expect(posts.filter((p) => p.op === "cost.summary" || p.op === "cost.agent_summary")).toEqual([]);
    expect(blank()).toEqual([]);
  });

  it("Usage badges an org admin's usage as the org's, and its empty state names the org", async () => {
    useStore.setState({
      whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["org_admin"], namespaces: [] },
    });
    answers = { "cost.summary": { rows: [] } };
    render(<Spending />);
    expect(await screen.findByText(/^No API calls against the org in the last 7 days\./)).toBeInTheDocument();
    expect(screen.getByText("organization")).toHaveTextContent("organization acme");
    expect(screen.queryByText(NO_NAMESPACE_PICKED)).toBeNull();
  });

  it("Health's projection failures say an empty org has none waiting", async () => {
    useStore.setState({
      whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["org_admin"], namespaces: [] },
    });
    answers = { "ops.projection_failures.list": { rows: [] } };
    render(<Health />);
    expect(await screen.findByText("No write in the org is waiting on a projection.")).toBeInTheDocument();
    expect(screen.getByText("organization")).toHaveTextContent("organization acme");
  });

  it("Usage reads an org admin's usage by namespace across the org, the one breakdown it offers", async () => {
    useStore.setState({
      whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["org_admin"], namespaces: [] },
    });
    const row = { day: "2000-01-01", namespace: "team", operation: "", ops: 3, errors: 0, tokens: 10 };
    answers = {
      "cost.summary": { rows: [{ ...row, embed_tokens: 0, cost_usd: 0.5, latency_p95_ms: 1 }] },
      "cost.agent_summary": { rows: [], total_turns: 0, total_sessions: 0, total_cost_usd: 0, unpriced_turns: 0 },
    };
    render(<Spending />);
    fireEvent.click(await screen.findByRole("button", { name: "Break down by" }));
    await waitFor(() => expect(document.querySelector("[cui-select-item]")).not.toBeNull());
    const offered = [...document.querySelectorAll("[cui-select-item]")].map((o) => o.getAttribute("data-value"));
    expect(offered).toEqual(["namespace"]);
    const summary = posts.filter((p) => p.op === "cost.summary");
    expect(summary).toHaveLength(1);
    expect(summary[0].body).not.toHaveProperty("namespace");
    expect(summary[0].body.group_by).toEqual(["day", "namespace"]);
    expect(blank()).toEqual([]);
  });

  it("the Audit log's Erasures offer no namespace to erase or export, and say why", async () => {
    const user = userEvent.setup();
    render(<Audit />);
    await user.click(await screen.findByRole("tab", { name: /Erasures/ }));
    for (const name of ["Export data", "Erase data"]) {
      const button = await screen.findByRole("button", { name });
      expect(button).toHaveAttribute("aria-disabled", "true");
      expect(button).toHaveAccessibleDescription(NO_NAMESPACE_PICKED);
    }
  });

  it("the Audit log's Exposure tab reads nothing and says why", async () => {
    const user = userEvent.setup();
    render(<Audit />);
    await user.click(await screen.findByRole("tab", { name: /Exposure/ }));
    expect(await screen.findByText(NO_NAMESPACE_PICKED)).toBeInTheDocument();
    await settle();
    expect(blank()).toEqual([]);
  });

  it("Settings has no Memory tab, and a link to it reads nothing and says why", async () => {
    history.replaceState(null, "", "/settings?tab=memory");
    render(<Setup />);
    expect(await screen.findByText(NO_NAMESPACE_PICKED)).toBeInTheDocument();
    expect(screen.queryByRole("tab", { name: /Memory/ })).toBeNull();
    await settle();
    expect(blank()).toEqual([]);
  });

  it("the Library opens the person's own files and reads nothing with a blank namespace", async () => {
    const personal = { namespace: "col-alice", parent: "", personal: true, role: "admin", title: "", description: "" };
    answers = { "collection.list": { collections: [personal], next_cursor: null } };
    render(<Documents />);
    await settle();
    // It opens the person's own files, and reads there.
    expect(posts.some((p) => p.op === "knowledge.list" && p.body.namespace === "col-alice")).toBe(true);
    expect(blank()).toEqual([]);
  });

  it("the header search lists and searches nothing", async () => {
    const user = userEvent.setup();
    render(<HeaderSearch />);
    await user.click(screen.getByRole("combobox", { name: "Search Loom" }));
    await settle();
    await user.type(screen.getByRole("combobox", { name: "Search Loom" }), "coffee");
    await settle();
    expect(blank()).toEqual([]);
  });

  it("the header's New is unavailable and says why, so neither dialog opens", async () => {
    const user = userEvent.setup();
    render(<Header />);
    const isNew = { name: "New" };
    // Each of New's items, where New opens; a dialog that opens is closed for the next.
    const opened: string[] = [];
    for (const [item, dialog] of [
      ["Memory", "memory"],
      ["Document", "document"],
    ] as const) {
      await user.click(await screen.findByRole("button", isNew));
      const entry = screen.queryByRole("menuitem", { name: item });
      if (entry) await user.click(entry);
      await settle();
      if (useNewDialogs.getState()[dialog]) opened.push(dialog);
      act(() => useNewDialogs.setState({ memory: false, document: false }));
    }
    expect(opened).toEqual([]);
    expect(screen.getByRole("button", isNew)).toHaveAttribute("aria-disabled", "true");
    expect(screen.getByRole("button", isNew)).toHaveAccessibleDescription(NO_NAMESPACE_PICKED);
    expect(blank()).toEqual([]);
  });

  it("a New dialog left open when the namespace empties closes, and saves nothing blank", async () => {
    // The phone's More sheet opens the same dialogs, which the header mounts.
    render(<Header />);
    for (const which of ["memory", "document"] as const) {
      act(() => useStore.setState({ identity: { org: "acme", namespace: "team", agent: "loom-ui" } }));
      act(() => useNewDialogs.setState({ [which]: true }));
      expect(await screen.findByRole("dialog")).toBeInTheDocument();
      // A Back to the address with no namespace picked.
      act(() => useStore.setState({ identity: { org: "acme", namespace: "", agent: "loom-ui" } }));
      await settle();
      expect(screen.queryByRole("dialog")).toBeNull();
      expect(useNewDialogs.getState()[which]).toBe(false);
    }
    expect(blank()).toEqual([]);
  });

  it("the phone's New is unavailable and says why, so neither dialog opens", async () => {
    const user = userEvent.setup();
    render(<MoreSheet onClose={() => undefined} />);
    const group = await screen.findByRole("region", { name: "New" });
    for (const name of ["New memory", "New document"]) {
      const button = within(group).getByRole("button", { name });
      expect(button).toHaveAttribute("aria-disabled", "true");
      expect(button).toHaveAccessibleDescription(NO_NAMESPACE_PICKED);
      await user.click(button);
    }
    expect(useNewDialogs.getState()).toMatchObject({ memory: false, document: false });
  });

  it("Agents' Forget is unavailable and says why, and clears nothing", async () => {
    answers = {
      "agents.connected": {
        window_hours: 24,
        rows: [
          {
            agent: "claude-code",
            ops: 3,
            namespaces_touched: 1,
            primary_namespace: "team",
            cost_usd: 0,
            last_seen: "",
          },
        ],
      },
    };
    const user = userEvent.setup();
    render(<Agents />);
    await user.click(await screen.findByRole("button", { name: "Actions for claude-code" }));
    const forget = await screen.findByRole("menuitem", { name: /Forget its memories/ });
    await user.click(forget);
    const dialog = screen.queryByRole("dialog", { name: "Forget memories" });
    if (dialog) {
      await user.type(within(dialog).getByLabelText("Type claude-code to confirm"), "claude-code");
      await user.click(within(dialog).getByRole("button", { name: "Forget memories" }));
    }
    await settle();
    expect(forget).toHaveAttribute("aria-disabled", "true");
    expect(forget).toHaveAccessibleDescription(NO_NAMESPACE_PICKED);
    expect(blank()).toEqual([]);
  });
});
