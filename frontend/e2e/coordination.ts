import type { Page } from "@playwright/test";
import { isRecord, NAMESPACE } from "./fixtures";

// The run-coordination answers the dashboard reads, played over `installApi`: call
// `installCoordination` after it. Playwright runs the most recently registered matching
// route first, so these answer before the generic switch without editing it.

export interface CoordinationScenario {
  /** `run.get` by run id: what each answer carries over a found run (a `run` row of its
   *  own included). An id not named answers `found: false`, as for a run that is not there. */
  runDetails?: Record<string, Record<string, unknown>>;
  /** The question tasks (`questionTask`) of each namespace's question inboxes. `task.list`,
   *  `task.get`, `task.counts`, `inbox.list`, `question.answer` and `task.cancel` answer from
   *  them, as the server does: a list applies `statuses`, `newest_first`, `for_me` and
   *  `limit`; an answer or a dismissal closes the question. Another inbox's call falls back to
   *  `installApi`. Mutable: a test may push a question after the page loaded. */
  questions?: QuestionSeed[];
  /** `decision.precedents`' answer. */
  precedents?: Record<string, unknown>[];
  /** `task.counts`' per-inbox rows for the selected namespace, beside the questions. */
  taskCounts?: Record<string, unknown>[];
  /** The viewer's actor, which `for_me` and `task.counts` match `addressed_to` against. */
  viewer?: string;
  /** The runs `run.active` holds (ActiveRun rows, `activeRunSeeds`). A call keeps those its
   *  `mine`, `states`, `actors`, `clients`, `repos`, `task_id` and `pr_number` match, and a
   *  closed one only with `closed_within_seconds`, as the server does. With `questions`, a
   *  run's `open_questions` and `oldest_question` are those of its questions still open
   *  (`q_run_id`), so an answer clears them from the next read. */
  activeRuns?: Record<string, unknown>[];
  /** What else `run.active` answers: `repos_read`, `presence_scope`, `truncated`. */
  activeAnswer?: Record<string, unknown>;
  /** The merged PRs `code.catch_up` reads (`catchUpPr` rows), and the most one answer lists
   *  (default: the request's `limit`). An answer lists those merged after its start and up
   *  to its `until`, oldest first, grouped by `module`; `remember: true` keeps the newest
   *  listed as the caller's position on the scope, which `since: "last"` starts after. */
  catchUp?: { prs: Record<string, unknown>[]; page?: number };
  /** `code.review_brief` by PR number: its merged brief and its open one, each over a missing
   *  answer. A number or a state not named answers `source: "missing"`. */
  briefs?: Record<number, { merged?: Record<string, unknown>; open?: Record<string, unknown> }>;
  /** `code.why`'s answer; default: an `unknown` verdict with no cause. */
  why?: Record<string, unknown>;
  /** PR history on the deployment, as `code.catch_up`'s coverage and `code.coverage` say it.
   *  Default: on. */
  prHistoryEnabled?: boolean;
}

export interface QuestionSeed {
  namespace: string;
  task: Record<string, unknown>;
}

/** The request bodies each op was sent, by op name, for assertions. */
export type CoordinationCalls = Record<string, Record<string, unknown>[]>;

/** The run.get answer that holds no run (RunGetOutput in server/tasks/api/models_run.py). */
const NO_RUN = {
  found: false,
  run: null,
  recalled: -1,
  recalled_keys: [],
  observations: 0,
  turns: 0,
  unpriced_turns: 0,
  cost_usd: 0,
  elapsed_seconds: 0,
  over_budget: [],
};

export async function installCoordination(page: Page, scenario: CoordinationScenario): Promise<CoordinationCalls> {
  const calls: CoordinationCalls = {};
  const record = (op: string, body: Record<string, unknown>) => {
    (calls[op] ??= []).push(body);
  };
  const bodyOf = (raw: unknown): Record<string, unknown> => (isRecord(raw) ? raw : {});
  const { runDetails, questions, activeRuns } = scenario;
  if (questions) await routeQuestions(page, scenario, questions, record);
  // A run's open questions as the server counts them: those it asked that wait on a person,
  // the oldest named.
  const withOpenQuestions = (r: Record<string, unknown>): Record<string, unknown> => {
    if (!questions) return r;
    const open = questions
      .map((q) => q.task)
      .filter((t) => t.q_run_id === r.run_id && t.status === "blocked")
      .sort((a, b) => String(a.created_at).localeCompare(String(b.created_at)));
    const oldest = open[0];
    return {
      ...r,
      open_questions: open.length,
      oldest_question: oldest
        ? { question_id: oldest.task_id, inbox: oldest.inbox, namespace: oldest.namespace }
        : null,
    };
  };
  if (activeRuns) {
    await page.route("**/v1/run.active", async (route) => {
      const body = bodyOf(route.request().postDataJSON());
      record("run.active", body);
      const list = (key: string) => (Array.isArray(body[key]) ? (body[key] as unknown[]).map(String) : null);
      const [states, actors, clients, repos] = ["states", "actors", "clients", "repos"].map(list);
      const runs = activeRuns
        .map(withOpenQuestions)
        .filter(
          (r) =>
            (!body.mine || r.own === true) &&
            (!states || states.includes(String(r.state))) &&
            (!actors || actors.some((a) => a.toLowerCase() === String(r.actor).toLowerCase())) &&
            (!clients || clients.includes(String(r.client))) &&
            (!repos || repos.includes(String(r.repo_id)) || repos.includes(String(r.repo))) &&
            (!body.task_id || r.task_id === body.task_id) &&
            (!body.pr_number || (Array.isArray(r.pr_numbers) && r.pr_numbers.includes(body.pr_number))) &&
            (!r.closed_at || Number(body.closed_within_seconds ?? 0) > 0),
        );
      await route.fulfill({
        json: {
          runs,
          truncated: false,
          namespaces_read: Array.isArray(body.namespaces) ? body.namespaces : [body.namespace],
          repos_read: [],
          presence_scope: "maintainers",
          generated_at: new Date().toISOString(),
          ...scenario.activeAnswer,
        },
      });
    });
  }
  if (scenario.catchUp || scenario.briefs || scenario.why) await routeCodeHistory(page, scenario, record);
  if (runDetails) {
    await page.route("**/v1/run.get", async (route) => {
      const body = bodyOf(route.request().postDataJSON());
      record("run.get", body);
      const extras = runDetails[String(body.run_id ?? "")];
      await route.fulfill({ json: extras ? { ...NO_RUN, found: true, recalled: 0, ...extras } : NO_RUN });
    });
  }
  return calls;
}

/** A merged PR `code.catch_up` lists (CatchUpPR), under `module`. */
export function catchUpPr(
  prNumber: number,
  module: string,
  mergedAt: string,
  extra: Record<string, unknown> = {},
): Record<string, unknown> {
  return {
    pr_number: prNumber,
    module,
    title: `Change ${prNumber}`,
    author: "maya",
    merged_at: mergedAt,
    url: "",
    headline: "",
    brief_stored: true,
    callers_changed: [],
    runs: [],
    decisions: [],
    checks: { passed: 0, failed: 0, names: [] },
    ...extra,
  };
}

/** The review brief answer that holds no brief (ReviewBriefOutput's missing shape). */
function missingBrief(prNumber: number): Record<string, unknown> {
  return {
    verdict: "missing",
    verdict_causes: [],
    pr_number: prNumber,
    merge_sha: "",
    source: "missing",
    sections: {},
    runs: [],
    ignored_args: [],
  };
}

const DAY_MS = 24 * 3600 * 1000;

/** `code.catch_up`, `code.review_brief`, `code.why` and `code.coverage` over the scenario. */
async function routeCodeHistory(
  page: Page,
  scenario: CoordinationScenario,
  record: (op: string, body: Record<string, unknown>) => void,
): Promise<void> {
  const on = scenario.prHistoryEnabled !== false;
  // The caller's position on each scope: the newest PR a mark listed.
  const receipts = new Map<string, string>();
  const bodyOf = (raw: unknown): Record<string, unknown> => (isRecord(raw) ? raw : {});
  await page.route("**/v1/code.catch_up", async (route) => {
    const body = bodyOf(route.request().postDataJSON());
    record("code.catch_up", body);
    const scope = ["prefix", "path", "symbol"].map((k) => `${k}:${String(body[k] ?? "")}`).join("\n");
    const since = String(body.since ?? "last");
    const now = new Date().toISOString();
    const receipt = receipts.get(scope);
    const [resolved, sinceAt] =
      since === "last"
        ? receipt
          ? ["receipt", receipt]
          : ["default", new Date(Date.now() - 30 * DAY_MS).toISOString()]
        : /^\d{4}-\d{2}-\d{2}$/.test(since)
          ? ["date", `${since}T00:00:00.000Z`]
          : ["date", since];
    const until = String(body.until ?? "") || now;
    const matched = on
      ? (scenario.catchUp?.prs ?? [])
          .filter((p) => String(p.merged_at) > sinceAt && String(p.merged_at) <= until)
          .filter((p) => String(p.module).startsWith(String(body.prefix ?? "")))
          .sort((a, b) => String(a.merged_at).localeCompare(String(b.merged_at)))
      : [];
    const limit = scenario.catchUp?.page ?? Number(body.limit ?? 100);
    const listed = matched.slice(0, limit);
    const groups: { module: string; prs: Record<string, unknown>[] }[] = [];
    for (const p of listed) {
      const { module, ...pr } = p;
      const group = groups.find((g) => g.module === module);
      if (group) group.prs.push(pr);
      else groups.push({ module: String(module), prs: [pr] });
    }
    const newest = listed.at(-1);
    const remember = body.remember === true;
    if (remember && newest) receipts.set(scope, String(newest.merged_at));
    await route.fulfill({
      json: {
        since_resolved: resolved,
        since_at: sinceAt,
        until_at: until,
        coverage: { pr_history: on ? "on" : "off", indexed: true, pr_history_from: "", receipts: "on" },
        groups,
        truncated: matched.length > listed.length,
        next_since: matched.length > listed.length && newest ? String(newest.merged_at) : "",
        remembered: remember && newest !== undefined,
        remember_cause: !remember ? "not_requested" : newest ? "" : "nothing_returned",
      },
    });
  });
  await page.route("**/v1/code.review_brief", async (route) => {
    const body = bodyOf(route.request().postDataJSON());
    record("code.review_brief", body);
    const n = Number(body.pr_number ?? 0);
    const seeded = scenario.briefs?.[n]?.[body.open ? "open" : "merged"];
    await route.fulfill({ json: { ...missingBrief(n), ...seeded } });
  });
  await page.route("**/v1/code.why", async (route) => {
    record("code.why", bodyOf(route.request().postDataJSON()));
    await route.fulfill({
      json: { verdict: "unknown", causes: [], prs: [], runs: [], related_decisions: [], mapped: {}, ...scenario.why },
    });
  });
  await page.route("**/v1/code.coverage", async (route) => {
    const body = bodyOf(route.request().postDataJSON());
    await route.fulfill({
      json: {
        org: String(body.org ?? "dev"),
        namespace: String(body.namespace ?? ""),
        as_of_commit: "",
        languages: [],
        tiers: [],
        pr_history_from: "",
        pr_history_to: "",
        pr_history_last_fetch_at: "",
        pr_history_enabled: on,
        context_packs_last_at: "",
        summaries_last_at: "",
      },
    });
  });
}

const isQuestionInbox = (inbox: unknown) => typeof inbox === "string" && inbox.startsWith("questions-");

/** A question task (TaskRow of kind `question`) with its brief, open unless `extra` says. */
export function questionTask(
  id: string,
  inbox: string,
  createdAt: string,
  extra: Record<string, unknown> = {},
  brief: Record<string, unknown> = {},
): Record<string, unknown> {
  return {
    task_id: id,
    org: "dev",
    namespace: inbox.replace(/^questions-/, ""),
    inbox,
    kind: "question",
    priority: 2,
    status: "blocked",
    reason: "",
    blocked_on: "human",
    not_before: null,
    resume_at: null,
    deadline: null,
    defer_count: 0,
    title: `Question ${id}`,
    from_agent: "importer",
    from_subject: "sa:importer",
    owner: "",
    lease_until: null,
    parent_task_id: null,
    disclosure: "internal",
    created_at: createdAt,
    updated_at: createdAt,
    version: 1,
    origin: "",
    attempt: 0,
    fence: 0,
    last_actor: "",
    outcome: {},
    q_addressed_to: String(brief.addressed_to ?? ""),
    q_run_id: "",
    q_run_namespace: "",
    brief: {
      v: 1,
      question: `Which retry policy should ${id} use?`,
      context: "",
      options: [
        { id: "a", label: "Three tries", why: "Fails fast" },
        { id: "b", label: "Five tries", why: "Rides out a slow replica" },
      ],
      recommended: "a",
      recommended_reason: "The replica recovers within a minute.",
      links: { files: [], pr_number: 0, urls: [] },
      run_id: "",
      run_namespace: "",
      addressed_to: "",
      asked_via: "mcp",
      ...brief,
    },
    ...extra,
  };
}

/** A question inbox, registered by the namespace's first question. */
function questionInbox(inbox: string, namespace: string): Record<string, unknown> {
  return {
    org: "dev",
    inbox,
    owner_agent: "loom",
    owner_namespace: namespace,
    description: "",
    posters: [],
    accept_disclosure: ["internal"],
    default_lease_seconds: 1800,
    max_attempts: 3,
    max_defers: 5,
    triage_escalate_after_seconds: 14400,
    webhook_url: "",
    created_by: "",
    created_at: "2026-01-01T00:00:00Z",
    updated_at: "2026-01-01T00:00:00Z",
    version: 1,
  };
}

/** The routes a question inbox answers from `questions` (CoordinationScenario.questions). */
async function routeQuestions(
  page: Page,
  scenario: CoordinationScenario,
  questions: QuestionSeed[],
  record: (op: string, body: Record<string, unknown>) => void,
): Promise<void> {
  const viewer = scenario.viewer ?? "human:e2e@example.com";
  const bodyOf = (raw: unknown): Record<string, unknown> => (isRecord(raw) ? raw : {});
  const forViewer = (t: Record<string, unknown>) => {
    const to = String(t.q_addressed_to ?? "");
    return to === "" || to === viewer;
  };
  const inNamespace = (ns: unknown) => questions.filter((q) => q.namespace === ns).map((q) => q.task);
  const byId = (id: unknown) => questions.find((q) => q.task.task_id === id)?.task;
  const close = (t: Record<string, unknown>, extra: Record<string, unknown>) => Object.assign(t, extra);

  await page.route("**/v1/task.list", async (route) => {
    const body = bodyOf(route.request().postDataJSON());
    if (!isQuestionInbox(body.inbox)) return route.fallback();
    record("task.list", body);
    const statuses = Array.isArray(body.statuses) ? body.statuses.map(String) : [];
    let rows = inNamespace(body.namespace).filter((t) => t.inbox === body.inbox);
    if (statuses.length > 0) rows = rows.filter((t) => statuses.includes(String(t.status)));
    if (body.for_me === true) rows = rows.filter(forViewer);
    rows = [...rows].sort((a, b) =>
      body.newest_first === true
        ? String(b.created_at).localeCompare(String(a.created_at))
        : String(a.created_at).localeCompare(String(b.created_at)),
    );
    const limit = Number(body.limit ?? 200);
    await route.fulfill({ json: { tasks: rows.slice(0, limit), truncated: rows.length > limit } });
  });
  // A namespace with questions holds its question inboxes alone.
  await page.route("**/v1/inbox.list", async (route) => {
    const body = bodyOf(route.request().postDataJSON());
    const names = [...new Set(inNamespace(body.namespace).map((t) => String(t.inbox)))];
    if (names.length === 0) return route.fallback();
    await route.fulfill({ json: { inboxes: names.map((inbox) => questionInbox(inbox, String(body.namespace))) } });
  });
  await page.route("**/v1/task.counts", async (route) => {
    const body = bodyOf(route.request().postDataJSON());
    record("task.counts", body);
    const base = { counts: body.namespace === NAMESPACE ? (scenario.taskCounts ?? []) : [] };
    const asked = Array.isArray(body.question_namespaces) ? body.question_namespaces.map(String) : [];
    const rows: Record<string, unknown>[] = [];
    for (const ns of asked)
      for (const t of inNamespace(ns).filter((q) => q.status === "blocked")) {
        const forMe = forViewer(t);
        const row = rows.find((r) => r.namespace === ns && r.inbox === t.inbox && r.for_me === forMe);
        if (row) {
          row.n = Number(row.n) + 1;
          if (String(t.created_at) < String(row.oldest)) row.oldest = t.created_at;
        } else rows.push({ namespace: ns, inbox: t.inbox, for_me: forMe, n: 1, oldest: t.created_at });
      }
    await route.fulfill({ json: { ...base, questions: rows, question_namespaces_read: asked } });
  });
  await page.route("**/v1/task.get", async (route) => {
    const body = bodyOf(route.request().postDataJSON());
    const t = byId(body.task_id);
    if (!t) return route.fallback();
    record("task.get", body);
    await route.fulfill({ json: { found: true, task: t } });
  });
  await page.route("**/v1/task.history", async (route) => {
    const body = bodyOf(route.request().postDataJSON());
    if (!byId(body.task_id)) return route.fallback();
    await route.fulfill({ json: { found: true, events: [] } });
  });
  await page.route("**/v1/question.answer", async (route) => {
    const body = bodyOf(route.request().postDataJSON());
    record("question.answer", body);
    const t = byId(body.question_id);
    if (!t) return route.fulfill({ status: 404, json: { detail: { code: "RESOURCE_NOT_FOUND", message: "" } } });
    const brief = bodyOf(t.brief);
    const choice = body.choice === "recommended" ? String(brief.recommended) : String(body.choice);
    const options = Array.isArray(brief.options) ? brief.options.filter(isRecord) : [];
    const label = String(options.find((o) => o.id === choice)?.label ?? "Other");
    close(t, { status: "done", outcome: { choice, answered_via: "dashboard" } });
    await route.fulfill({
      json: {
        question_id: t.task_id,
        status: "answered",
        answer: { choice, label, text: "", note: "", answered_by: viewer, answered_via: "dashboard" },
        next: "",
      },
    });
  });
  await page.route("**/v1/task.cancel", async (route) => {
    const body = bodyOf(route.request().postDataJSON());
    const t = byId(body.task_id);
    if (!t) return route.fallback();
    record("task.cancel", body);
    close(t, { status: "cancelled", reason: String(body.reason ?? "") });
    await route.fulfill({ json: { task: t, seq: 2 } });
  });
  await page.route("**/v1/decision.precedents", async (route) => {
    record("decision.precedents", bodyOf(route.request().postDataJSON()));
    await route.fulfill({ json: { precedents: scenario.precedents ?? [] } });
  });
  await page.route("**/v1/decision.chain", async (route) => {
    await route.fulfill({ json: { seed_decision: null, chain: [] } });
  });
}

/** A closed run (RunRow) with every field the replay reads. */
function runRow(runId: string, now: number): Record<string, unknown> {
  const at = (minutesAgo: number) => new Date(now - minutesAgo * 60_000).toISOString();
  return {
    run_id: runId,
    agent: "claude-code",
    user_id: "-",
    session_id: "s-detail",
    goal: "Rename Invoice.total to amount",
    user_request: "",
    expected_outcome: "",
    environment: "claude-code",
    model: "claude-sonnet-5",
    consumer: "",
    status: "completed",
    started_at: at(90),
    completed_at: at(5),
    duration_ms: 85 * 60_000,
    final_response: "",
    confidence: 0,
    memories_used: [],
    memories_written: [],
    metadata: {},
    budget_usd: 0,
    budget_seconds: 0,
    grade: "",
    grade_source: "",
    grade_reason: "",
    graded_at: "",
    namespace: NAMESPACE,
  };
}

/** The run detail of one closed coding run: a summary, two checks, a requirement no passing
 *  check covers, one commit linked to a merged PR and one pending while PR history is off,
 *  intents that have expired, a decision asked in the session and a question an earlier
 *  decision settled. */
export function runDetailSeed(now: number, runId = "cc-detail"): Record<string, unknown> {
  const at = (minutesAgo: number) => new Date(now - minutesAgo * 60_000).toISOString();
  const repo = "0123456789";
  return {
    run: runRow(runId, now),
    own: true,
    state: {
      state: "completed",
      reason: "completed",
      state_since: at(5),
      repo: "acme/api",
      repo_id: repo,
      branch: "feat/invoice-rename",
      head_sha: "",
      base_commit: "",
      task_id: "",
      turn_open: false,
      waiting: "",
      waiting_since: "",
      live_signal_at: at(89),
      last_activity_at: at(5),
      doing: "",
      last_action: "",
      presence: "off",
      client: "claude-code",
      actor: "human:e2e@example.com",
    },
    summary: { done: "Renamed Invoice.total to amount across billing.", dropped: ["Rounding each line"] },
    requirements: [
      { id: "R1", text: "Totals keep two decimals", covered: true },
      { id: "R2", text: "Refunds keep the tax line", covered: false },
    ],
    checks: [
      { name: "pytest", latest: "pass", streak: 2, failures: 1, last_ran_at: at(10), requirements: ["R1"] },
      { name: "ruff", latest: "fail", streak: 1, failures: 1, last_ran_at: at(12) },
    ],
    check_runs: [
      {
        check_id: "c-2",
        name: "pytest",
        command: "pytest tests/billing",
        result: "pass",
        summary: "124 passed",
        requirement: "R1",
        source: "hook",
        subagent: "",
        ran_at: at(10),
        duration_ms: 4200,
        actor: "human:e2e@example.com",
      },
      {
        check_id: "c-1",
        name: "ruff",
        command: "ruff check billing",
        result: "fail",
        summary: "2 errors",
        requirement: "",
        source: "hook",
        subagent: "",
        ran_at: at(12),
        duration_ms: 300,
        actor: "human:e2e@example.com",
      },
    ],
    code: {
      prs: [
        {
          repo_id: repo,
          pr_number: 812,
          source: "explicit",
          merged: true,
          merged_at: at(30),
          merge_sha: "f".repeat(40),
        },
      ],
      commits: [
        {
          sha: "a".repeat(40),
          repo_id: repo,
          branch: "feat/invoice-rename",
          subject: "Rename the total",
          committed_at: at(60),
          pr_number: 812,
          state: "linked",
          source: "branch",
          merged: true,
          merged_at: at(30),
        },
        {
          sha: "b".repeat(40),
          repo_id: repo,
          branch: "feat/invoice-rename",
          subject: "Keep the old name readable",
          committed_at: at(20),
          pr_number: 0,
          state: "pending",
          source: "",
          merged: false,
          merged_at: "",
        },
      ],
      pending: [{ sha: "b".repeat(40), repo_id: repo, cause: "pr_history_off" }],
    },
    intents: [],
    intents_expired: true,
    decisions: [
      {
        memory_key: "decision/invoice-name",
        namespace: NAMESPACE,
        category: "",
        scenario: "What to call the invoice total",
        reasoning: "",
        outcome: "Call it amount",
        alternatives: ["Keep total"],
        decision_maker: "human:e2e@example.com",
        run_id: runId,
        made_at: at(70),
        answered_via: "in_session",
        addressed_to: "human:e2e@example.com",
      },
    ],
    questions: [
      {
        question_id: "q-settled",
        title: "Round per line or per total?",
        status: "settled_by_precedent",
        inbox: `questions-${NAMESPACE}`,
        inbox_namespace: NAMESPACE,
        addressed_to: "",
        asked_at: at(40),
        deadline: "",
        answer: {
          choice: "total",
          label: "Round the total",
          text: "",
          note: "",
          answered_by: "human:e2e@example.com",
          answered_via: "dashboard",
          answered_at: at(400),
          decision_key: "decision/rounding",
          decision_namespace: NAMESPACE,
          decision_record_id: "r-1",
        },
      },
    ],
  };
}

/** The runs of the Active board: two of the viewer's in acme/api (one waiting on two
 *  questions, one stuck), one in acme/web, another person's run in acme/api whose file
 *  overlaps the viewer's, a presence row from a namespace the viewer does not read, and a
 *  run closed twenty minutes ago. Two of the viewer's runs work on task T-12. */
export function activeRunSeeds(now: number): Record<string, unknown>[] {
  const at = (minutesAgo: number) => new Date(now - minutesAgo * 60_000).toISOString();
  const base = {
    namespace: NAMESPACE,
    agent: "claude-code",
    client: "claude-code",
    actor: "human:e2e@example.com",
    user_id: "-",
    session_id: "s-board",
    repo: "acme/api",
    repo_id: "0123456789",
    branch: "feat/invoice-rename",
    head_sha: "",
    task_id: "",
    reason: "",
    state_since: at(30),
    last_activity_at: at(2),
    started_at: at(90),
    closed_at: "",
    checks: [],
    presence_only: false,
    open_questions: 0,
    own: true,
  };
  const overlap = (path: string, other: Record<string, unknown>) => ({
    kind: "same_path",
    direction: "",
    path,
    symbol: "",
    hidden: false,
    presence_only: false,
    run_id: other.run_id,
    namespace: NAMESPACE,
    agent: other.agent,
    client: other.client,
    actor: other.actor,
    branch: other.branch,
    last_activity_at: other.last_activity_at,
    their_paths: [path],
    own: other.own,
  });
  const theirs = {
    ...base,
    run_id: "cx-board-3",
    own: false,
    actor: "human:sam@example.com",
    client: "codex",
    branch: "fix/tax",
    goal: "Split the tax helper",
    state: "working",
    doing: "Moving rounding into tax.py",
    last_activity_at: at(1),
  };
  const waiting = {
    ...base,
    run_id: "cc-board-1",
    goal: "Rename Invoice.total to amount",
    state: "waiting_on_person",
    reason: "question",
    state_since: at(12),
    doing: "Asked how to round",
    cwd: "/home/e2e/src/api",
    task_id: "T-12",
    open_questions: 2,
    oldest_question: { question_id: "q-board", inbox: `questions-${NAMESPACE}`, namespace: NAMESPACE },
    checks: [{ name: "pytest", latest: "fail", streak: 1, failures: 1, last_ran_at: at(5) }],
    pr_numbers: [812],
    visible_to: [{ kind: "namespace_readers", name: NAMESPACE }],
  };
  return [
    {
      ...waiting,
      intents: {
        paths: 2,
        sample: ["billing/invoice.py", "billing/tax.py"],
        overlaps: [overlap("billing/invoice.py", theirs)],
      },
    },
    {
      ...base,
      run_id: "cc-board-4",
      goal: "Migrate the ledger table",
      branch: "feat/ledger",
      state: "stuck",
      reason: "repeated_failure",
      cwd: "/home/e2e/src/api-2",
      checks: [{ name: "pytest", latest: "fail", streak: 3, failures: 3, last_ran_at: at(3) }],
      intents: { paths: 0, sample: [], overlaps: [] },
    },
    {
      ...base,
      run_id: "cc-board-2",
      repo: "acme/web",
      repo_id: "1111111111",
      branch: "fix/footer",
      goal: "Fix the footer links",
      state: "working",
      doing: "Running the tests",
      cwd: "/home/e2e/src/web",
      task_id: "T-12",
      intents: { paths: 1, sample: ["web/footer.tsx"], overlaps: [] },
    },
    {
      ...theirs,
      intents: { paths: 1, sample: ["billing/invoice.py"], overlaps: [overlap("billing/invoice.py", waiting)] },
    },
    {
      run_id: "cx-board-5",
      namespace: "platform",
      agent: "codex",
      client: "codex",
      actor: "human:ana@example.com",
      repo: "acme/api",
      repo_id: "0123456789",
      branch: "feat/parser",
      state: "working",
      reason: "",
      state_since: at(40),
      last_activity_at: at(4),
      started_at: at(60),
      checks: [],
      presence_only: true,
      open_questions: 0,
      own: false,
      intents: { paths: 1, sample: ["billing/parser.py"], overlaps: [] },
    },
    {
      ...base,
      run_id: "cc-board-6",
      goal: "Ship the release notes",
      branch: "docs/notes",
      state: "completed",
      reason: "completed",
      closed_at: at(20),
      last_activity_at: at(20),
    },
  ];
}

/** run.get's answer for a board run Compare reads: its row, its state and the paths it
 *  edited or declared. */
export function compareSeed(
  now: number,
  runId: string,
  paths: { path: string; source: "edited" | "declared" }[],
): Record<string, unknown> {
  const at = (minutesAgo: number) => new Date(now - minutesAgo * 60_000).toISOString();
  const detail = runDetailSeed(now, runId);
  return {
    ...detail,
    run: { ...(detail.run as Record<string, unknown>), status: "active", completed_at: "" },
    state: { ...(detail.state as Record<string, unknown>), state: "working", reason: "", turn_open: true },
    intents: paths.map((p) => ({
      repo_id: "0123456789",
      path: p.path,
      symbol: "",
      source: p.source,
      kind: "path",
      first_seen: at(60),
      last_seen: at(5),
    })),
    intents_expired: false,
  };
}
