import { expect, test, type Locator, type Page } from "@playwright/test";
import { violations } from "./axe";
import { dockAssistant, installApi } from "./fixtures";

// The Health page's sections as a browser lays them out: a link to a section, what a row
// opens to, by keyboard, with no sideways scroll at desktop and phone width and beside the
// docked assistant.

const REASON = "summary dropped a detail the merged memories held: ".padEnd(500, "the port, the region, the owner; ");
const KEYS = Array.from({ length: 12 }, (_, i) => `deploy/eu-west/runbook/step-${i + 1}`);
const WROTE_ID = "0b0e7a52-3c1d-4f6e-9a57-2f4d8f0c6a11";

/** `consolidations.list` as the server answers it: a run that failed and wrote nothing,
 *  and one that merged two memories. */
const RUNS = [
  {
    run_id: "run-failed",
    memory_type: "semantic",
    source_memory_ids: [],
    source_memory_keys: KEYS,
    cluster_size: 12,
    cluster_cohesion: 0.91,
    output_memory_id: "00000000-0000-0000-0000-000000000000",
    output_memory_key: "",
    llm_provider: "",
    llm_model: "",
    tokens_in: 0,
    tokens_out: 0,
    duration_ms: 1840,
    status: "failed",
    failure_reason: REASON,
    ran_at: "2026-09-19 10:00:00",
  },
  {
    run_id: "run-written",
    memory_type: "semantic",
    source_memory_ids: ["5d2f1c77-9a41-4e0b-8c1d-7e6a4b3f2d10", "9c8b7a65-4d3e-4f2a-b1c0-d9e8f7a6b5c4"],
    source_memory_keys: ["deploy/eu-west/owner", "deploy/eu-west/owner-2"],
    cluster_size: 2,
    cluster_cohesion: 0.97,
    output_memory_id: WROTE_ID,
    output_memory_key: "deploy/eu-west/owner",
    llm_provider: "fake",
    llm_model: "fake-llm-1",
    tokens_in: 420,
    tokens_out: 60,
    duration_ms: 2210,
    status: "written",
    failure_reason: "",
    ran_at: "2026-09-19 09:00:00",
  },
];

/** Health's consolidations section, opened by its link, on the two runs. */
async function openRuns(page: Page): Promise<Locator> {
  await installApi(page);
  // Registered after installApi, so this answers first: the probe that draws the section and
  // the section's own read.
  await page.route("**/v1/consolidations.list", (r) => r.fulfill({ json: { rows: RUNS } }));
  await page.goto("/admin/health?tab=consolidations");
  await expect(page.getByRole("tab", { name: "Is it good" })).toHaveAttribute("aria-selected", "true");
  await expect(page.getByRole("region", { name: "Merged memories" })).toBeInViewport();
  const table = page.getByRole("table", { name: "Consolidation runs" });
  await expect(table.locator("tbody tr")).toHaveCount(2);
  return table;
}

/** Neither the document nor the scrolling main is wider than the window. */
async function sideways(page: Page): Promise<number> {
  return page.evaluate(() => {
    const main = document.getElementById("main");
    const doc = document.documentElement.scrollWidth - window.innerWidth;
    return Math.max(doc, main ? main.scrollWidth - main.clientWidth : 0);
  });
}

/** How far the table is wider than the box it scrolls in: the page measure does not see it. */
async function tableOverflow(table: Locator): Promise<number> {
  return table.evaluate((el) => {
    for (let box = el.parentElement; box; box = box.parentElement) {
      if (/auto|scroll/.test(getComputedStyle(box).overflowX)) return box.scrollWidth - box.clientWidth;
    }
    return 0;
  });
}

/** The failed run's row and its Details button, opened by keyboard. */
async function openFailed(table: Locator): Promise<{ row: Locator; details: Locator }> {
  const row = table.locator("tbody tr").filter({ hasText: "Failed" });
  const details = row.getByRole("button", { name: "Details" });
  await expect(details).toHaveAttribute("aria-expanded", "false");
  await details.focus();
  await details.press("Enter");
  await expect(details).toHaveAttribute("aria-expanded", "true");
  return { row, details };
}

/** The open panel says why the run failed, in full, and which memories it left. */
async function expectWhy(row: Locator) {
  await expect(row.locator("dt", { hasText: "Why" }).locator("xpath=following-sibling::dd[1]")).toHaveText(REASON);
  const left = row.locator("dt", { hasText: "Not merged" }).locator("xpath=following-sibling::dd[1]");
  await expect(left.getByRole("listitem")).toHaveText(KEYS.slice(0, 10));
  await expect(left.getByText("and 2 more")).toBeVisible();
}

test.describe("Consolidations", () => {
  test("a failed run opens to why it failed", async ({ page }) => {
    const table = await openRuns(page);
    const { row, details } = await openFailed(table);
    await expectWhy(row);
    expect(await sideways(page)).toBeLessThanOrEqual(0);
    expect(await violations(page)).toEqual([]);
    await details.press("Space");
    await expect(details).toHaveAttribute("aria-expanded", "false");
    await expect(row.getByText("Why", { exact: true })).toHaveCount(0);
  });

  test.describe("375 px", () => {
    test.use({ viewport: { width: 375, height: 900 } });
    test("a failed run opens to why it failed", async ({ page }) => {
      const table = await openRuns(page);
      const { row } = await openFailed(table);
      await expectWhy(row);
      expect(await sideways(page)).toBeLessThanOrEqual(0);
      expect(await violations(page)).toEqual([]);
    });
  });

  // Beside the assistant docked at the push minimum the page keeps 640 px, and the columns
  // with a fixed width leave the Output key column 64 px: the table must not grow past its
  // box there, with a row's Details closed or open.
  test.describe("1280 px with the assistant docked", () => {
    test.use({ viewport: { width: 1280, height: 900 } });
    test("the runs fit beside the docked assistant", async ({ page }) => {
      await dockAssistant(page);
      const table = await openRuns(page);
      await expect(page.locator("[data-assistant-panel]")).toHaveAttribute("data-mode", "push");
      expect(await sideways(page)).toBeLessThanOrEqual(0);
      expect(await tableOverflow(table)).toBeLessThanOrEqual(0);
      await openFailed(table);
      expect(await sideways(page)).toBeLessThanOrEqual(0);
      expect(await tableOverflow(table)).toBeLessThanOrEqual(0);
    });
  });
});

const PURGE = "knowledge_retired_purge";
// The sentence the server answers for the worker, cut at its length limit.
const PURGE_SAYS =
  "Retired-version purge: deletes the replaced chunk versions of documents of class `imported`, once past " +
  "`knowledge_retired_version_purge_seconds`; its pass record counts the versions read, purged and…";
const MODE_OFF =
  "Runs only under the Postgres memory authority; this deployment runs under the ClickHouse memory authority.";
const LAG = { lag_seconds: 7200, pending_windows: 2, windows_closed: 3 };
const PASS = {
  enabled: true,
  effective: true,
  state: "healthy",
  interval_seconds: 3600,
  last_run_at: new Date(Date.now() - 20_000).toISOString(),
  last_duration_ms: 8400,
  consecutive_failures: 0,
  last_pass_status: "ok",
  reporting_from: "deploy:workers:green",
  source: "store",
  llm_calls: 0,
  spent_usd: 0,
  partial_failures: 0,
};

/** `/v1/admin/workers.status` as the server answers it: a stored pass with its outcome, a
 *  worker with counts, and a worker the mode of the process that answers does not run. */
const WORKERS = {
  workers: {
    [PURGE]: {
      ...PASS,
      description: PURGE_SAYS,
      items_planned: 40,
      items_done: 40,
      rows_written: 0,
      detail: JSON.stringify({
        items_planned: 40,
        items_done: 40,
        rows_written: 0,
        read: 40,
        purged: 35,
        kept: 5,
        postings_kept: 1,
        deletes: 3,
        stopped: "budget",
        swept: false,
        tombstones: 2,
        batch_ms: 12,
      }),
    },
    audit_verifier: {
      ...PASS,
      items_planned: 0,
      items_done: 0,
      rows_written: 0,
      counts: LAG,
      detail: JSON.stringify(LAG),
    },
    pg_delivery: {
      enabled: false,
      effective: false,
      state: "disabled",
      interval_seconds: 5,
      disabled_reason: "disabled_by_setting",
      disabled_detail: MODE_OFF,
      outside_mode: "postgres",
    },
  },
  store: { table: "loom.worker_status", rows: 2, reporters: ["deploy:workers:green"] },
};

/** Health's workers section, open on the two workers that run. Both are healthy, so the
 *  toolbar's all-clear stands for the table until its toggle opens it. */
async function openWorkers(page: Page): Promise<Locator> {
  await installApi(page);
  // Registered after installApi, so this answers first.
  await page.route("**/v1/admin/workers.status", (r) => r.fulfill({ json: WORKERS }));
  await page.goto("/admin/health");
  const section = page.getByRole("region", { name: "Background workers" });
  await expect(section.getByText("All systems running")).toBeVisible();
  await section.getByRole("button", { name: "Workers (2)" }).click();
  const table = page.getByRole("table", { name: "Workers" });
  await expect(table.locator("tbody tr")).toHaveCount(2);
  return table;
}

/** The purge's row with its Details opened by keyboard: the panel lists the pass. */
async function openPurge(table: Locator): Promise<{ row: Locator; details: Locator }> {
  const row = table.locator("tbody tr").filter({ hasText: PURGE });
  const details = row.getByRole("button", { name: "Details" });
  await expect(details).toHaveAttribute("aria-expanded", "false");
  await details.focus();
  await details.press("Enter");
  await expect(details).toHaveAttribute("aria-expanded", "true");
  const value = (label: string) => row.locator("dt", { hasText: label }).locator("xpath=following-sibling::dd[1]");
  await expect(value("Items")).toHaveText("40 of 40");
  await expect(value("Versions purged")).toHaveText("35");
  await expect(value("Stopped early at")).toHaveText("its time budget");
  return { row, details };
}

test.describe("Workers", () => {
  test("a worker's Details open to what its last pass counted", async ({ page }) => {
    const table = await openWorkers(page);
    const { row, details } = await openPurge(table);
    expect(await sideways(page)).toBeLessThanOrEqual(0);
    expect(await violations(page)).toEqual([]);
    await details.press("Space");
    await expect(details).toHaveAttribute("aria-expanded", "false");
    await expect(row.getByText("Versions purged", { exact: true })).toHaveCount(0);
  });

  test.describe("375 px", () => {
    test.use({ viewport: { width: 375, height: 900 } });
    test("a worker's Details open to what its last pass counted", async ({ page }) => {
      const table = await openWorkers(page);
      await openPurge(table);
      expect(await sideways(page)).toBeLessThanOrEqual(0);
      expect(await violations(page)).toEqual([]);
    });
  });

  test("a worker this mode does not run says so", async ({ page }) => {
    const table = await openWorkers(page);
    const show = page.getByRole("button", { name: "Show 1 disabled worker" });
    await show.focus();
    await show.press("Enter");
    const badge = table.locator("tbody tr").filter({ hasText: "pg_delivery" }).getByRole("note");
    await expect(badge).toHaveText("Not run in this mode");
    await badge.focus();
    await expect(page.getByRole("tooltip")).toHaveText(MODE_OFF);
    expect(await violations(page)).toEqual([]);
  });
});
