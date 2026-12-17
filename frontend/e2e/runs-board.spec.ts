import { expect, test, type Page } from "@playwright/test";
import { violations } from "./axe";
import {
  activeRunSeeds,
  compareSeed,
  installCoordination,
  questionTask,
  type CoordinationScenario,
} from "./coordination";
import { installApi, mineAs, NAMESPACE } from "./fixtures";

// The Runs page opens on the board of active runs: the viewer's own first by repository,
// other people's folded under them, the runs closed in the last hour at the end. A row's
// goal opens the run over the board, two to four runs open side by side in Compare, and the
// rail's Runs entry counts the viewer's runs that need them.

async function board(page: Page, scenario: CoordinationScenario = {}) {
  const now = Date.now();
  await installApi(page);
  const calls = await installCoordination(page, {
    ...scenario,
    activeRuns: activeRunSeeds(now),
    runDetails: {
      "cc-board-1": compareSeed(now, "cc-board-1", [
        { path: "billing/invoice.py", source: "edited" },
        { path: "billing/tax.py", source: "declared" },
      ]),
      "cc-board-2": compareSeed(now, "cc-board-2", [
        { path: "billing/invoice.py", source: "declared" },
        { path: "web/footer.tsx", source: "edited" },
      ]),
    },
  });
  await page.goto("/runs");
  await expect(page.getByRole("button", { name: "Rename Invoice.total to amount" })).toBeVisible();
  return calls;
}

/** The board over `runs` for the account `install` signs in, before it draws anything. */
async function boardOf(page: Page, runs: Record<string, unknown>[], install: Parameters<typeof installApi>[1] = {}) {
  await installApi(page, install);
  const calls = await installCoordination(page, { activeRuns: runs });
  await page.goto("/runs");
  return calls;
}

for (const width of [1280, 375]) {
  test.describe(`${width} px`, () => {
    test.use({ viewport: { width, height: 900 } });

    test("puts the viewer's runs first by repository and folds other people's", async ({ page }) => {
      const calls = await board(page);
      await expect(page.getByRole("tab", { name: "Active" })).toHaveAttribute("aria-selected", "true");
      const list = page.locator("#runs-board");
      // Exact: the "Other people on acme/api" disclosure is a heading of its own.
      await expect(list.getByRole("heading", { level: 2, name: "acme/api", exact: true })).toBeVisible();
      await expect(list.getByRole("heading", { level: 2, name: "acme/web", exact: true })).toBeVisible();
      const others = list.getByRole("button", { name: "Other people on acme/api (2)" });
      await expect(others).toHaveAttribute("aria-expanded", "false");
      await expect(list.getByRole("button", { name: "Closed (1)" })).toHaveAttribute("aria-expanded", "false");
      await expect(list.getByText("Overlap: billing/invoice.py with sam@example.com (codex, fix/tax)")).toBeVisible();
      await expect(list.getByRole("button", { name: "Answer 2 open questions" })).toBeVisible();
      expect(calls["run.active"]?.find((b) => b.my_repos)).toMatchObject({
        namespaces: [NAMESPACE],
        my_repos: true,
        with_intents: true,
        closed_within_seconds: 3600,
        limit: 200,
      });

      await others.click();
      await expect(list.getByRole("button", { name: "Split the tax helper" })).toBeVisible();
      await list.getByRole("button", { name: /ana@example\.com's codex run on feat\/parser/ }).click();
      await expect(page.getByText(/Details hidden: ask ana@example\.com for read on platform/)).toBeVisible();
      await page.keyboard.press("Escape");
      // The second line wraps under the first: nothing scrolls sideways.
      expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
      expect(await violations(page)).toEqual([]);
    });
  });
}

test("the rail's Runs entry counts the viewer's runs that need them", async ({ page }) => {
  const calls = await board(page);
  const entry = page.getByRole("link", { name: /^Runs/ });
  await expect(entry.getByRole("img", { name: "2 runs need you" })).toBeVisible();
  expect(calls["run.active"]?.find((b) => b.mine)).toMatchObject({
    mine: true,
    states: ["waiting_on_person", "stuck"],
  });
});

test.describe("375 px", () => {
  test.use({ viewport: { width: 375, height: 800 } });

  // Runs is a tab of the bottom bar there, not an entry of the sidebar.
  test("the Runs tab counts the viewer's runs that need them", async ({ page }) => {
    await board(page);
    const tab = page.getByRole("navigation", { name: "Sections" }).getByRole("link", { name: /^Runs/ });
    await expect(tab.getByRole("img", { name: "2 runs need you" })).toBeVisible();
  });

  test("Compare's Files table scrolls inside its own region, never the page", async ({ page }) => {
    await board(page);
    await page.getByRole("checkbox", { name: "Compare run cc-board-1" }).click();
    await page.getByRole("checkbox", { name: "Compare run cc-board-2" }).click();
    // A narrow toolbar holds the selection's actions in a menu.
    await page.getByRole("button", { name: "Actions" }).click();
    await page.getByRole("menuitem", { name: "Compare" }).click();
    const dialog = page.getByRole("dialog", { name: "Compare runs" });
    const files = dialog.getByRole("region", { name: "Files" });
    await expect(files.getByRole("table", { name: "Files" })).toBeVisible();
    await expect(files).toContainText("only in A");
    expect(await files.evaluate((el) => getComputedStyle(el).overflowX)).toBe("auto");
    const box = await files.boundingBox();
    expect(box && box.x + box.width).toBeLessThanOrEqual(375);
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    expect(await violations(page)).toEqual([]);
  });
});

test("a refresh keeps the focused row focused and the runs picked, and Paused stops it", async ({ page }) => {
  await page.clock.install();
  const calls = await board(page);
  const reads = () => (calls["run.active"] ?? []).filter((b) => b.my_repos).length;
  const goal = page.getByRole("button", { name: "Rename Invoice.total to amount" });
  await goal.focus();
  await page.keyboard.press(" ");
  const box = page.getByRole("checkbox", { name: "Compare run cc-board-1" });
  await expect(box).toBeChecked();
  const first = reads();
  await page.clock.runFor(15_000);
  await expect.poll(reads).toBe(first + 1);
  await expect(goal).toBeFocused();
  await expect(box).toBeChecked();

  // The toolbar shows the filters again once nothing is selected.
  await page.getByRole("button", { name: "Clear selection" }).click();
  await page.getByRole("button", { name: "Refresh" }).click();
  await page.locator('[cui-select-item][data-value="0"]').click();
  const paused = reads();
  await page.clock.runFor(30_000);
  expect(reads()).toBe(paused);
});

test("a question answered on Tasks is gone from its run's row on the next read", async ({ page }) => {
  const asked = new Date(Date.now() - 12 * 60_000).toISOString().replace(/\.\d+Z$/, "");
  const inbox = `questions-${NAMESPACE}`;
  await board(page, {
    questions: [
      {
        namespace: NAMESPACE,
        task: questionTask("q-board", inbox, asked, { q_run_id: "cc-board-1", q_run_namespace: NAMESPACE }),
      },
    ],
  });
  await page.getByRole("button", { name: "Answer the open question" }).click();
  const panel = page.locator(".tq-panel");
  await expect(panel.getByRole("heading", { name: "Question q-board" })).toBeVisible();
  await panel.getByRole("button", { name: "Answer" }).click();
  const dialog = page.getByRole("dialog", { name: "Answer a question" });
  await dialog.getByRole("button", { name: "Accept recommendation" }).click();
  await expect(dialog).toHaveCount(0);
  await page.goBack();
  await expect(page.getByRole("button", { name: "Rename Invoice.total to amount" })).toBeVisible();
  await expect(page.locator("#runs-board").getByText(/open question/)).toHaveCount(0);
});

test("a row's goal opens the run over the board, and Escape gives the focus back", async ({ page }) => {
  await board(page);
  const goal = page.getByRole("button", { name: "Rename Invoice.total to amount" });
  await goal.click();
  const dialog = page.getByRole("dialog", { name: "Rename Invoice.total to amount" });
  await expect(dialog).toBeVisible();
  expect(new URL(page.url()).searchParams.get("run")).toBe("cc-board-1");
  await page.keyboard.press("Escape");
  await expect(dialog).toHaveCount(0);
  await expect(goal).toBeFocused();
  expect(new URL(page.url()).searchParams.get("run")).toBeNull();
});

test("Space picks rows for Compare, which lays their files side by side", async ({ page }) => {
  await board(page);
  await page.getByRole("button", { name: "Rename Invoice.total to amount" }).focus();
  await page.keyboard.press(" ");
  await expect(page.getByRole("checkbox", { name: "Compare run cc-board-1" })).toBeChecked();
  // The stuck run sits between the two in acme/api; the footer run heads acme/web.
  await page.keyboard.press("ArrowDown");
  await page.keyboard.press("ArrowDown");
  await expect(page.getByRole("button", { name: "Fix the footer links" })).toBeFocused();
  await page.keyboard.press(" ");
  await expect(page.getByRole("checkbox", { name: "Compare run cc-board-2" })).toBeChecked();
  await page.getByRole("button", { name: "Compare", exact: true }).click();

  const dialog = page.getByRole("dialog", { name: "Compare runs" });
  const files = dialog.getByRole("table", { name: "Files" });
  await expect(files).toBeVisible();
  const rows = files.getByRole("row");
  await expect(rows).toHaveCount(4);
  await expect(rows.nth(1)).toContainText("billing/invoice.py");
  await expect(rows.nth(2)).toContainText("only in A");
  await expect(rows.nth(3)).toContainText("only in B");
  expect(await violations(page)).toEqual([]);
  await page.keyboard.press("Escape");
  await expect(dialog).toHaveCount(0);
});

test("History lists the namespace's runs and writes its tab into the address", async ({ page }) => {
  await board(page);
  await page.getByRole("tab", { name: "History" }).click();
  expect(new URL(page.url()).searchParams.get("runs_tab")).toBe("history");
  await page.getByRole("tab", { name: "Active" }).click();
  expect(new URL(page.url()).searchParams.get("runs_tab")).toBeNull();
  await expect(page.getByRole("button", { name: "Rename Invoice.total to amount" })).toBeVisible();
});

// A user with no role reads no namespace where agents work, so nothing asks run.active:
// neither the page nor the rail's badge.
test("a user with no membership has no namespace to show, and nothing reads run.active", async ({ page }) => {
  const calls = await boardOf(page, activeRunSeeds(Date.now()), { viewer: true, mine: [] });
  await expect(page.getByRole("heading", { name: "No memory namespace to read" })).toBeVisible();
  expect(calls["run.active"] ?? []).toEqual([]);
});

test("a user whose role is not granted yet is told to ask for one, and nothing reads run.active", async ({ page }) => {
  const asked = mineAs("viewer").map((r) => ({ ...r, status: "pending" }));
  const calls = await boardOf(page, activeRunSeeds(Date.now()), { viewer: true, mine: asked });
  await expect(page.getByText("No namespace you read holds runs")).toBeVisible();
  await expect(page.getByRole("button", { name: "Connect an agent" })).toHaveAttribute("aria-disabled", "true");
  expect(calls["run.active"] ?? []).toEqual([]);
});

test("a viewer with no run is offered Connect an agent only as a writer's", async ({ page }) => {
  await boardOf(page, [], { viewer: true, mine: mineAs("viewer") });
  await expect(page.getByText("No active runs")).toBeVisible();
  await expect(page.getByRole("button", { name: "Connect an agent" })).toHaveAttribute("aria-disabled", "true");
});

test("a viewer with no run of their own finds other people's open, and is told so", async ({ page }) => {
  const theirs = activeRunSeeds(Date.now()).filter((r) => r.run_id === "cx-board-3");
  await boardOf(page, theirs);
  await expect(page.getByText("You have no active runs. 1 run by others below")).toBeVisible();
  await expect(page.getByRole("button", { name: "Other people on acme/api (1)" })).toHaveAttribute(
    "aria-expanded",
    "true",
  );
  await expect(page.getByRole("button", { name: "Split the tax helper" })).toBeVisible();
});

// With runs on two repositories and none picked, a PR number has nowhere to be looked up: the
// field says so and stays in the tab order, so the keyboard and a screen reader reach why.
test("the PR field asks for a repository first and stays focusable", async ({ page }) => {
  await board(page);
  const field = page.getByRole("textbox", { name: "Pull request" });
  await expect(field).toHaveAttribute("aria-disabled", "true");
  await expect(field).toHaveAccessibleDescription("Pick a repository first");
  await page.getByRole("button", { name: "Repository" }).focus();
  await page.keyboard.press("Tab");
  await expect(field).toBeFocused();
  await page.keyboard.type("812");
  await expect(field).toHaveValue("");
});

test("a fifth run is refused for Compare, and the board says why", async ({ page }) => {
  await board(page);
  const list = page.locator("#runs-board");
  await list.getByRole("button", { name: "Other people on acme/api (2)" }).click();
  await list.getByRole("button", { name: "Closed (1)" }).click();
  for (const id of ["cc-board-1", "cc-board-4", "cc-board-2", "cx-board-3"])
    await page.getByRole("checkbox", { name: `Compare run ${id}` }).click();
  await expect(page.getByRole("status").filter({ hasText: "You can compare up to 4 runs" })).toBeVisible();
  await expect(page.getByRole("checkbox", { name: "Compare run cc-board-6" })).toBeDisabled();
});
