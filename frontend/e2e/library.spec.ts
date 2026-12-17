import { expect, test, type Page } from "@playwright/test";
import { violations } from "./axe";
import { boxOf, installApi, MIN_TARGET_PX } from "./fixtures";

// The Library's cards and rows: a phone-width card keeps its parts inside it, and the row's
// More menu shows before a hover and on a touch screen.

async function open(page: Page, path: string) {
  await installApi(page, { memoryRows: 8, knowledgeRows: 4, runRows: 6, profileRows: 3 });
  await page.goto(path);
  await expect(page.locator("main h1").first()).toBeVisible();
  await page.waitForLoadState("networkidle");
}

// A row's actions are one More menu, always visible: a pointer and a
// touch screen both see it before any hover.
test("a library row's More menu shows without a hover, with a pointer or a touch screen", async ({ browser }) => {
  for (const touch of [false, true]) {
    const context = await browser.newContext({
      hasTouch: touch,
      isMobile: touch,
      viewport: { width: 1400, height: 900 },
    });
    const page = await context.newPage();
    await open(page, "/library");
    const row = page.locator("main [data-doc-row]").first();
    await expect(row.getByRole("button", { name: /^Actions for / })).toBeVisible();
    await context.close();
  }
});

test.describe("375 px", () => {
  test.use({ viewport: { width: 375, height: 812 } });

  test("a library card keeps its metadata and tags inside the card", async ({ page }) => {
    await open(page, "/library");
    const cards = page.locator("main [data-doc-row]");
    await expect(cards.first()).toBeVisible();
    const outside = await page.evaluate(() =>
      [...document.querySelectorAll("main [data-doc-row]")].flatMap((card) => {
        const right = card.getBoundingClientRect().right;
        return [...card.querySelectorAll("button, span")]
          .filter((e) => e.getBoundingClientRect().right > right + 0.5)
          .map((e) => e.textContent);
      }),
    );
    expect(outside).toEqual([]);
  });
});

// A sort other than newest first runs over the loaded documents only; while the cursor
// holds more, the count says so instead of reading as the whole library.
test("a sort over a partly loaded library says it covers the loaded documents", async ({ page }) => {
  await installApi(page, {});
  const rows = ["Charlie", "Alpha", "Bravo"].map((title, i) => ({
    source_uri: `docs/${title.toLowerCase()}.md`,
    title,
    description: "",
    tags: [],
    ingested_at: `2026-09-2${i}T12:00:00Z`,
    chunk_count: 2,
    superseded: false,
    has_blob: false,
  }));
  await page.route("**/v1/knowledge.list", (route) => route.fulfill({ json: { rows, next_cursor: "more" } }));
  await page.goto("/library");
  const bar = page.getByRole("search", { name: "Search and filters" });
  await expect(bar).toContainText("3 shown");
  await page.getByLabel("Sort documents").first().click();
  await page.getByRole("dialog", { name: "Options" }).getByText("Title (A–Z)").click();
  await expect(bar).toContainText("The first 3, sorted");
});

// The passage panel's two answers that are not only a list of hits: a search that found
// nothing offers a report of what is missing, and an answer that left something out says
// what, under its count, and does not read as matching nothing.
test("a passage search that found nothing offers a report, and a partial answer says what is missing", async ({
  page,
}) => {
  await installApi(page, { knowledgeRows: 4 });
  const note = "knowledge: lexical_leg_dropped (TimeoutError)";
  const hit = {
    source_uri: "docs/retention.md",
    chunk_idx: 0,
    content: "Raw events are kept for 30 days and then dropped.",
    section: "Events",
    score: 0.8,
    revision: 2,
  };
  await page.route("**/v1/knowledge.search", (route) =>
    route.fulfill({
      headers: { "X-Request-Id": "req-e2e-passages" },
      json:
        route.request().postDataJSON().query === "retention period"
          ? { results: [hit], degraded: [note] }
          : { results: [] },
    }),
  );
  await page.goto("/library");
  await expect(page.locator("main [data-doc-row]").first()).toBeVisible();
  await page.getByRole("button", { name: "Find a passage" }).click();
  const panel = page.getByRole("region", { name: "Find a passage" });
  const field = panel.getByRole("textbox", { name: "Passage to find" });
  await field.fill("archive tier");
  await field.press("Enter");
  await expect(panel.getByText("No passage matches.")).toBeVisible();
  const entry = panel.getByRole("button", { name: "Report missing knowledge…" });
  await expect(entry).toBeVisible();
  await expect(entry).toBeEnabled();
  await expect(entry).not.toHaveAttribute("aria-disabled", "true");
  expect(await violations(page)).toEqual([]);

  await field.fill("retention period");
  await field.press("Enter");
  const notes = panel.getByRole("status").filter({ hasText: "Part of this answer is missing:" });
  await expect(notes).toContainText(note);
  await expect(panel.getByRole("list", { name: "Passages found" }).getByRole("listitem")).toHaveCount(1);
  await expect(panel.getByText("No passage matches.")).toHaveCount(0);
  await expect(entry).toBeVisible();
  expect(await violations(page)).toEqual([]);
});

// A document's preview: its report control, and in its Schema check section the columns
// the check declares, who attached it and the report of a drift's newest result.
test("an opened document offers a report, and its schema check shows what it declares and who attached it", async ({
  page,
}) => {
  await installApi(page, { knowledgeRows: 4 });
  const uri = "docs/runbooks/handbook-000.md";
  const title = "Runbook 0: lane 0 recovery";
  const resultId = "7d0e1c7a-3b52-4f0e-9a6d-2c8f4b1e5a90";
  await page.route("**/v1/knowledge.get", (route) =>
    route.fulfill({
      json: {
        found: true,
        source_uri: uri,
        title,
        doc_id: "doc-handbook-000",
        revision: 3,
        content: "Drain the lane, re-point the consumer group, replay from the last committed offset.",
        content_sha256: "c".repeat(64),
      },
    }),
  );
  await page.route("**/v1/knowledge.schema_checks.get", (route) =>
    route.fulfill({
      json: {
        found: true,
        item: {
          target_kind: "document",
          target_key: uri,
          agent: "-",
          source: "warehouse",
          objects: [
            { database: "ops", table: "lanes", column: "lag_seconds", type: "UInt32" },
            { database: "ops", table: "lanes", column: "id", type: "" },
          ],
          definition_id: "def-1",
          defined_by: "human:ana@example.com",
          defined_at: "2026-03-01T10:00:00Z",
          of_current_content: true,
          state: "drift",
          last_result: { result_id: resultId },
        },
        results: [
          {
            result_id: resultId,
            outcome: "drift",
            reason: null,
            checked_at: "2026-03-02T10:00:00Z",
            checked_by: "human:ana@example.com",
            of_current_content: true,
            of_current_definition: true,
            ok_count: 1,
            findings: [
              { database: "ops", table: "lanes", column: "lag_seconds", finding: "column_missing", expected: "UInt32" },
            ],
          },
        ],
        next_before: null,
      },
    }),
  );
  await page.goto(`/library?doc=${encodeURIComponent(uri)}`);
  const preview = page.getByRole("dialog", { name: title });
  const report = preview.getByRole("button", { name: /^Report a problem…/ });
  await expect(report).toBeVisible();
  await expect(report).toBeEnabled();
  await expect(report).not.toHaveAttribute("aria-disabled", "true");

  await preview.getByRole("button", { name: "Schema check" }).click();
  await preview.getByRole("button", { name: "2 columns" }).click();
  await expect(preview.getByRole("list", { name: "Declared columns" }).getByRole("listitem")).toHaveText([
    "ops.lanes.lag_seconds: UInt32",
    "ops.lanes.id",
  ]);
  await expect(preview.locator("dt", { hasText: /^Attached by$/ }).locator("+ dd")).toHaveText("ana@example.com");
  await expect(preview.getByRole("button", { name: /^Report this result…/ })).toBeVisible();
  expect(await violations(page)).toEqual([]);

  await report.click();
  const dialog = page.getByRole("dialog", { name: `Report a problem · ${title}` });
  await expect(dialog).toBeVisible();
  expect(await violations(page)).toEqual([]);
  // The case files no report: Escape closes the dialog and the focus is back on the button.
  await page.keyboard.press("Escape");
  await expect(dialog).toBeHidden();
  await expect(preview).toBeVisible();
  await expect(report).toBeFocused();
});

// A collection deep in the tree, with collections inside it: on a phone the path is one
// 44 px back button in the select's row, the select lists the collections inside, and the
// first document still starts within the list pages' chrome budget (y ≤ 360 at 375 × 812).
test.describe("a collection's path on a phone with a touch pointer", () => {
  test.use({ viewport: { width: 375, height: 812 }, hasTouch: true, isMobile: true });

  test("is one back button, and the first document starts within the budget", async ({ page }) => {
    await installApi(page, { knowledgeRows: 4 });
    const entry = (namespace: string, parent: string, title: string) => ({
      namespace,
      parent,
      personal: false,
      role: "writer",
      description: "",
      title,
    });
    const collections = [
      entry("col-team", "", "Team handbook and onboarding"),
      entry("col-q3", "col-team", "Quarter three planning"),
      entry("col-interviews", "col-q3", "Customer interviews"),
      entry("col-notes", "col-interviews", "Interview notes"),
      ...Array.from({ length: 8 }, (_, i) => entry(`col-notes-${i}`, "col-notes", `Session ${i + 1} notes`)),
    ];
    await page.route("**/v1/collection.list", (r) => r.fulfill({ json: { collections, next_cursor: null } }));
    await page.goto("/library?collection=col-notes");
    const back = page.getByRole("button", { name: "Back to Customer interviews" });
    await expect(back).toBeVisible();
    const box = await boxOf(back);
    expect(box.height).toBeGreaterThanOrEqual(MIN_TARGET_PX);
    expect(box.x).toBeGreaterThanOrEqual(0);
    expect(box.x + box.width).toBeLessThanOrEqual(375);
    await expect(page.getByRole("region", { name: /Collections/ })).toHaveCount(0);
    const first = page.locator("main [data-doc-row]").first();
    await expect(first).toBeVisible();
    expect(await first.evaluate((el) => el.getBoundingClientRect().top)).toBeLessThanOrEqual(360);
    await back.click();
    await expect(page).toHaveURL(/collection=col-interviews/);
  });

  test("says what a parent the person cannot read is, with no way back to the namespace", async ({ page }) => {
    await installApi(page, { knowledgeRows: 4 });
    const collections = [
      {
        namespace: "col-shared",
        parent: "col-hidden",
        personal: false,
        role: "viewer",
        description: "",
        title: "Shared",
      },
    ];
    await page.route("**/v1/collection.list", (r) => r.fulfill({ json: { collections, next_cursor: null } }));
    await page.goto("/library?collection=col-shared");
    // A collection sits in no namespace: the namespace picked at the top is no place above it.
    const back = page.getByRole("button", { name: "Back: a collection you can't open" });
    await expect(back).toBeVisible();
    await expect(page.getByRole("button", { name: /^Back to Namespace / })).toHaveCount(0);
    const box = await boxOf(back);
    expect(box.height).toBeGreaterThanOrEqual(MIN_TARGET_PX);
    await back.tap();
    await expect(page.getByText(/^col-hidden: a collection you can't open/)).toBeVisible();
  });
});

// On a desktop beside the tree, the path and the chips of the collections inside share one
// line: a collection four deep, with eight inside, still starts its first document within
// y ≤ 300.
test.describe("a collection's path at 1400 px", () => {
  test.use({ viewport: { width: 1400, height: 900 } });

  test("keeps the first document within the budget, the collections inside on the path's line", async ({ page }) => {
    await installApi(page, { knowledgeRows: 4 });
    const entry = (namespace: string, parent: string, title: string) => ({
      namespace,
      parent,
      personal: false,
      role: "writer",
      description: "",
      title,
    });
    const collections = [
      entry("col-team", "", "Team handbook and onboarding"),
      entry("col-q3", "col-team", "Quarter three planning"),
      // Long enough to be cut: the worst case for the row's one line.
      entry("col-interviews", "col-q3", "Customer interviews from the third quarter's discovery round"),
      entry("col-notes", "col-interviews", "Interview notes"),
      ...Array.from({ length: 8 }, (_, i) => entry(`col-notes-${i}`, "col-notes", `Session ${i + 1} notes`)),
    ];
    await page.route("**/v1/collection.list", (r) => r.fulfill({ json: { collections, next_cursor: null } }));
    await page.goto("/library?collection=col-notes");
    const path = page.getByRole("navigation", { name: "Collection path" });
    await expect(path).toBeVisible();
    // The path and the chips share one line; the tree stands in for the select.
    await expect(page.getByRole("button", { name: "Show the documents of" })).toHaveCount(0);
    const chips = page.getByRole("navigation", { name: "Inside Interview notes" });
    await expect(chips.getByRole("link")).toHaveCount(6);
    await expect(chips.getByRole("button", { name: "Show 2 more" })).toBeVisible();
    expect(Math.abs((await boxOf(path)).y - (await boxOf(chips)).y)).toBeLessThan(16);
    // Cut on screen, whole as the link's name.
    const long = path.getByRole("link", { name: "Customer interviews from the third quarter's discovery round" });
    await expect(long).toBeVisible();
    // A cut title opens its whole text on keyboard focus; one that fits opens nothing.
    await long.focus();
    await expect(page.getByRole("tooltip")).toContainText(
      "Customer interviews from the third quarter's discovery round",
    );
    await page.keyboard.press("Escape");
    await chips.getByRole("link", { name: "Session 1 notes" }).focus();
    await expect(page.getByRole("tooltip")).toHaveCount(0);
    const first = page.locator("main [data-doc-row]").first();
    await expect(first).toBeVisible();
    expect((await boxOf(first)).y).toBeLessThanOrEqual(300);
    // The chips list them: no list of them below the documents.
    await expect(page.getByRole("region", { name: /Collections/ })).toHaveCount(0);
    // Enter on the cut title opens its collection, and no tooltip is left over the page.
    await long.focus();
    await expect(page.getByRole("tooltip")).toBeVisible();
    await page.keyboard.press("Enter");
    await expect(page).toHaveURL(/collection=col-interviews/);
    await expect(page.getByRole("tooltip")).toHaveCount(0);
  });
});
