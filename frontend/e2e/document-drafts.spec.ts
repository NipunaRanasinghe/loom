import { expect, type Page, test } from "@playwright/test";
import { installApi } from "./fixtures";

// A person reviews an agent's document draft in the Library (AC 41): the Has draft filter
// lists the document, its review shows the change note and both sides, and the person
// publishes it, or rejects it with a note; an outdated draft offers only Reject.

const URI = "runbooks/deploy.md";
const DRAFT_ID = "3f2a9c1e-0000-4000-8000-000000000001";
const SHA = "d".repeat(64);
const CREATED = new Date(Date.now() - 2 * 3600 * 1000).toISOString();

const row = {
  namespace: "bench",
  source_uri: URI,
  title: "Deploy runbook",
  tags: [],
  ingested_at: CREATED,
  open_drafts: [
    {
      draft_id: DRAFT_ID,
      author: "process:ci-bot",
      author_kind: "agent",
      age_s: 7200,
      clears_marks: [],
      change_note: "Point the deploy step at the new script",
      base_revision: 4,
      bytes_delta: 12,
    },
  ],
};

const draft = (state: "open" | "outdated" | "published" | "rejected") => ({
  draft_id: DRAFT_ID,
  namespace: "bench",
  source_uri: URI,
  title: "Deploy runbook",
  author: "process:ci-bot",
  author_kind: "agent",
  session_id: "s1",
  base_revision: 4,
  content_sha256: SHA,
  change_note: "Point the deploy step at the new script",
  state,
  note: state === "outdated" ? "revision 5 was published" : "",
  created_at: CREATED,
  updated_at: CREATED,
  content: "# Deploy\nRun deploy.sh\n",
  review: {
    clears_marks: [],
    after_draft_marks: [],
    outdates: [],
    synced_from: "",
    live_revision: state === "outdated" ? 5 : 4,
    published_author: "human:dana@example.com",
    published_author_kind: "person",
    published_at: CREATED,
  },
});

/** The Library with one document whose draft is `state`; the bodies `knowledge.draft_decide`
 *  was sent. */
async function library(page: Page, state: "open" | "outdated"): Promise<Record<string, unknown>[]> {
  await installApi(page, { knowledgeRows: 1 });
  const decided: Record<string, unknown>[] = [];
  let now: Parameters<typeof draft>[0] = state;
  await page.route("**/v1/knowledge.list", (route) => route.fulfill({ json: { rows: [row], next_cursor: null } }));
  await page.route("**/v1/knowledge.get", (route) => {
    const body = route.request().postDataJSON() as Record<string, unknown>;
    return route.fulfill({
      json: {
        found: true,
        source_uri: URI,
        title: "Deploy runbook",
        revision: now === "outdated" || now === "published" ? 5 : 4,
        content: now === "published" ? "# Deploy\nRun deploy.sh\n" : "# Deploy\nRun old.sh\n",
        ...(body.draft_id ? { draft: draft(now) } : { drafts: [draft(now)] }),
      },
    });
  });
  await page.route("**/v1/knowledge.draft_decide", async (route) => {
    const body = route.request().postDataJSON() as Record<string, unknown>;
    decided.push(body);
    now = body.decision === "publish" ? "published" : "rejected";
    await route.fulfill({
      json: { outcome: body.decision === "publish" ? "published" : "rejected", revision: 5, draft: draft(now) },
    });
  });
  return decided;
}

test("the Has draft filter leads to the review, and a person publishes the text read", async ({ page }) => {
  const decided = await library(page, "open");
  await page.goto("/library");
  await page.getByRole("button", { name: "Has draft" }).first().click();
  await expect(page.getByText("Draft waiting").first()).toBeVisible();
  await page.goto(`/library?doc=${encodeURIComponent(URI)}&draft=${DRAFT_ID}`);
  const review = page.getByRole("dialog", { name: `Draft of ${URI}` });
  await expect(review.getByText("Point the deploy step at the new script")).toBeVisible();
  await expect(review.getByRole("heading", { name: "Published revision 4" })).toBeVisible();
  await review.getByRole("button", { name: "Publish" }).click();
  await expect.poll(() => decided.length).toBe(1);
  expect(decided[0]).toMatchObject({
    draft_id: DRAFT_ID,
    decision: "publish",
    approved_sha256: SHA,
    client_channel: "dashboard",
  });
  await expect(review.getByRole("button", { name: "Publish" })).toHaveCount(0);
  // The preview under the review was read again: it shows the published text, open, as a
  // document with no original file opens.
  await review.getByRole("button", { name: "Close" }).click();
  const preview = page.getByRole("dialog", { name: "Deploy runbook" });
  await expect(
    preview.getByRole("button", { name: "Extracted text (what your agents search)", expanded: true }),
  ).toBeVisible();
  await expect(preview.getByText(/Run deploy\.sh/)).toBeVisible();
});

test("a person rejects a draft with a note", async ({ page }) => {
  const decided = await library(page, "open");
  await page.goto(`/library?doc=${encodeURIComponent(URI)}&draft=${DRAFT_ID}`);
  const review = page.getByRole("dialog", { name: `Draft of ${URI}` });
  await review.getByRole("button", { name: "Reject" }).click();
  await expect(review.getByText("Say why the draft is rejected")).toBeVisible();
  expect(decided).toHaveLength(0);
  await review.getByLabel("Note (required to reject)").fill("the limit is 5, not 50");
  await review.getByRole("button", { name: "Reject" }).click();
  await expect.poll(() => decided.length).toBe(1);
  expect(decided[0]).toMatchObject({ decision: "reject", note: "the limit is 5, not 50" });
});

test("an outdated draft offers only Reject", async ({ page }) => {
  await library(page, "outdated");
  await page.goto(`/library?doc=${encodeURIComponent(URI)}&draft=${DRAFT_ID}`);
  const review = page.getByRole("dialog", { name: `Draft of ${URI}` });
  await expect(review.getByText("Revision 5 was published after this draft was made")).toBeVisible();
  await expect(review.getByRole("button", { name: "Reject" })).toBeVisible();
  await expect(review.getByRole("button", { name: "Publish" })).toHaveCount(0);
});
