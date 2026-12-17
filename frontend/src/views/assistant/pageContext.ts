// What a question says about the page it is asked from. Page context is on by default and
// shown: each new question carries a chip "Includes: <page>", and "Ask about this" adds the
// item it was pressed on ("Includes: Memories · key user/pref/lang"). Removing the chip
// sends nothing about the page. The question goes with one leading line
// (`Context: Memories page, memory "user/pref/lang"`); the transcript shows the chip. The model
// reads the line with the question; the server's first reads leave the page out and search
// for the item (`asked` in server/assistant/domain/context.py reads this line's shape).
import { useDock, type AskItem } from "../../lib/assistantDock";
import { useStore, type View } from "../../lib/state";

/** Each page as its title (or its tab, where one page has several) names it. */
export const PAGE_NAMES: Record<View, string> = {
  memories: "Memories",
  recall: "Recall",
  "copy-rules": "Copy rules",
  profile: "Profile",
  knowledge: "Library",
  skills: "Skills",
  sharing: "Flow",
  sessions: "Conversations",
  runs: "Runs",
  graph: "Graph",
  browse: "Namespaces in your org",
  code: "Repositories",
  tasks: "Tasks",
  setup: "Settings",
  "connected-accounts": "Connected accounts",
  "worker-connect": "Connect an account",
  "admin:review_queue": "Review queue",
  "admin:health": "Health",
  "admin:guardrails": "Guardrails",
  "admin:policies": "Policies",
  "admin:legal_holds": "Legal holds",
  "admin:suites": "Regression suites",
  "admin:activity": "Audit log",
  "admin:usage": "Usage",
  "admin:agents": "Agents",
  "admin:users": "Users",
  "admin:orgs": "Orgs",
  "admin:settings": "Deployment settings",
  "admin:transfers": "Instance transfers",
};

/** What one question carries about the page: the chip's words and the line sent with it. */
export interface AskContext {
  chip: string;
  line: string;
}

/** What a question is asked with: the context its chip gave (null once removed) and the
 *  item behind it, which goes back to the chip when the question is not answered. */
export interface Asked {
  context: AskContext | null;
  item: AskItem | null;
}

/** The context the next question carries: the page, and the item "Ask about this" set
 *  while it is still this page's; none once the person removed the chip. */
export function pageContext(view: View, item: AskItem | null, pageOff: boolean): AskContext | null {
  if (pageOff) return null;
  const page = PAGE_NAMES[view];
  const mine = item && item.view === view ? item : null;
  return mine
    ? { chip: `${page} · ${mine.chip}`, line: `Context: ${page} page, ${mine.line}` }
    : { chip: page, line: `Context: ${page} page` };
}

/** What the chip shows now, as a question would be asked with it. */
export function currentAsk(): Asked {
  const { item, pageOff } = useDock.getState();
  const context = pageContext(useStore.getState().view, item, pageOff);
  return { context, item: context && item ? item : null };
}

/** The longest message one request may carry (server/assistant/api/models.py). */
export const MAX_MESSAGE_CHARS = 20_000;

/** The message a question is sent as: the context line first, then the question. */
export function withContext(question: string, context: AskContext | null | undefined): string {
  return context ? `${context.line}\n\n${question}` : question;
}

/** How many characters `withContext` adds before the question: the line and its blank line. */
export function contextLength(context: AskContext | null | undefined): number {
  return context ? context.line.length + 2 : 0;
}
