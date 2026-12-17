// The instruction block setup writes into a repository's CLAUDE.md or
// AGENTS.md: its text, writing, updating and removing it, where setup writes
// none, and the session-start line and status check for a checkout whose
// block is not as setup leaves it.
import "./temp-home.mjs";
import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  applyInstructions,
  blockState,
  instructionBlock,
  instructionFile,
  instructionStatus,
  missingBlockMessage,
  noBlockReason,
  promptsGetPointers,
  setupNotice,
  setupPointers,
  withBlock,
  withoutBlock,
} from "../lib/agent-instructions.mjs";
import { agentTokenPath, proofHash, realPath } from "../lib/loom-client.mjs";
import { installMode, saveInstall } from "../lib/plugin-options.mjs";
import { readCache } from "../lib/repo-due.mjs";
import { cachePathFor, resolveIndexedRepo, writeCache } from "../lib/repo-scope.mjs";
import { hostEnv, withEnv } from "./host-env.mjs";

process.env.LOOM_HOOK_NO_MAIN = "1";
const { clientStatus } = await import("../bin/loom-client-status.mjs");

/** One run's first step, written: what `loom-setup.mjs --write` does. */
const apply = (root, opts) => applyInstructions(root, { write: true, ...opts })[0];
/** A step by the field that says what it did besides the block's own change: `imports` where it added the
 *  line that imports AGENTS.md, `cleared` where it took the block out of a CLAUDE.md that held nothing else. */
const kind = (done) => (done.imports ? "imports" : done.cleared ? "cleared" : done.action);

// Spelled as setup names a checkout (`realPath`, through `gitToplevel`), which expands a
// Windows 8.3 name such as RUNNER~1 that the temporary folder can carry.
const scratch = () => realPath(fs.mkdtempSync(path.join(os.tmpdir(), "loom-instructions-")));

/** Whether `file` got the hard link `link`: false where the system refuses one (no
 *  permission, another volume, a file system without them). */
function hardLink(file, link) {
  try {
    fs.linkSync(file, link);
    return true;
  } catch (e) {
    if (["EPERM", "EXDEV", "ENOTSUP", "EOPNOTSUPP"].includes(e.code)) return false;
    throw e;
  }
}

/** Makes `at` a symbolic link to the file `target`; false where the system refuses one (Windows without the right). */
function linkFile(target, at) {
  try {
    fs.symlinkSync(target, at);
    return true;
  } catch (e) {
    if (e.code === "EPERM") return false;
    throw e;
  }
}
// Setup reads the folders above a checkout for a CLAUDE.md of the person's
// own, and the scratch checkouts are under the temporary folder: a file with
// text outside comments above it would change the layouts below, so it is
// named here. (The home folder is a scratch one: `temp-home.mjs`.)
for (let dir = realPath(os.tmpdir()), last = ""; dir !== last; last = dir, dir = path.dirname(dir)) {
  for (const name of ["CLAUDE.md", path.join(".claude", "CLAUDE.md"), "CLAUDE.local.md"]) {
    const file = path.join(dir, name);
    const text = fs.existsSync(file) ? fs.readFileSync(file, "utf8") : "";
    const held = text.split(/<!--[\s\S]*?-->/).some((part) => part.trim());
    assert.equal(held, false, `${file} holds text: run these tests with a TMPDIR that has no such file above it`);
  }
}
const words = (block) =>
  block
    .split("\n")
    .slice(1, -1)
    .join(" ")
    .split(/\s+/)
    .filter((w) => /[A-Za-z]/.test(w)).length;

/** The block of a checkout whose prompts get no code pointers. */
const BLOCK = instructionBlock();
/** What the model is sent of a block: Claude Code drops the two marker comments. */
const sentBytes = (block) => Buffer.byteLength(block.split("\n").slice(2, -2).join("\n"));

test("without the prompt's pointers, the block names the search for after the agent's own and asks for no first call", () => {
  // The whole text: every request of a session re-reads it.
  assert.equal(
    BLOCK,
    [
      "<!-- loom:start (managed by Loom setup: edits here are overwritten) -->",
      "",
      "## Loom",
      "",
      "- Call `loom_code_search` only when your own search misses the code or the task names no file or symbol.",
      "- `loom_code_edit_context` with `names` (`symbol` or `path:symbol`) reads two or more definitions you can name, and their tests, in one call.",
      "- `loom_code_callers` and `loom_code_impact` give a symbol's callers and tests.",
      "- The index holds committed code: check what it returns against the files.",
      "",
      "<!-- loom:end -->",
    ].join("\n"),
  );
  assert.equal(words(BLOCK), 60);
  assert.equal(sentBytes(BLOCK), 410);
  // Nothing arrives with the prompt, and the block does not say anything does.
  assert.doesNotMatch(BLOCK, /pointers|with the prompt/);
  // A session that obeys a line putting the search ahead of its own pays a tool
  // lookup and the call on every task: no line asks for a call before the agent's
  // own lookups, and none for a second fetch of memory.
  assert.doesNotMatch(BLOCK, /\bfirst\b|\bbefore\b|loom_context_pack|memory/);
});

test("the block names the pre-edit read once, for two or more definitions the agent can name", () => {
  // One call in place of a locate round and a read round. A single definition
  // costs the agent one command of its own, so the line asks for no call there.
  const lines = BLOCK.split("\n").filter((line) => line.includes("loom_code_edit_context"));
  assert.equal(lines.length, 1);
  assert.equal(BLOCK.split("loom_code_edit_context").length, 2);
  assert.match(lines[0], /two or more definitions you can name/);
  assert.match(lines[0], /`names` \(`symbol` or `path:symbol`\)/);
});

test("the block states facts and triggers: no command in capitals, no ban on the agent's own tools", () => {
  assert.doesNotMatch(BLOCK, /\b(MUST|ALWAYS|NEVER|IMPORTANT|DO NOT)\b/);
  assert.doesNotMatch(BLOCK, /instead of|do not (use|grep|read)|never (use|grep|read)/i);
});

/** A block as an older plugin worded it. */
const OLD = BLOCK.replace("## Loom", "## Loom (older)");

test("withBlock appends once, replaces in place and keeps the rest of the file byte for byte", () => {
  assert.equal(withBlock("", BLOCK), `${BLOCK}\n`);
  assert.equal(withBlock("\uFEFF", BLOCK), `\uFEFF${BLOCK}\n`, "a byte order mark alone is an empty file");
  assert.equal(withBlock("# Rules\n", BLOCK), `# Rules\n\n${BLOCK}\n`);
  assert.equal(withBlock("# Rules", BLOCK), `# Rules\n\n${BLOCK}\n`);
  assert.equal(withBlock("# Rules\n\n", BLOCK), `# Rules\n\n${BLOCK}\n`);
  const once = withBlock("# Rules\n", BLOCK);
  assert.equal(withBlock(once, BLOCK), once, "a second write changes nothing");
  const updated = withBlock(`# Rules\n\n${OLD}\n\n## After\n\nkept $& $1\n`, BLOCK);
  assert.equal(updated, `# Rules\n\n${BLOCK}\n\n## After\n\nkept $& $1\n`);
  assert.equal(updated.match(/loom:start/g).length, 1, "never a second block");
});

test("a file with CRLF line endings keeps them: the block is written with the file's own", () => {
  const crlf = BLOCK.replaceAll("\n", "\r\n");
  const original = "# Rules\r\n\r\ntext\r\n";
  const written = withBlock(original, BLOCK);
  assert.equal(written, `${original}\r\n${crlf}\r\n`);
  assert.doesNotMatch(written, /[^\r]\n/, "no bare line feed");
  assert.equal(blockState(written), "current");
  assert.equal(withBlock(written, BLOCK), written);
  assert.equal(withoutBlock(written), original);
  assert.equal(withBlock(`# Rules\r\n\r\n${OLD.replaceAll("\n", "\r\n")}\r\n`, BLOCK), `# Rules\r\n\r\n${crlf}\r\n`);
});

test("withoutBlock undoes withBlock", () => {
  for (const original of ["", "\uFEFF", "# Rules\n", "# Rules\n\ntext\n", "# Rules\r\n", "\uFEFF# Rules\n"]) {
    assert.equal(withoutBlock(withBlock(original, BLOCK)), original);
  }
  // The text comes back whole; a file that ended with no newline, or with a blank line, ends with one.
  assert.equal(withoutBlock(withBlock("# Rules", BLOCK)), "# Rules\n");
  assert.equal(withoutBlock(withBlock("# Rules\n\n", BLOCK)), "# Rules\n");
  assert.equal(withoutBlock(`# Rules\n\n${BLOCK}\n\n## After\n`), "# Rules\n\n## After\n");
  assert.equal(withoutBlock(`${BLOCK}\n\n## After\n`), "## After\n");
  assert.equal(withoutBlock("# Rules\n"), "# Rules\n", "no block: unchanged");
  assert.equal(withoutBlock(`\uFEFF${BLOCK}\n\n## After\n`), "\uFEFF## After\n", "a byte order mark is no text above");
});

/** A block `loom instructions sync` generated: setup writes nothing below it. */
const SYNC = [
  "<!-- loom-sync: generated from AGENTS.md (sha256:3f2a9c1e7b4d); edit AGENTS.md, then run loom instructions sync -->",
  "# Repository rules",
  "",
  "Use tabs here.",
  "<!-- loom-sync: end -->",
].join("\n");

test("withBlock puts a missing block above a block loom instructions sync generated, and withoutBlock undoes it", () => {
  const crlf = (t) => t.replaceAll("\n", "\r\n");
  const cases = [
    [`# Rules\n\n${SYNC}\n`, `# Rules\n\n${BLOCK}\n\n${SYNC}\n`],
    [`${SYNC}\n`, `${BLOCK}\n\n${SYNC}\n`],
    [crlf(`# Rules\n\n${SYNC}\n`), crlf(`# Rules\n\n${BLOCK}\n\n${SYNC}\n`)],
    [`\uFEFF${SYNC}\n`, `\uFEFF${BLOCK}\n\n${SYNC}\n`],
  ];
  for (const [original, written] of cases) {
    assert.equal(withBlock(original, BLOCK), written);
    assert.equal(withBlock(written, BLOCK), written, "a second write changes nothing");
    assert.equal(withoutBlock(written), original);
  }
  // A blank line parts the two blocks and the text above them; the one above stays after a removal.
  assert.equal(withBlock(`# Rules\n${SYNC}\n`, BLOCK), `# Rules\n\n${BLOCK}\n\n${SYNC}\n`);
  assert.equal(withoutBlock(withBlock(`# Rules\n${SYNC}\n`, BLOCK)), `# Rules\n\n${SYNC}\n`);
  // A block below the generated one, where an older plugin put it, is replaced where it is.
  assert.equal(withBlock(`# Rules\n\n${SYNC}\n\n${OLD}\n`, BLOCK), `# Rules\n\n${SYNC}\n\n${BLOCK}\n`);
  // A header line inside a code fence counts, as the sync command counts it.
  const fenced = (t) => `# Rules\n\n\`\`\`md\n${t}\n\`\`\`\n`;
  assert.equal(withBlock(fenced(SYNC), BLOCK), fenced(`\n${BLOCK}\n\n${SYNC}`));
  // A header with no end after it is no generated block: the sync command calls that file malformed.
  const [header, end] = [SYNC.split("\n")[0], SYNC.split("\n").at(-1)];
  assert.equal(withBlock(fenced(header), BLOCK), `${fenced(header)}\n${BLOCK}\n`);
  // Nor is a header with placeholders, as a fenced example of the format has: the sync command finds no header.
  const placeholder = header.replace("AGENTS.md (sha256:3f2a9c1e7b4d)", "{source} (sha256:{digest})");
  const example = fenced(`${placeholder}\n${end}`);
  assert.equal(withBlock(example, BLOCK), `${example}\n${BLOCK}\n`);
  // Nor is a header that follows text on its line: a line starts only after a line feed.
  for (const midLine of [`Sync writes ${SYNC}\n`, `# Rules\r${SYNC}\n`, `# Rules\u2028${SYNC}\n`]) {
    assert.equal(withBlock(midLine, BLOCK), `${midLine}\n${BLOCK}\n`);
  }
  // Nor is a header whose source holds a character that Python's or JavaScript's `\s` holds.
  for (const space of ["\x1c", "\x85", "\uFEFF"]) {
    const spaced = `${SYNC.replace("from AGENTS.md", `from AGENTS${space}.md`)}\n`;
    assert.equal(withBlock(spaced, BLOCK), `${spaced}\n${BLOCK}\n`);
  }
  // Nor is a block in a file with a second header or a second end, or a header line that holds the end:
  // the sync command calls each file malformed, and setup writes nothing into a quote of the header.
  for (const malformed of [
    `${fenced(header)}\n${SYNC}\n`,
    `Sync ends with \`${end}\`.\n\n${SYNC}\n`,
    `${header} ${end}\n`,
  ]) {
    assert.equal(withBlock(malformed, BLOCK), `${malformed}\n${BLOCK}\n`);
  }
});

test("blockState tells the current block from an older one and from none", () => {
  assert.equal(blockState(""), "missing");
  assert.equal(blockState("# Rules\n"), "missing");
  assert.equal(blockState(withBlock("# Rules\n", BLOCK)), "current");
  assert.equal(blockState(withBlock("# Rules\n", OLD)), "outdated");
  // A formatter that re-wraps the lines has not changed the block.
  const wrapped = withBlock("# Rules\n", BLOCK).replace(/ (only|callers|check) /g, "\n  $1 ");
  assert.notEqual(wrapped, withBlock("# Rules\n", BLOCK));
  assert.equal(blockState(wrapped), "current");
});

/** The block an older plugin wrote where prompts got the index's pointers. */
const POINTED = [
  "<!-- loom:start (managed by Loom setup: edits here are overwritten) -->",
  "",
  "## Loom",
  "",
  "- Loom's code pointers come with a prompt: paths and line ranges to read.",
  "- Call `loom_code_search` only when none came or none fits.",
  "- `loom_code_edit_context` with `names` (`symbol` or `path:symbol`) reads two or more definitions you can name, and their tests, in one call.",
  "- The index holds committed code: check what it returns against the files.",
  "",
  "<!-- loom:end -->",
].join("\n");

test("where prompts get pointers a checkout holds no block: none is not missing, and one is named for removal", () => {
  const pointed = (root, shared) =>
    setupNotice(root, { client: "claude-code", tmp: scratch(), pointers: true, shared });
  // Nothing written yet, and a file of the team's own: nothing to say, in a session or the status check.
  const root = scratch();
  const file = path.join(root, "CLAUDE.md");
  assert.equal(pointed(root), "");
  assert.deepEqual(instructionStatus(root, "claude-code", true), { file, state: "none", client: "claude-code" });
  const rules = "# House rules\n\nUse tabs.\n";
  fs.writeFileSync(file, rules);
  assert.equal(pointed(root), "");
  assert.equal(pointed(root, true), "");
  // The same checkout with the pointers off is one to set up.
  assert.match(setupNotice(root, { client: "claude-code", tmp: scratch() }), /has no Loom instruction block/);

  // A block an earlier setup wrote, of either wording: named once, with the command that removes it.
  for (const block of [POINTED, BLOCK]) {
    fs.writeFileSync(file, `${rules}\n${block}\n\n## After\n\nKept.\n`);
    const said = pointed(root);
    assert.equal(
      said,
      `Loom: ${file} holds a Loom instruction block, which a checkout whose prompts get Loom's code pointers ` +
        "does not need; `/clickhouse-loom:loom-setup` shows how to remove it. Tell the user once.",
    );
    assert.equal(instructionStatus(root, "claude-code", true).state, "unneeded");
  }
  // Under `auto` the file is shared with checkouts whose prompts get no pointers: their current block stays,
  // and the older pointers text, which no checkout needs, does not.
  assert.equal(pointed(root, true), "");
  assert.equal(instructionStatus(root, "claude-code", true, true).state, "current");
  fs.writeFileSync(file, `${rules}\n${POINTED}\n`);
  assert.match(pointed(root, true), /`\/clickhouse-loom:loom-setup` shows how to remove it/);
  // Without pointers that text is an older plugin's: one to update.
  assert.equal(blockState(fs.readFileSync(file, "utf8")), "outdated");
  assert.match(
    setupNotice(root, { client: "claude-code", tmp: scratch() }),
    /`\/clickhouse-loom:loom-setup` shows the current one/,
  );
  assert.deepEqual(apply(root, { client: "claude-code" }), { file, action: "updated" });
  assert.equal(fs.readFileSync(file, "utf8"), `${rules}\n${BLOCK}\n`);

  // A CLAUDE.md that holds only the block beside the repository's AGENTS.md keeps that file unread, with
  // pointers too: named under `auto` as well, and the removal empties it.
  const beside = scratch();
  const alone = path.join(beside, "CLAUDE.md");
  fs.writeFileSync(path.join(beside, "AGENTS.md"), rules);
  fs.writeFileSync(alone, `${BLOCK}\n`);
  assert.equal(instructionStatus(beside, "claude-code", true, true).state, "unneeded");
  assert.deepEqual(apply(beside, { client: "claude-code", remove: true }), {
    file: alone,
    action: "removed",
    emptied: true,
  });
  assert.equal(fs.readFileSync(alone, "utf8"), "");
  assert.equal(fs.readFileSync(path.join(beside, "AGENTS.md"), "utf8"), rules);
  assert.equal(instructionStatus(beside, "claude-code", true, true).state, "none");
});

test("setupPointers: what the last session saved, else the environment's pointers setting, else auto", () => {
  assert.equal(setupPointers({}), "auto");
  assert.equal(setupPointers({ LOOM_PROMPT_PACK: "on" }), "on");
  assert.equal(setupPointers({ LOOM_PROMPT_PACK: "off" }), "off");
  // The switch that silences a prompt's context is not the block's: the block is a committed file.
  assert.equal(setupPointers({ LOOM_PROMPT_PACK: "on", LOOM_PROMPT_CONTEXT: "off" }), "on");
  assert.equal(setupPointers({ LOOM_PROMPT_CONTEXT: "off" }), "auto");
  // The options reach a hook, never the shell setup runs in: the saved answer stands.
  assert.equal(setupPointers({}, "on"), "on");
  assert.equal(setupPointers({ LOOM_PROMPT_PACK: "on" }, "off"), "off");
  assert.equal(setupPointers({ LOOM_PROMPT_PACK: "on" }, "auto"), "auto");
});

test("promptsGetPointers: prompts get pointers under on, and under auto where the checkout's own repository is indexed, in an index that is ready", () => {
  const own = { indexed: true, own: true };
  const other = { indexed: true, own: false };
  // No lookup, and one the server did not answer.
  const unknown = [null, { indexed: false, unresolved: true }];
  for (const entry of [own, other, ...unknown]) assert.equal(promptsGetPointers("on", entry), true);
  assert.equal(promptsGetPointers("auto", own), true);
  assert.equal(promptsGetPointers("auto", { ...own, stage: "ready", searchable: true }), true);
  for (const entry of [other, ...unknown]) assert.equal(promptsGetPointers("auto", entry), false);
  for (const entry of [own, other, ...unknown]) assert.equal(promptsGetPointers("off", entry), false);
  // An index still being built, or one whose first index stopped: false under either setting.
  const unready = [
    { stage: "queued" },
    { stage: "embedding", searchable: false },
    { searchable: false },
    { stage: "error" },
  ];
  for (const standing of unready) {
    for (const setting of ["on", "auto"]) {
      assert.equal(promptsGetPointers(setting, { ...own, ...standing }), false, JSON.stringify([setting, standing]));
    }
  }
});

test("a start marker that lost its end marker never takes the text after it into the block", () => {
  const mine = "## Mine\n\nMy own rules, written by hand.\n";
  const orphan = `# Rules\n\n${BLOCK.replace("\n<!-- loom:end -->", "")}\n${mine}`;
  // The match stops at a second start marker: only the whole block is replaced or removed.
  const two = `${orphan}\n${OLD}\n`;
  assert.equal(withBlock(two, BLOCK), `${orphan}\n${BLOCK}\n`);
  assert.equal(withoutBlock(two), orphan);
  assert.equal(blockState(orphan), "missing");

  // Setup stops and names the file, which stays byte for byte, on a write, a second write and a removal.
  const root = scratch();
  const file = path.join(root, "CLAUDE.md");
  const stops = (text, remove) => {
    fs.writeFileSync(file, text);
    assert.throws(
      () => apply(root, { client: "claude-code", remove }),
      (e) => e.message.startsWith(`${file} holds a Loom marker without its pair`),
    );
    assert.equal(fs.readFileSync(file, "utf8"), text);
  };
  // A start marker without its `-->` is a marker too, and never borrows a later
  // one's: the person's own mention of the marker ahead of a whole block, and a
  // block that lost both that `-->` and its end line.
  const mention = `Leave everything after the \`<!-- loom:start\` line alone.\n\n${mine}\n`;
  const cut = `# Rules\n\n${BLOCK.replace(" -->\n", "\n").replace("\n<!-- loom:end -->", "")}\n\n${mine}`;
  assert.equal(withoutBlock(`${mention}${BLOCK}\n`), mention.slice(0, -1));
  assert.equal(withBlock(`${mention}${OLD}\n`, BLOCK), `${mention}${BLOCK}\n`);
  for (const text of [
    orphan,
    two,
    `# Rules\n\n<!-- loom:end -->\n\n${mine}`,
    `${mention}${BLOCK}\n`,
    `${mention}${OLD}\n`,
    cut,
    `${cut}\n${OLD}\n`,
  ]) {
    stops(text, false);
    stops(text, false);
    stops(text, true);
  }
  const r = setup(root);
  assert.equal(r.status, 1);
  assert.match(
    r.stderr,
    /^loom: could not change the instruction file: .*CLAUDE\.md holds a Loom marker without its pair/,
  );
  // Without --write the run stops the same way and prints no change.
  const shown = setup(root, [], {}, scratch(), { print: true });
  assert.deepEqual([shown.status, shown.stdout], [1, ""]);
  assert.match(shown.stderr, /^loom: setup stopped: .*CLAUDE\.md holds a Loom marker without its pair/);
});

test("the block goes in the file the agent reads, and stays in the one that holds it", () => {
  const root = scratch();
  const [claude, nested, agents] = ["CLAUDE.md", path.join(".claude", "CLAUDE.md"), "AGENTS.md"].map((f) =>
    path.join(root, f),
  );
  assert.equal(instructionFile(root, "claude-code"), claude);
  assert.equal(instructionFile(root, "codex"), agents);
  // Claude Code reads AGENTS.md where no CLAUDE.md holds text: a CLAUDE.md with text beside it would end that.
  fs.writeFileSync(agents, "# Rules\n");
  assert.equal(instructionFile(root, "claude-code"), agents);
  fs.rmSync(agents);
  // A repository that keeps its instructions under .claude/ gets no second file at the root.
  fs.mkdirSync(path.dirname(nested));
  fs.writeFileSync(nested, "# Rules\n");
  assert.equal(instructionFile(root, "claude-code"), nested);
  fs.writeFileSync(nested, "@../AGENTS.md\n");
  assert.equal(instructionFile(root, "claude-code"), agents);
  fs.writeFileSync(claude, "@AGENTS.md\n\n## Claude Code\n");
  assert.equal(instructionFile(root, "claude-code"), agents);
  // The line is read by one rule in every file: a path with `./` names the same file, and a line inside a
  // fenced code block imports nothing, as Claude Code reads it.
  fs.writeFileSync(claude, "# Rules\n  @./AGENTS.md\n");
  assert.equal(instructionFile(root, "claude-code"), agents);
  for (const fence of ["```", "~~~"]) {
    fs.writeFileSync(claude, `An import is a line like this:\n${fence}markdown\n@AGENTS.md\n${fence}\n`);
    assert.equal(instructionFile(root, "claude-code"), claude);
    fs.writeFileSync(claude, `${fence}\nmake test\n${fence}\n@AGENTS.md\n`);
    assert.equal(instructionFile(root, "claude-code"), agents);
  }
  // The import names an AGENTS.md by its path from the CLAUDE.md's folder.
  fs.writeFileSync(claude, "@.claude/AGENTS.md\n");
  assert.equal(instructionFile(root, "claude-code"), path.join(root, ".claude", "AGENTS.md"));
  // A block already in a file Claude Code reads stays where it is.
  fs.writeFileSync(nested, withBlock("# Rules\n", BLOCK));
  assert.equal(instructionFile(root, "claude-code"), nested);
  fs.writeFileSync(claude, withBlock("@AGENTS.md\n", BLOCK));
  assert.equal(instructionFile(root, "claude-code"), claude);
  // AGENTS.md that CLAUDE.md does not import is Codex's: Claude Code never reads its block.
  fs.rmSync(nested);
  fs.writeFileSync(claude, "# Rules\n");
  fs.writeFileSync(agents, `${BLOCK}\n`);
  assert.equal(instructionFile(root, "claude-code"), claude);
});

test("applyInstructions creates, leaves, updates and removes; a file it emptied stays", () => {
  const root = scratch();
  const file = path.join(root, "CLAUDE.md");
  const opts = { client: "claude-code" };
  assert.deepEqual(apply(root, opts), { file, action: "written" });
  assert.equal(fs.readFileSync(file, "utf8"), `${BLOCK}\n`);
  assert.equal(apply(root, opts).action, "unchanged");
  fs.writeFileSync(file, `${OLD}\n`);
  assert.equal(apply(root, opts).action, "updated");
  assert.equal(fs.readFileSync(file, "utf8"), `${BLOCK}\n`);
  assert.deepEqual(apply(root, { ...opts, remove: true }), {
    file,
    action: "removed",
    emptied: true,
  });
  assert.equal(fs.readFileSync(file, "utf8"), "");
  assert.equal(apply(root, { ...opts, remove: true }).action, "absent");

  fs.writeFileSync(file, "# House rules\n\nUse tabs.\n");
  apply(root, opts);
  assert.equal(fs.readFileSync(file, "utf8"), `# House rules\n\nUse tabs.\n\n${BLOCK}\n`);
  apply(root, { ...opts, remove: true });
  assert.equal(fs.readFileSync(file, "utf8"), "# House rules\n\nUse tabs.\n");
});

test("applyInstructions writes the block above the generated block of a CLAUDE.md", () => {
  const root = scratch();
  const file = path.join(root, "CLAUDE.md");
  const opts = { client: "claude-code" };
  const original = `# House rules\n\nUse tabs.\n\n${SYNC}\n`;
  fs.writeFileSync(file, original);
  assert.deepEqual(apply(root, opts), { file, action: "written", aboveGenerated: true });
  assert.equal(fs.readFileSync(file, "utf8"), `# House rules\n\nUse tabs.\n\n${BLOCK}\n\n${SYNC}\n`);
  // A generated block on the first line after a byte order mark: the printed line says where the block goes.
  const marked = scratch();
  execFileSync("git", ["init", "-q"], { cwd: marked });
  const markedFile = path.join(marked, "CLAUDE.md");
  fs.writeFileSync(markedFile, `\uFEFF${SYNC}\n`);
  assert.deepEqual(applyInstructions(marked, opts), [{ file: markedFile, action: "written", aboveGenerated: true }]);
  assert.equal(
    setup(marked, [], { LOOM_MODE: "code" }, scratch(), { print: true }).stdout,
    `loom: add the Loom block below to ${markedFile}, above its \`<!-- loom-sync: generated from\` line, not at ` +
      `its end\n${UNWRITTEN}\n${BLOCK}\n`,
  );
  assert.equal(fs.readFileSync(markedFile, "utf8"), `\uFEFF${SYNC}\n`, "printed");
  assert.equal(apply(root, opts).action, "unchanged");
  assert.deepEqual(apply(root, { ...opts, remove: true }), { file, action: "removed" });
  assert.equal(fs.readFileSync(file, "utf8"), original);
});

const RULES = "# Repository rules\n\nUse tabs here.\n";

/** Every file under `root` with its text, by path with `/`. */
function tree(root, dir = "") {
  return Object.fromEntries(
    fs
      .readdirSync(path.join(root, dir), { withFileTypes: true })
      .flatMap((e) =>
        e.isDirectory()
          ? Object.entries(tree(root, `${dir}${e.name}/`))
          : [[`${dir}${e.name}`, fs.readFileSync(path.join(root, dir, e.name), "utf8")]],
      )
      .sort(([a], [b]) => a.localeCompare(b)),
  );
}

/** A checkout holding `files`, two folders down a scratch folder: a name
 *  under `../` is a file of a folder above the checkout. */
function plant(files) {
  const root = path.join(scratch(), "above", "checkout");
  fs.mkdirSync(root, { recursive: true });
  for (const [name, text] of Object.entries(files)) {
    fs.mkdirSync(path.dirname(path.join(root, name)), { recursive: true });
    fs.writeFileSync(path.join(root, name), text);
  }
  return root;
}

/** The checkout's files and, under `../`, those of the two folders above it. */
function planted(root) {
  const top = path.resolve(root, "../..");
  const name = (file) => path.relative(root, path.join(top, file)).split(path.sep).join("/");
  return Object.fromEntries(Object.entries(tree(top)).map(([file, text]) => [name(file), text]));
}

/** The files of a person's own that make Claude Code leave a checkout's
 *  AGENTS.md unread, when they hold text. */
const UNREAD_FOR = ["CLAUDE.local.md", "../CLAUDE.md", "../.claude/CLAUDE.md", "../CLAUDE.local.md", "../../CLAUDE.md"];

/** The texts Claude Code loads as a checkout's instructions, one for each
 *  file, by the rule its own listing of loaded files shows in a scratch
 *  checkout (client 2.1.333): CLAUDE.md at the root and under `.claude/` and
 *  CLAUDE.local.md at the root, each with the files it imports by a line
 *  `@<path from its folder>` outside a fenced code block, and CLAUDE.md, `.claude/CLAUDE.md` and
 *  CLAUDE.local.md in the folders above; where none of them holds text
 *  outside HTML comments, AGENTS.md at the root and under `.claude/`. */
function claudeCodeReads(root) {
  const files = planted(root);
  const held = (names) => names.filter((f) => (files[f] || "").replace(/<!--[\s\S]*?-->/g, "").trim());
  const claude = held([...UNREAD_FOR.slice(1), "CLAUDE.md", ".claude/CLAUDE.md", "CLAUDE.local.md"]);
  if (!claude.length) return held(["AGENTS.md", ".claude/AGENTS.md"]).map((f) => files[f]);
  // A path from a folder above the checkout names the checkout's folder: `plant` calls it `checkout`.
  const imported = (f) =>
    [...files[f].replace(/^(`{3,}|~{3,}).*\n[\s\S]*?^\1.*$/gm, "").matchAll(/^@(\S+)[^\S\n]*$/gm)]
      .map(([, to]) => files[path.posix.join(path.posix.dirname(f), to).replace(/^\.\.\/checkout\//, "")] || "")
      .join("");
  return claude.map((f) => files[f] + imported(f));
}

test("setup leaves the repository's own instructions among the files Claude Code reads, in every layout", () => {
  const opts = { client: "claude-code" };
  const layouts = [
    // [the layout, the repository's files, the file that gets the block, the step (`kind`), the files afterwards]
    ["AGENTS.md alone", { "AGENTS.md": RULES }, "AGENTS.md", "written", { "AGENTS.md": `${RULES}\n${BLOCK}\n` }],
    [
      "AGENTS.md under .claude/ alone",
      { ".claude/AGENTS.md": RULES },
      ".claude/AGENTS.md",
      "written",
      { ".claude/AGENTS.md": `${RULES}\n${BLOCK}\n` },
    ],
    ["CLAUDE.md alone", { "CLAUDE.md": RULES }, "CLAUDE.md", "written", { "CLAUDE.md": `${RULES}\n${BLOCK}\n` }],
    [
      "both, CLAUDE.md with the repository's text",
      { "AGENTS.md": "# For another agent\n", "CLAUDE.md": RULES },
      "CLAUDE.md",
      "written",
      { "AGENTS.md": "# For another agent\n", "CLAUDE.md": `${RULES}\n${BLOCK}\n` },
    ],
    ["neither", {}, "CLAUDE.md", "written", { "CLAUDE.md": `${BLOCK}\n` }],
    // Setup deletes no file: the CLAUDE.md stays, empty.
    [
      "a CLAUDE.md that an earlier setup created beside AGENTS.md",
      { "AGENTS.md": RULES, "CLAUDE.md": `${BLOCK}\n` },
      "AGENTS.md",
      "cleared",
      { "AGENTS.md": `${RULES}\n${BLOCK}\n`, "CLAUDE.md": "" },
    ],
    [
      "that CLAUDE.md beside an AGENTS.md that holds the block",
      { "AGENTS.md": `${RULES}\n${BLOCK}\n`, "CLAUDE.md": `${OLD}\n` },
      "AGENTS.md",
      "cleared",
      { "AGENTS.md": `${RULES}\n${BLOCK}\n`, "CLAUDE.md": "" },
    ],
    // A CLAUDE.md without text, or with comments alone, does not end the reading of AGENTS.md; a block written
    // into it would.
    ...["", " \n", "<!-- Rules: see AGENTS.md -->\n"].map((blank) => [
      `AGENTS.md beside a CLAUDE.md that holds ${JSON.stringify(blank)}`,
      { "AGENTS.md": RULES, "CLAUDE.md": blank },
      "AGENTS.md",
      "written",
      { "AGENTS.md": `${RULES}\n${BLOCK}\n`, "CLAUDE.md": blank },
    ]),
    [
      "AGENTS.md beside files of the person's own that hold no text",
      { "AGENTS.md": RULES, "CLAUDE.local.md": "", "../CLAUDE.md": "\n" },
      "AGENTS.md",
      "written",
      { "AGENTS.md": `${RULES}\n${BLOCK}\n`, "CLAUDE.local.md": "", "../CLAUDE.md": "\n" },
    ],
    // A file of the person's own that imports AGENTS.md has the client read it: setup adds no CLAUDE.md, which
    // would load it a second time.
    ...[
      ["CLAUDE.local.md", "@AGENTS.md"],
      ["CLAUDE.local.md", "Mine.\n@./AGENTS.md  "],
      ["../CLAUDE.md", "Mine.\n\n@checkout/AGENTS.md"],
    ].map(([mine, text]) => [
      `AGENTS.md that ${mine} imports with ${JSON.stringify(text)}`,
      { "AGENTS.md": RULES, [mine]: `${text}\n` },
      "AGENTS.md",
      "written",
      { "AGENTS.md": `${RULES}\n${BLOCK}\n`, [mine]: `${text}\n` },
    ]),
    // A line inside a fenced code block imports nothing, so that file keeps AGENTS.md unread.
    ...["```", "~~~"].map((fence) => [
      `AGENTS.md that a CLAUDE.local.md names only inside a ${fence} block`,
      { "AGENTS.md": RULES, "CLAUDE.local.md": `Mine.\n${fence}\n@AGENTS.md\n${fence}\n` },
      "AGENTS.md",
      "imports",
      {
        "AGENTS.md": `${RULES}\n${BLOCK}\n`,
        "CLAUDE.local.md": `Mine.\n${fence}\n@AGENTS.md\n${fence}\n`,
        "CLAUDE.md": "@AGENTS.md\n",
      },
    ]),
    [
      "AGENTS.md that one file of the person's own imports and another does not",
      { "AGENTS.md": RULES, "CLAUDE.local.md": "@AGENTS.md\n", "../CLAUDE.md": "Mine.\n" },
      "AGENTS.md",
      "written",
      { "AGENTS.md": `${RULES}\n${BLOCK}\n`, "CLAUDE.local.md": "@AGENTS.md\n", "../CLAUDE.md": "Mine.\n" },
    ],
    // A file of the person's own keeps AGENTS.md unread: the block goes there all the same, as on a machine
    // without that file, and the root's CLAUDE.md gets the line that imports it, which both machines read.
    ...UNREAD_FOR.flatMap((mine) =>
      [
        ["AGENTS.md", { "AGENTS.md": RULES }],
        ["AGENTS.md that holds the block", { "AGENTS.md": `${RULES}\n${BLOCK}\n` }],
        ["AGENTS.md beside a CLAUDE.md that holds only the block", { "AGENTS.md": RULES, "CLAUDE.md": `${BLOCK}\n` }],
      ].map(([layout, files]) => [
        `${layout}, which Claude Code leaves unread for ${mine}`,
        { ...files, [mine]: "Mine.\n" },
        "AGENTS.md",
        "imports",
        { "AGENTS.md": `${RULES}\n${BLOCK}\n`, [mine]: "Mine.\n", "CLAUDE.md": "@AGENTS.md\n" },
      ]),
    ),
    [
      "AGENTS.md under .claude/, left unread for a CLAUDE.md above the checkout",
      { ".claude/AGENTS.md": RULES, "../CLAUDE.md": "Mine.\n" },
      ".claude/AGENTS.md",
      "imports",
      { ".claude/AGENTS.md": `${RULES}\n${BLOCK}\n`, "../CLAUDE.md": "Mine.\n", "CLAUDE.md": "@.claude/AGENTS.md\n" },
    ],
    [
      "AGENTS.md left unread beside a CLAUDE.md that holds a comment: the import goes after it",
      { "AGENTS.md": RULES, "CLAUDE.md": "<!-- Rules: see AGENTS.md -->\n", "../CLAUDE.md": "Mine.\n" },
      "AGENTS.md",
      "imports",
      {
        "AGENTS.md": `${RULES}\n${BLOCK}\n`,
        "CLAUDE.md": "<!-- Rules: see AGENTS.md -->\n@AGENTS.md\n",
        "../CLAUDE.md": "Mine.\n",
      },
    ],
  ];
  for (const [layout, files, holder, action, after] of layouts) {
    const root = plant(files);
    const before = claudeCodeReads(root);
    const file = path.join(root, holder);
    const done = apply(root, opts);
    assert.deepEqual({ file: done.file, action: kind(done) }, { file, action }, layout);
    assert.deepEqual(planted(root), after, layout);
    const read = claudeCodeReads(root);
    assert.ok(read.join("").includes(BLOCK), `${layout}: the block is read`);
    // Setup takes the repository's text out of no session, and a move or an import brings it in.
    if (action === "cleared" || action === "imports" || before.join("").includes(RULES))
      assert.ok(read.join("").includes(RULES), `${layout}: the repository's text is read`);
    for (const text of action === "written" ? before : [])
      assert.ok(
        read.some((t) => t.startsWith(text)),
        `${layout}: what was read before still is`,
      );
    assert.deepEqual(apply(root, opts), { file, action: "unchanged" }, `${layout}: a second run`);
    assert.deepEqual(instructionStatus(root, "claude-code"), { file, state: "current", client: "claude-code" }, layout);
    assert.equal(apply(root, { ...opts, remove: true }).action, "removed", layout);
    // Removal leaves the person's text alone, in the files Claude Code reads without setup, and the line that
    // imports AGENTS.md, which a person may have written. A file it leaves with nothing else stays, empty.
    const rest = withoutBlock(after[holder]);
    assert.deepEqual(planted(root), { ...after, [holder]: rest.trim() ? rest : "" }, layout);
  }
});

test("one committed tree gets one answer on a machine with a CLAUDE.md above the checkout and on one without, and neither setup undoes the other's", () => {
  const opts = { client: "claude-code" };
  const trees = [
    { "AGENTS.md": RULES },
    { ".claude/AGENTS.md": RULES },
    { "AGENTS.md": `${RULES}\n${BLOCK}\n` },
    // What an earlier setup left on either machine.
    { "AGENTS.md": RULES, "CLAUDE.md": `${BLOCK}\n` },
    { "AGENTS.md": RULES, "CLAUDE.md": "" },
    { "AGENTS.md": RULES, "CLAUDE.md": "<!-- Rules: see AGENTS.md -->\n" },
    { "AGENTS.md": `${RULES}\n${BLOCK}\n`, "CLAUDE.md": "@AGENTS.md\n" },
    { "AGENTS.md": "# For another agent\n", "CLAUDE.md": RULES },
    { "CLAUDE.md": RULES },
    {},
  ];
  for (const committed of trees) {
    for (const first of [true, false]) {
      const layout = JSON.stringify(committed);
      const root = plant(committed);
      const mine = path.resolve(root, "../CLAUDE.md");
      /** The checkout as the machine whose person keeps a CLAUDE.md above it (`own`) has it, or as the other. */
      const on = (own) => (own ? fs.writeFileSync(mine, "Mine.\n") : fs.rmSync(mine, { force: true }));
      const status = (own) => (on(own), instructionStatus(root, "claude-code"));
      assert.equal(status(true).file, status(false).file, `${layout}: the status check names one file`);
      // Setup on one machine, then, as after a commit and a pull, on the other.
      on(first);
      const { file } = apply(root, opts);
      on(!first);
      assert.equal(apply(root, opts).file, file, `${layout}: setup names one file`);
      // The layout both have run on stays: neither machine's check asks for a run, and a run changes nothing.
      const settled = tree(root);
      for (const own of [first, !first]) {
        assert.deepEqual(status(own), { file, state: "current", client: "claude-code" }, layout);
        assert.deepEqual(apply(root, opts), { file, action: "unchanged" }, layout);
        assert.ok(claudeCodeReads(root).join("").includes(BLOCK), `${layout}: the block is read`);
      }
      on(false);
      assert.deepEqual(tree(root), settled, layout);
      // Removal finds the block on either machine.
      on(first);
      // The file setup created for the block in an empty tree stays, empty, and the removal says so.
      const created = Object.keys(committed).length ? {} : { emptied: true };
      assert.deepEqual(apply(root, { ...opts, remove: true }), { file, action: "removed", ...created }, layout);
    }
  }
});

test("a current block in an AGENTS.md this machine leaves unread: the checks say so, setup adds the CLAUDE.md that imports it", () => {
  const root = plant({ "AGENTS.md": `${RULES}\n${BLOCK}\n`, "../.claude/CLAUDE.md": "Mine.\n" });
  const [claude, agents] = ["CLAUDE.md", "AGENTS.md"].map((f) => path.join(root, f));
  assert.deepEqual(claudeCodeReads(root), ["Mine.\n"], "the block reaches no session");
  const because = path.join(path.dirname(root), ".claude", "CLAUDE.md");
  assert.deepEqual(instructionStatus(root, "claude-code"), {
    file: agents,
    state: "unread",
    client: "claude-code",
    because,
  });
  assert.equal(
    setupNotice(root, { client: "claude-code", tmp: scratch() }),
    `Loom: ${agents} holds the Loom instruction block, and Claude Code does not read that file on this machine, ` +
      `where ${because} holds text; ` +
      "`/clickhouse-loom:loom-setup` shows the line that imports it, for the root's CLAUDE.md. Tell the user once.",
  );
  assert.equal(fs.existsSync(claude), false, "the notice changes no file");
  // Codex reads AGENTS.md whatever is above the checkout.
  assert.equal(instructionStatus(root, "codex").state, "current");
  assert.deepEqual(apply(root, { client: "codex" }), { file: agents, action: "unchanged" });
  assert.equal(fs.existsSync(claude), false);
  assert.deepEqual(apply(root, { client: "claude-code" }), {
    file: agents,
    action: "unchanged",
    imports: { importer: claude, line: "@AGENTS.md", because },
  });
  assert.equal(fs.readFileSync(claude, "utf8"), "@AGENTS.md\n");
  assert.deepEqual(claudeCodeReads(root), ["Mine.\n", `@AGENTS.md\n${RULES}\n${BLOCK}\n`]);
  // A file of the person's own that imports AGENTS.md has the client read it: the block is current there.
  fs.rmSync(claude);
  fs.writeFileSync(path.join(root, "CLAUDE.local.md"), "@AGENTS.md\n");
  assert.equal(instructionStatus(root, "claude-code").state, "current");
  assert.deepEqual(apply(root, { client: "claude-code" }), { file: agents, action: "unchanged" });
  assert.equal(fs.existsSync(claude), false);
});

test("a .claude/CLAUDE.md that held only the block stays, empty, where the root's CLAUDE.md takes the import line", () => {
  const root = plant({
    "AGENTS.md": RULES,
    "CLAUDE.local.md": "Mine.\n",
    ".claude/CLAUDE.md": `${BLOCK}\n`,
  });
  const [claude, dotClaude, agents, local] = ["CLAUDE.md", ".claude/CLAUDE.md", "AGENTS.md", "CLAUDE.local.md"].map(
    (f) => path.join(root, f),
  );
  assert.deepEqual(apply(root, { client: "claude-code" }), {
    file: agents,
    action: "written",
    cleared: dotClaude,
    imports: { importer: claude, line: "@AGENTS.md", because: local },
  });
  assert.deepEqual(
    [claude, dotClaude, agents].map((f) => fs.readFileSync(f, "utf8")),
    ["@AGENTS.md\n", "", `${RULES}\n${BLOCK}\n`],
  );
});

test("a CLAUDE.md that holds only the block beside AGENTS.md: the checks say AGENTS.md is not read, setup moves the block", () => {
  const root = plant({ "AGENTS.md": RULES, "CLAUDE.md": `${BLOCK}\n` });
  const [claude, agents] = ["CLAUDE.md", "AGENTS.md"].map((f) => path.join(root, f));
  assert.deepEqual(claudeCodeReads(root), [`${BLOCK}\n`], "the repository's text reaches no session");
  assert.deepEqual(instructionStatus(root, "claude-code"), { file: claude, state: "alone", client: "claude-code" });
  const tmp = scratch();
  const said = setupNotice(root, { client: "claude-code", tmp });
  assert.equal(
    said,
    `Loom: ${claude} holds only the Loom instruction block, so Claude Code reads it and not this repository's AGENTS.md; ` +
      "`/clickhouse-loom:loom-setup` shows how to move the block into AGENTS.md. Tell the user once.",
  );
  assert.equal(setupNotice(root, { client: "claude-code", tmp }), "", "said once");
  assert.deepEqual(tree(root), { "AGENTS.md": RULES, "CLAUDE.md": `${BLOCK}\n` }, "the notice changes no file");
  // Codex reads AGENTS.md whatever CLAUDE.md holds: its checks and setup leave CLAUDE.md alone.
  assert.equal(instructionStatus(root, "codex").state, "missing");

  // Removal takes the block out and leaves the file empty: AGENTS.md is read again.
  assert.deepEqual(apply(root, { client: "claude-code", remove: true }), {
    file: claude,
    action: "removed",
    emptied: true,
  });
  assert.deepEqual(tree(root), { "AGENTS.md": RULES, "CLAUDE.md": "" });

  // Setup moves the block: into AGENTS.md, and out of the CLAUDE.md, which stays.
  fs.writeFileSync(claude, `${BLOCK}\n`);
  assert.deepEqual(apply(root, { client: "claude-code" }), {
    file: agents,
    action: "written",
    cleared: claude,
  });
  assert.deepEqual(tree(root), { "AGENTS.md": `${RULES}\n${BLOCK}\n`, "CLAUDE.md": "" });
  assert.deepEqual(claudeCodeReads(root), [`${RULES}\n${BLOCK}\n`], "the repository's text is read again");

  // An AGENTS.md setup cannot change safely: both files stay as they were.
  const broken = `${RULES}\n<!-- loom:end -->\n`;
  fs.writeFileSync(agents, broken);
  fs.writeFileSync(claude, `${BLOCK}\n`);
  assert.throws(() => apply(root, { client: "claude-code" }), /AGENTS\.md holds a Loom marker without its pair/);
  assert.deepEqual(tree(root), { "AGENTS.md": broken, "CLAUDE.md": `${BLOCK}\n` });
});

test("a CLAUDE.md that links to AGENTS.md is that file: setup writes the block there once and imports nothing into it", (t) => {
  // AGENTS.md has no text yet, and a CLAUDE.local.md would keep it unread were the link another file.
  const root = plant({ "AGENTS.md": "", "CLAUDE.local.md": "Mine.\n" });
  const [claude, agents] = ["CLAUDE.md", "AGENTS.md"].map((f) => path.join(root, f));
  if (!linkFile("AGENTS.md", claude)) return t.skip("the system refuses a file symlink");
  const opts = { client: "claude-code" };
  assert.deepEqual(applyInstructions(root, opts), [{ file: agents, action: "written" }], "printed");
  assert.equal(fs.readFileSync(agents, "utf8"), "");
  assert.deepEqual(apply(root, opts), { file: agents, action: "written" });
  assert.equal(fs.readFileSync(agents, "utf8"), `${BLOCK}\n`);
  assert.ok(fs.lstatSync(claude).isSymbolicLink(), "the link stays a link");
  const again = apply(root, opts);
  assert.equal(again.action, "unchanged");
  assert.equal(fs.realpathSync(again.file), fs.realpathSync(agents), "the link or its target, one file");
});

test("a CLAUDE.md that is a hard link of AGENTS.md is that file too: setup writes the block once and imports nothing", (t) => {
  // AGENTS.md has no text yet, and a CLAUDE.local.md would keep it unread were the CLAUDE.md another file.
  const root = plant({ "AGENTS.md": "", "CLAUDE.local.md": "Mine.\n" });
  const [claude, agents] = ["CLAUDE.md", "AGENTS.md"].map((f) => path.join(root, f));
  if (!hardLink(agents, claude)) return t.skip("the system refuses a hard link");
  const opts = { client: "claude-code" };
  const step = { file: agents, action: "written", hardLinked: true };
  assert.deepEqual(applyInstructions(root, opts), [step], "printed");
  assert.equal(fs.readFileSync(agents, "utf8"), "");
  assert.deepEqual(apply(root, opts), step);
  assert.deepEqual(
    [agents, claude].map((f) => fs.readFileSync(f, "utf8")),
    [`${BLOCK}\n`, `${BLOCK}\n`],
  );
  assert.equal(apply(root, opts).action, "unchanged");
});

/** What to do about a block-only CLAUDE.md a link shares, which setup does not clear. */
const SHARED_BY_LINK =
  "setup does not clear a CLAUDE.md a link shares, since emptying it empties the file it shares too, so move the " +
  "block into that AGENTS.md and change the link yourself";
/** What setup says of such a file, `at` naming it with the file it shares. */
const sharedByLinkLine = (at, agents) =>
  `${at} holds only the Loom block, so Claude Code reads it and not ${agents}; ${SHARED_BY_LINK}`;

test("a CLAUDE.md that is a link to a file of the block alone is the person's layout: setup empties neither and says so", (t) => {
  const opts = { client: "claude-code" };
  for (const [planted, target, rules] of [
    [{ "AGENTS.md": `${BLOCK}\n`, ".claude/AGENTS.md": RULES }, "AGENTS.md", path.join(".claude", "AGENTS.md")],
    [{ "AGENTS.md": RULES, ".claude/AGENTS.md": `${BLOCK}\n` }, path.join(".claude", "AGENTS.md"), "AGENTS.md"],
  ]) {
    const root = plant(planted);
    const claude = path.join(root, "CLAUDE.md");
    const shadows = path.join(root, rules);
    if (!linkFile(target, claude)) return t.skip("the system refuses a file symlink");
    // Every line names the file the link shares, which emptying the CLAUDE.md would empty.
    const shared = fs.realpathSync(path.join(root, target));
    const at = `${claude} (through a symbolic link, in ${shared})`;
    const status = instructionStatus(root, "claude-code");
    assert.deepEqual(status, { file: claude, state: "linked", client: "claude-code", shadows, target: shared }, target);
    assert.equal(
      missingBlockMessage(status),
      `${at} holds only the Loom instruction block, so Claude Code reads it and not ${shadows}; ${SHARED_BY_LINK}`,
      target,
    );
    assert.equal(
      setupNotice(root, { client: "claude-code", tmp: scratch() }),
      `Loom: ${missingBlockMessage(status)}. Tell the user once.`,
      target,
    );
    const step = { file: claude, action: "unchanged", target: shared, shadows };
    assert.deepEqual(applyInstructions(root, opts), [step], target);
    assert.deepEqual(apply(root, opts), step, target);
    assert.equal(fs.readFileSync(path.join(root, target), "utf8"), `${BLOCK}\n`, target);
    assert.ok(fs.lstatSync(claude).isSymbolicLink(), target);
    for (const print of [true, false])
      assert.equal(
        setup(root, [], { LOOM_MODE: "code" }, scratch(), { print }).stdout,
        `loom: the Loom block is already current in ${claude}\nloom: ${sharedByLinkLine(at, shadows)}\n`,
        target,
      );
  }
  // Where prompts get pointers the block comes out of it, through the link, as from one setup clears, and the
  // line names the file the link names.
  const held = lookedUp(true);
  fs.writeFileSync(path.join(held.root, "AGENTS.md"), RULES);
  const dotfile = path.join(scratch(), "CLAUDE.md");
  fs.writeFileSync(dotfile, `${BLOCK}\n`);
  const claude = path.join(held.root, "CLAUDE.md");
  if (!linkFile(dotfile, claude)) return t.skip("the system refuses a file symlink");
  assert.equal(instructionStatus(held.root, "claude-code", true, true).state, "unneeded");
  assert.equal(
    setup(held.root, [], {}, held.tmp).stdout,
    "loom: `prompt_pack` is `auto` and Loom indexes this checkout's own repository, so this checkout needs no " +
      `block\nloom: removed the Loom block from ${claude} (through a symbolic link, in ${dotfile}), which stays, empty\n`,
  );
  assert.equal(fs.readFileSync(dotfile, "utf8"), "");
  assert.ok(fs.lstatSync(claude).isSymbolicLink(), "the link stays a link");
});

test("a linked block-only CLAUDE.md with an older block gets the current one through the link, and is not cleared", (t) => {
  const root = plant({ "AGENTS.md": RULES });
  const dotfile = path.join(scratch(), "CLAUDE.md");
  fs.writeFileSync(dotfile, `${OLD}\n`);
  const [claude, agents] = ["CLAUDE.md", "AGENTS.md"].map((f) => path.join(root, f));
  if (!linkFile(dotfile, claude)) return t.skip("the system refuses a file symlink");
  assert.equal(instructionStatus(root, "claude-code").state, "linked");
  const step = { file: claude, action: "updated", target: dotfile, shadows: agents };
  assert.deepEqual(applyInstructions(root, { client: "claude-code" }), [step], "printed");
  assert.equal(
    setup(root, [], { LOOM_MODE: "code" }).stdout,
    `loom: updated the Loom block in ${claude} (through a symbolic link, in ${dotfile})\n` +
      `loom: ${sharedByLinkLine(`${claude} (through a symbolic link, in ${dotfile})`, agents)}\n`,
  );
  assert.deepEqual(
    [dotfile, agents].map((f) => fs.readFileSync(f, "utf8")),
    [`${BLOCK}\n`, RULES],
  );
  assert.ok(fs.lstatSync(claude).isSymbolicLink(), "the link stays a link");
});

test("a CLAUDE.md under a linked .claude folder, or one an AGENTS.md links to, is the person's layout too", (t) => {
  const opts = { client: "claude-code" };
  const unchanged = (root, file, shadows, label, shared = {}) => {
    assert.deepEqual(
      instructionStatus(root, "claude-code"),
      { file, state: "linked", client: "claude-code", shadows, ...shared },
      label,
    );
    assert.deepEqual(applyInstructions(root, opts), [{ file, action: "unchanged", ...shared, shadows }], label);
    assert.deepEqual(apply(root, opts), { file, action: "unchanged", ...shared, shadows }, label);
    assert.equal(fs.readFileSync(file, "utf8"), `${BLOCK}\n`, label);
  };
  // A .claude folder that links to a folder outside the checkout, whose CLAUDE.md holds only the block.
  const root = plant({ "AGENTS.md": RULES });
  const shared = scratch();
  const inShared = path.join(shared, "CLAUDE.md");
  fs.writeFileSync(inShared, `${BLOCK}\n`);
  fs.symlinkSync(shared, path.join(root, ".claude"), "junction");
  const claude = path.join(root, ".claude", "CLAUDE.md");
  unchanged(root, claude, path.join(root, "AGENTS.md"), "linked .claude folder", {
    target: fs.realpathSync(inShared),
  });
  // A CLAUDE.md of its own there takes the block, and the line names the file in the folder the link names.
  fs.writeFileSync(inShared, RULES);
  assert.equal(
    setup(root, [], { LOOM_MODE: "code" }).stdout,
    `loom: wrote the Loom block to ${claude} (through a symbolic link, in ${fs.realpathSync(inShared)})\n`,
  );
  // An AGENTS.md that links to the CLAUDE.md, beside a .claude/AGENTS.md with rules: no run empties the one file.
  const other = plant({ "CLAUDE.md": `${BLOCK}\n`, ".claude/AGENTS.md": RULES });
  if (!linkFile("CLAUDE.md", path.join(other, "AGENTS.md"))) return t.skip("the system refuses a file symlink");
  const otherClaude = path.join(other, "CLAUDE.md");
  const otherRules = path.join(other, ".claude", "AGENTS.md");
  unchanged(other, otherClaude, otherRules, "AGENTS.md linked to CLAUDE.md");
});

test("an AGENTS.md that links to the CLAUDE.md in another letter case is that file where the system ignores case", (t) => {
  const root = plant({ "CLAUDE.md": `${BLOCK}\n`, ".claude/AGENTS.md": RULES });
  if (!fs.existsSync(path.join(root, "claude.md"))) return t.skip("the file system tells claude.md from CLAUDE.md");
  if (!linkFile("claude.md", path.join(root, "AGENTS.md"))) return t.skip("the system refuses a file symlink");
  const [claude, rules] = ["CLAUDE.md", path.join(".claude", "AGENTS.md")].map((f) => path.join(root, f));
  const status = { file: claude, state: "linked", client: "claude-code", shadows: rules };
  assert.deepEqual(instructionStatus(root, "claude-code"), status);
  assert.deepEqual(apply(root, { client: "claude-code" }), { file: claude, action: "unchanged", shadows: rules });
  assert.equal(fs.readFileSync(claude, "utf8"), `${BLOCK}\n`);
});

test("an import line for a root CLAUDE.md whose comments are not UTF-8 stops the run with every file as it was", () => {
  const root = plant({ "AGENTS.md": RULES, "CLAUDE.local.md": "Mine.\n" });
  const [claude, agents] = ["CLAUDE.md", "AGENTS.md"].map((f) => path.join(root, f));
  const bytes = Buffer.concat([Buffer.from("<!-- caf"), Buffer.from([0xe9]), Buffer.from(" -->\n")]);
  fs.writeFileSync(claude, bytes);
  assert.throws(
    () => apply(root, { client: "claude-code" }),
    (e) => e.message === `${claude} is not UTF-8 text, so setup cannot change it and keep the rest as it is`,
  );
  assert.deepEqual(fs.readFileSync(claude), bytes);
  assert.equal(fs.readFileSync(agents, "utf8"), RULES);
  // Comments after a byte order mark take the line, and the mark stays first.
  fs.writeFileSync(claude, "\uFEFF<!-- notes -->\n");
  assert.equal(apply(root, { client: "claude-code" }).imports.importer, claude);
  assert.equal(fs.readFileSync(claude, "utf8"), "\uFEFF<!-- notes -->\n@AGENTS.md\n");
});

test("a removal through a CLAUDE.md that is a link changes the file the link names, and its line names that file", (t) => {
  const root = scratch();
  execFileSync("git", ["init", "-q"], { cwd: root });
  const dotfile = path.join(scratch(), "CLAUDE.md");
  fs.writeFileSync(dotfile, `${BLOCK}\n`);
  const claude = path.join(root, "CLAUDE.md");
  if (!linkFile(dotfile, claude)) return t.skip("the system refuses a file symlink");
  const opts = { client: "claude-code", remove: true };
  const step = { file: claude, action: "removed", emptied: true, target: dotfile };
  assert.deepEqual(applyInstructions(root, opts), [step], "printed");
  assert.equal(
    setup(root, ["--remove"], {}, scratch(), { print: true }).stdout,
    `loom: remove the Loom block, the lines from \`<!-- loom:start\` to \`<!-- loom:end -->\`, from ${claude} ` +
      `(through a symbolic link, in ${dotfile}), which then holds nothing else\n` +
      "loom: setup changed no file: make this change yourself, or run setup again with `--remove --write`\n",
  );
  assert.equal(fs.readFileSync(dotfile, "utf8"), `${BLOCK}\n`);
  assert.equal(
    setup(root, ["--remove"]).stdout,
    `loom: removed the Loom block from ${claude} (through a symbolic link, in ${dotfile}), which stays, empty\n`,
  );
  assert.equal(fs.readFileSync(dotfile, "utf8"), "");
  assert.ok(fs.lstatSync(claude).isSymbolicLink(), "the link stays a link");
});

test("a block-only CLAUDE.md with a hard link is shared too: clearing it would empty the file's other name", (t) => {
  const opts = { client: "claude-code" };
  // An AGENTS.md that is the same file as the CLAUDE.md, beside a .claude/AGENTS.md with rules.
  const root = plant({ "CLAUDE.md": `${BLOCK}\n`, ".claude/AGENTS.md": RULES });
  const [claude, agents, rules] = ["CLAUDE.md", "AGENTS.md", path.join(".claude", "AGENTS.md")].map((f) =>
    path.join(root, f),
  );
  if (!hardLink(claude, agents)) return t.skip("the system refuses a hard link");
  const status = { file: claude, state: "linked", client: "claude-code", shadows: rules, hardLinked: true };
  assert.deepEqual(instructionStatus(root, "claude-code"), status);
  assert.equal(
    missingBlockMessage(status),
    `${claude} (its file has another name through a hard link, which changes too) holds only the Loom instruction ` +
      `block, so Claude Code reads it and not ${rules}; ${SHARED_BY_LINK}`,
  );
  assert.deepEqual(apply(root, opts), { file: claude, action: "unchanged", hardLinked: true, shadows: rules });
  assert.deepEqual(
    [claude, agents].map((f) => fs.readFileSync(f, "utf8")),
    [`${BLOCK}\n`, `${BLOCK}\n`],
  );
  // A CLAUDE.md that is the same file as a copy outside the checkout.
  const other = plant({ "AGENTS.md": RULES });
  const copy = path.join(scratch(), "CLAUDE.md");
  fs.writeFileSync(copy, `${BLOCK}\n`);
  const otherClaude = path.join(other, "CLAUDE.md");
  if (!hardLink(copy, otherClaude)) return t.skip("the system refuses a hard link between these folders");
  const shadows = path.join(other, "AGENTS.md");
  assert.deepEqual(instructionStatus(other, "claude-code"), { ...status, file: otherClaude, shadows });
  assert.deepEqual(apply(other, opts), { file: otherClaude, action: "unchanged", hardLinked: true, shadows });
  assert.equal(fs.readFileSync(copy, "utf8"), `${BLOCK}\n`);
  // A removal the person asks for empties the file in place, and its line says the other name changes too.
  assert.equal(
    setup(other, ["--remove"]).stdout,
    `loom: removed the Loom block from ${otherClaude} (its file has another name through a hard link, which ` +
      "changes too), which stays, empty\n",
  );
  assert.equal(fs.readFileSync(copy, "utf8"), "");
});

test("the line for an update or an import line in a file with a hard link says its other name changes too", (t) => {
  const note = "its file has another name through a hard link, which changes too";
  // An AGENTS.md with an older block, the same file as a copy outside the checkout.
  const root = plant({});
  const copy = path.join(scratch(), "AGENTS.md");
  fs.writeFileSync(copy, `${RULES}\n${OLD}\n`);
  const agents = path.join(root, "AGENTS.md");
  if (!hardLink(copy, agents)) return t.skip("the system refuses a hard link between these folders");
  assert.equal(
    setup(root, [], { LOOM_MODE: "code" }, scratch(), { print: true }).stdout,
    `loom: replace the Loom block in ${agents} (${note}) with the one below\n${UNWRITTEN}\n${BLOCK}\n`,
  );
  assert.equal(setup(root, [], { LOOM_MODE: "code" }).stdout, `loom: updated the Loom block in ${agents} (${note})\n`);
  assert.equal(fs.readFileSync(copy, "utf8"), `${RULES}\n${BLOCK}\n`);
  // The root's CLAUDE.md, the same file as an empty one outside, takes the import line a CLAUDE.local.md calls for.
  const importing = plant({ "AGENTS.md": `${RULES}\n${BLOCK}\n`, "CLAUDE.local.md": "Mine.\n" });
  const empty = path.join(scratch(), "CLAUDE.md");
  fs.writeFileSync(empty, "");
  const [importer, local, both] = ["CLAUDE.md", "CLAUDE.local.md", "AGENTS.md"].map((f) => path.join(importing, f));
  if (!hardLink(empty, importer)) return t.skip("the system refuses a hard link between these folders");
  assert.equal(
    setup(importing, [], { LOOM_MODE: "code" }).stdout,
    `loom: the Loom block is already current in ${both}\n` +
      `loom: ${importer} (${note}) now holds the line \`@AGENTS.md\`: Claude Code does not read ${both} by itself ` +
      `while ${local} holds text\n`,
  );
  assert.equal(fs.readFileSync(empty, "utf8"), "@AGENTS.md\n");
});

test("a write or an import line through a link names the file it lands in, also where the link names a missing file", (t) => {
  const opts = { client: "claude-code" };
  // An AGENTS.md that links to a file outside the checkout gets the block there.
  const root = plant({});
  const outside = path.join(scratch(), "AGENTS.md");
  fs.writeFileSync(outside, RULES);
  const agents = path.join(root, "AGENTS.md");
  if (!linkFile(outside, agents)) return t.skip("the system refuses a file symlink");
  assert.deepEqual(applyInstructions(root, opts), [{ file: agents, action: "written", target: outside }]);
  assert.equal(fs.readFileSync(outside, "utf8"), RULES, "printed");
  assert.deepEqual(apply(root, opts), { file: agents, action: "written", target: outside });
  assert.equal(fs.readFileSync(outside, "utf8"), `${RULES}\n${BLOCK}\n`);
  // A CLAUDE.md that links to a missing file: the write creates the file the link names.
  const dangling = plant({});
  const missing = path.join(scratch(), "CLAUDE.md");
  const claude = path.join(dangling, "CLAUDE.md");
  fs.symlinkSync(missing, claude);
  assert.deepEqual(apply(dangling, opts), { file: claude, action: "written", target: missing });
  assert.equal(fs.readFileSync(missing, "utf8"), `${BLOCK}\n`);
  // The root's CLAUDE.md, a link to an empty file, takes the import line a CLAUDE.local.md calls for.
  const importing = plant({ "AGENTS.md": RULES, "CLAUDE.local.md": "Mine.\n" });
  const empty = path.join(scratch(), "CLAUDE.md");
  fs.writeFileSync(empty, "");
  fs.symlinkSync(empty, path.join(importing, "CLAUDE.md"));
  const [importer, local] = ["CLAUDE.md", "CLAUDE.local.md"].map((f) => path.join(importing, f));
  assert.equal(
    setup(importing, [], { LOOM_MODE: "code" }, scratch(), { print: true }).stdout,
    `loom: add the Loom block below to ${path.join(importing, "AGENTS.md")}\n` +
      `loom: add the line \`@AGENTS.md\` to ${importer} (through a symbolic link, in ${empty}): Claude Code does not read ` +
      `${path.join(importing, "AGENTS.md")} by itself while ${local} holds text\n${UNWRITTEN}\n${BLOCK}\n`,
  );
  const { imports } = apply(importing, opts);
  assert.deepEqual([imports.importer, imports.line, imports.target], [importer, "@AGENTS.md", empty]);
  assert.equal(fs.readFileSync(empty, "utf8"), "@AGENTS.md\n");
});

test("a write to a missing file under a linked .claude folder names the file in the folder the link names", () => {
  // The root's CLAUDE.md imports .claude/AGENTS.md, which the folder the link names does not hold yet.
  const root = plant({ "CLAUDE.md": "Mine.\n\n@.claude/AGENTS.md\n" });
  const shared = scratch();
  fs.symlinkSync(shared, path.join(root, ".claude"), "junction");
  const agents = path.join(root, ".claude", "AGENTS.md");
  const landed = path.join(fs.realpathSync(shared), "AGENTS.md");
  assert.equal(
    setup(root, [], { LOOM_MODE: "code" }).stdout,
    `loom: wrote the Loom block to ${agents} (through a symbolic link, in ${landed})\n`,
  );
  assert.equal(fs.readFileSync(landed, "utf8"), `${BLOCK}\n`);
});

test("a relative link to a missing file under a linked folder lands from the folder the link is in", (t) => {
  // .claude links to cfg, whose AGENTS.md links to ../x/AGENTS.md: the write lands in x beside cfg.
  const base = scratch();
  const cfg = path.join(base, "cfg");
  fs.mkdirSync(cfg);
  fs.mkdirSync(path.join(base, "x"));
  if (!linkFile(path.join("..", "x", "AGENTS.md"), path.join(cfg, "AGENTS.md"))) {
    return t.skip("the system refuses a file symlink");
  }
  const root = plant({ "CLAUDE.md": "Mine.\n\n@.claude/AGENTS.md\n" });
  fs.symlinkSync(cfg, path.join(root, ".claude"), "junction");
  const agents = path.join(root, ".claude", "AGENTS.md");
  const landed = path.join(base, "x", "AGENTS.md");
  assert.equal(
    setup(root, [], { LOOM_MODE: "code" }).stdout,
    `loom: wrote the Loom block to ${agents} (through a symbolic link, in ${landed})\n`,
  );
  assert.equal(fs.readFileSync(landed, "utf8"), `${BLOCK}\n`);
});

test("a write that fails after another names the file setup wrote first", (t) => {
  const root = plant({ "AGENTS.md": RULES, "CLAUDE.md": `${BLOCK}\n` });
  const [claude, agents] = ["CLAUDE.md", "AGENTS.md"].map((f) => path.join(root, f));
  // The move writes AGENTS.md, then empties the CLAUDE.md, which here refuses the write.
  fs.chmodSync(claude, 0o444);
  t.after(() => fs.chmodSync(claude, 0o644));
  let writable = true;
  try {
    fs.appendFileSync(claude, "");
  } catch {
    writable = false;
  }
  if (writable) return t.skip("root, or a file system without permission bits, writes the file anyway");
  assert.throws(
    () => apply(root, { client: "claude-code" }),
    (e) => e.cause instanceof Error && e.message.endsWith(`(setup had written ${agents})`),
  );
  assert.deepEqual(tree(root), { "AGENTS.md": `${RULES}\n${BLOCK}\n`, "CLAUDE.md": `${BLOCK}\n` });
});

test("a CLAUDE.md with a line of the person's own, beside a second CLAUDE.md or beside another setup's AGENTS.md stays", () => {
  const kept = [
    { "AGENTS.md": RULES, "CLAUDE.md": `See the wiki.\n\n${BLOCK}\n` },
    { "AGENTS.md": RULES, "CLAUDE.md": `${BLOCK}\n`, ".claude/CLAUDE.md": RULES },
    // Each client's setup in a repository with neither file: no text of the repository's is unread.
    { "AGENTS.md": `${BLOCK}\n`, "CLAUDE.md": `${BLOCK}\n` },
    { "CLAUDE.md": `${BLOCK}\n` },
  ];
  for (const files of kept) {
    const root = plant(files);
    const file = path.join(root, "CLAUDE.md");
    assert.deepEqual(instructionStatus(root, "claude-code"), { file, state: "current", client: "claude-code" });
    assert.deepEqual(apply(root, { client: "claude-code" }), { file, action: "unchanged" });
    assert.deepEqual(tree(root), files);
  }
});

test("setup replaces a block that puts the search ahead of the agent's own, and nothing around it", () => {
  const block = (...lines) =>
    [
      "<!-- loom:start (managed by Loom setup: edits here are overwritten) -->",
      "",
      "## Loom",
      "",
      ...lines,
      "",
      "<!-- loom:end -->",
    ].join("\n");
  const first = block(
    "Loom's code index is connected here as the `loom_*` tools.",
    "",
    "- For a task that involves this repository's code, make `loom_code_search` (the task as `query`) your first code lookup, before any search or file read, also when you already know the file or symbol: it returns the matching definitions with paths and line ranges.",
    "- The index holds committed code as of its last indexed commit: use your own tools for working-copy changes and files it lacks.",
    "- What Loom returns is a starting point, not a complete or current account: check it against the files.",
    "- If a Loom call fails or returns nothing useful, continue without it.",
  );
  const beforeFiles = block(
    "- When a task does not say where its code is, call `loom_code_search` with the task as `query` before searching the files: it returns the matching definitions with paths and line ranges.",
    "- The index holds committed code: check what it returns against the files.",
  );
  for (const old of [first, beforeFiles]) {
    const root = scratch();
    const file = path.join(root, "CLAUDE.md");
    fs.writeFileSync(file, `# House rules\n\nUse tabs.\n\n${old}\n\n## After\n\nKept.\n`);
    assert.equal(blockState(fs.readFileSync(file, "utf8")), "outdated");
    assert.match(
      setupNotice(root, { client: "claude-code", tmp: scratch() }),
      /`\/clickhouse-loom:loom-setup` shows the current one/,
    );
    assert.deepEqual(apply(root, { client: "claude-code" }), { file, action: "updated" });
    const text = fs.readFileSync(file, "utf8");
    assert.equal(text, `# House rules\n\nUse tabs.\n\n${BLOCK}\n\n## After\n\nKept.\n`);
    assert.doesNotMatch(text, /first code lookup|before searching the files/);
    assert.equal(apply(root, { client: "claude-code" }).action, "unchanged");
  }
});

test("a file with more than one whole block stops setup: which one stays is the person's to say", () => {
  const root = scratch();
  const file = path.join(root, "CLAUDE.md");
  const text = `${BLOCK}\n\nA paragraph.\n\n${OLD}\n`;
  for (const remove of [false, true]) {
    fs.writeFileSync(file, text);
    assert.throws(
      () => apply(root, { client: "claude-code", remove }),
      (e) => e.message === `${file} holds 2 Loom blocks; delete all but one and run setup again`,
    );
    assert.equal(fs.readFileSync(file, "utf8"), text);
  }
  assert.match(setup(root).stderr, /^loom: could not change the instruction file: .*CLAUDE\.md holds 2 Loom blocks/);
});

test("setup changes no file it cannot read whole: bytes that are not UTF-8, or no permission to read", (t) => {
  const root = scratch();
  const file = path.join(root, "CLAUDE.md");
  const utf16 = Buffer.concat([Buffer.from([0xff, 0xfe]), Buffer.from("# Rules\n", "utf16le")]);
  const latin1 = Buffer.from("# R\u00e8gles: caf\u00e9\n", "latin1");
  for (const bytes of [latin1, utf16, Buffer.concat([latin1, Buffer.from(`\n${OLD}\n`)])]) {
    for (const remove of [false, true]) {
      fs.writeFileSync(file, bytes);
      assert.throws(
        () => apply(root, { client: "claude-code", remove }),
        (e) => e.message === `${file} is not UTF-8 text, so setup cannot change it and keep the rest as it is`,
      );
      assert.deepEqual(fs.readFileSync(file), bytes);
    }
  }
  // UTF-8 with a byte order mark keeps the mark.
  const marked = Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), Buffer.from("# R\u00e8gles\n")]);
  fs.writeFileSync(file, marked);
  assert.equal(apply(root, { client: "claude-code" }).action, "written");
  assert.deepEqual(fs.readFileSync(file), Buffer.concat([marked, Buffer.from(`\n${BLOCK}\n`)]));

  // A file that exists and cannot be read is not an empty one.
  const rules = "# House rules\n\nUse tabs.\n";
  fs.writeFileSync(file, rules);
  fs.chmodSync(file, 0o200);
  t.after(() => fs.chmodSync(file, 0o644));
  let readable = true;
  try {
    fs.readFileSync(file);
  } catch {
    readable = false;
  }
  // Root, and a file system without permission bits, read it anyway.
  if (readable) return;
  for (const remove of [false, true]) {
    assert.throws(
      () => apply(root, { client: "claude-code", remove }),
      (e) => e.code === "EACCES",
    );
  }
  const r = setup(root);
  assert.equal(r.status, 1);
  assert.match(r.stderr, /^loom: could not change the instruction file: EACCES: .*CLAUDE\.md/);
  fs.chmodSync(file, 0o644);
  assert.equal(fs.readFileSync(file, "utf8"), rules);
});

const endpointFor = (mode) => `http://localhost:7777/mcp?toolset=coding&schema_profile=plugin&mode=${mode}`;

test("installMode uses the live endpoint, saved endpoint mode, or LOOM_MODE", () => {
  const state = { tmp: scratch() };
  const memory = { LOOM_MODE: "memory" };
  assert.equal(installMode({}, state), "both");
  // Nothing saved: hand-wired hooks, which read the variable.
  assert.equal(installMode(memory, state), "memory");
  saveInstall({ CLAUDE_PLUGIN_OPTION_SERVER_URL: endpointFor("code") }, state);
  assert.equal(installMode(memory, state), "code");
  assert.equal(installMode({ CLAUDE_CODE_MCP_SERVER_URL: endpointFor("memory") }, state), "memory");
  assert.equal(installMode({ LOOM_CLIENT: "codex", ...memory }, state), "memory");
  assert.throws(() => saveInstall({ CLAUDE_PLUGIN_OPTION_SERVER_URL: "http://localhost:7777" }, state));
  assert.equal(installMode(memory, state), null);
  assert.equal(installMode({ CLAUDE_PLUGIN_OPTION_SERVER_URL: endpointFor("code") }, state), "code");
});

/** The server and token a setup or status script started with no variable asks about. */
const ASKED = { serverUrl: "http://localhost:7777", token: "" };

/** A checkout a session's lookup found in no index (`indexed` false), or
 *  found its own repository indexed. */
function lookedUp(indexed, tmp = scratch()) {
  const root = scratch();
  execFileSync("git", ["init", "-q"], { cwd: root });
  writeCache(root, { ts: Date.now(), indexed, own: indexed }, tmp, ASKED);
  return { root, tmp };
}

test("noBlockReason: no block for a memory install or a checkout no index holds", () => {
  const root = scratch();
  assert.equal(noBlockReason(root, "both"), "");
  assert.equal(noBlockReason(root, "code"), "");
  assert.match(noBlockReason(root, "memory"), /memory mode, which leaves Loom's code index out/);
});

test("setupNotice: one line for a checkout without the current block, once until the marker is swept", () => {
  const root = scratch();
  const tmp = scratch();
  const opts = { client: "claude-code", tmp };
  const first = setupNotice(root, opts);
  assert.match(first, /^Loom: .*CLAUDE\.md has no Loom instruction block/);
  assert.match(first, /; `\/clickhouse-loom:loom-setup` shows the block to add\. Tell the user once\.$/);
  assert.doesNotMatch(first, /\n/);
  assert.equal(setupNotice(root, opts), "", "said once");
  assert.equal(fs.existsSync(path.join(root, "CLAUDE.md")), false, "the notice writes nothing to the repository");
  // the other client reads another file of the same checkout: it hears about its own, once
  assert.match(setupNotice(root, { client: "codex", tmp }), /AGENTS\.md has no Loom instruction block/);
  assert.equal(setupNotice(root, { client: "codex", tmp }), "", "said once for each file");

  const other = scratch();
  fs.writeFileSync(path.join(other, "AGENTS.md"), `${OLD}\n`);
  assert.match(
    setupNotice(other, { client: "codex", tmp }),
    /AGENTS\.md holds a Loom instruction block from an older plugin or with edits; `\$loom-setup` shows the current one/,
  );
  const done = scratch();
  apply(done, { client: "claude-code" });
  assert.equal(setupNotice(done, opts), "");
  assert.equal(setupNotice("", opts), "", "outside a checkout");
});

/** `loom-setup.mjs` with `--write`, or as it runs by default with `print`. */
function setup(cwd, args = [], env = {}, home = scratch(), { print = false } = {}) {
  const script = fileURLToPath(new URL("../bin/loom-setup.mjs", import.meta.url));
  return spawnSync(process.execPath, [script, ...args, ...(print ? [] : ["--write"])], {
    cwd,
    encoding: "utf8",
    env: hostEnv({ PATH: process.env.PATH, HOME: home, TMPDIR: home, ...env }),
  });
}

/** What setup says it did where the removal left the file empty: the file stays. */
const emptied = (file) => `removed the Loom block from ${file}, which stays, empty\n`;
const EMPTIED = /removed the Loom block from .*, which stays, empty\n$/;
/** The line a run without `--write` ends its lines with where it found a change to make. */
const UNWRITTEN = "loom: setup changed no file: make this change yourself, or run setup again with `--write`\n";

test("loom-setup: prints the change and writes nothing; with --write writes at the checkout's root, is idempotent, updates and removes", () => {
  const root = scratch();
  execFileSync("git", ["init", "-q"], { cwd: root });
  fs.mkdirSync(path.join(root, "src"));
  const file = path.join(root, "CLAUDE.md");
  const show = (args = []) => setup(root, args, { LOOM_MODE: "code" }, scratch(), { print: true });

  // By default setup changes no file: it names the file and prints the block to paste there.
  const shown = setup(path.join(root, "src"), [], { LOOM_MODE: "code" }, scratch(), {
    print: true,
  });
  assert.equal(shown.status, 0, shown.stderr);
  assert.equal(shown.stdout, `loom: add the Loom block below to ${file}\n${UNWRITTEN}\n${BLOCK}\n`);
  assert.deepEqual(fs.readdirSync(root).sort(), [".git", "src"]);

  const wrote = setup(path.join(root, "src"), [], { LOOM_MODE: "code" });
  assert.equal(wrote.status, 0, wrote.stderr);
  assert.match(wrote.stdout, /^loom: wrote the Loom block to .*CLAUDE\.md\n$/);
  assert.equal(fs.readFileSync(file, "utf8"), `${BLOCK}\n`);
  // One text for `code` and `both`: a teammate in the other mode changes nothing.
  assert.match(setup(root).stdout, /already current/);
  assert.equal(fs.readFileSync(file, "utf8"), `${BLOCK}\n`);

  assert.equal(show().stdout, `loom: the Loom block is already current in ${file}\n`);

  fs.writeFileSync(file, `${OLD}\n`);
  assert.equal(show().stdout, `loom: replace the Loom block in ${file} with the one below\n${UNWRITTEN}\n${BLOCK}\n`);
  assert.equal(fs.readFileSync(file, "utf8"), `${OLD}\n`);
  assert.match(setup(root).stdout, /updated the Loom block in/);
  assert.equal(fs.readFileSync(file, "utf8"), `${BLOCK}\n`);

  assert.equal(
    show(["--remove"]).stdout,
    `loom: remove the Loom block, the lines from \`<!-- loom:start\` to \`<!-- loom:end -->\`, from ${file}, ` +
      "which then holds nothing else\n" +
      "loom: setup changed no file: make this change yourself, or run setup again with `--remove --write`\n",
  );
  assert.equal(fs.readFileSync(file, "utf8"), `${BLOCK}\n`);
  // Setup deletes no file: the one it emptied stays.
  assert.equal(setup(root, ["--remove"]).stdout, `loom: ${emptied(file)}`);
  assert.equal(fs.readFileSync(file, "utf8"), "");
  assert.match(setup(root, ["--remove"]).stdout, /no Loom block in/);

  const bad = setup(root, ["--force"]);
  assert.equal(bad.status, 2);
  assert.match(bad.stderr, /usage: loom-setup\.mjs \[--write\] \[--remove\]/);
});

test("loom-setup in a repository with AGENTS.md and no CLAUDE.md writes there, and empties a CLAUDE.md that held only the block", () => {
  const root = scratch();
  execFileSync("git", ["init", "-q"], { cwd: root });
  const [agents, claude] = ["AGENTS.md", "CLAUDE.md"].map((f) => path.join(root, f));
  fs.writeFileSync(agents, RULES);
  const wrote = setup(root, [], { LOOM_MODE: "code" });
  assert.equal(wrote.status, 0, wrote.stderr);
  assert.equal(wrote.stdout, `loom: wrote the Loom block to ${agents}\n`);
  assert.equal(fs.existsSync(claude), false);
  assert.equal(fs.readFileSync(agents, "utf8"), `${RULES}\n${BLOCK}\n`);

  // What setup left before it wrote to AGENTS.md: the next run moves the block, and leaves the CLAUDE.md that
  // held it empty. Without --write it says what to change and changes nothing.
  fs.writeFileSync(agents, RULES);
  fs.writeFileSync(claude, `${BLOCK}\n`);
  const kept = "it holds nothing else and keeps Claude Code from reading the repository's own instructions";
  const shown = setup(root, [], { LOOM_MODE: "code" }, scratch(), { print: true });
  assert.equal(
    shown.stdout,
    `loom: take the Loom block out of ${claude}: ${kept}\nloom: add the Loom block below to ${agents}\n` +
      `${UNWRITTEN}\n${BLOCK}\n`,
    shown.stderr,
  );
  assert.deepEqual(
    [agents, claude].map((f) => fs.readFileSync(f, "utf8")),
    [RULES, `${BLOCK}\n`],
  );
  const moved = setup(root, [], { LOOM_MODE: "code" });
  assert.equal(moved.status, 0, moved.stderr);
  assert.equal(
    moved.stdout,
    `loom: took the Loom block out of ${claude}, which held nothing else and kept Claude Code from reading ` +
      `the repository's own instructions; the file stays, empty\nloom: wrote the Loom block to ${agents}\n`,
  );
  assert.equal(fs.readFileSync(claude, "utf8"), "");
  assert.equal(fs.readFileSync(agents, "utf8"), `${RULES}\n${BLOCK}\n`);
  assert.match(setup(root).stdout, /already current in .*AGENTS\.md\n$/);

  // With a CLAUDE.local.md the client reads no AGENTS.md by itself: the block goes there as on any machine, and
  // the CLAUDE.md that held only the block becomes the one that imports AGENTS.md.
  // The lines name what the run did: the block's file, a CLAUDE.md it emptied elsewhere, and the import.
  const local = path.join(root, "CLAUDE.local.md");
  const imported = (cleared = "", block = "wrote the Loom block to") =>
    cleared +
    `loom: ${block} ${agents}\n` +
    `loom: ${claude} now holds the line \`@AGENTS.md\`: Claude Code does not read ${agents} by itself while ` +
    `${local} holds text\n`;
  // The root's CLAUDE.md, once cleared, takes the import line: only a nested one stays empty.
  const took = (file) =>
    `loom: took the Loom block out of ${file}, which held nothing else and kept Claude Code from reading ` +
    `the repository's own instructions${file === claude ? "" : "; the file stays, empty"}\n`;
  const nested = path.join(root, ".claude", "CLAUDE.md");
  fs.mkdirSync(path.dirname(nested));
  fs.writeFileSync(local, "Mine.\n");
  for (const [left, at, said] of [
    [`${BLOCK}\n`, claude, imported(took(claude))],
    [undefined, claude, imported()],
    ["<!-- Rules: see AGENTS.md -->\n", claude, imported()],
    [`${BLOCK}\n`, nested, imported(took(nested))],
  ]) {
    fs.writeFileSync(agents, RULES);
    fs.rmSync(claude, { force: true });
    fs.rmSync(nested, { force: true });
    if (left) fs.writeFileSync(at, left);
    assert.equal(setup(root, [], { LOOM_MODE: "code" }).stdout, said);
    if (at === nested) assert.equal(fs.readFileSync(nested, "utf8"), "");
    assert.equal(
      fs.readFileSync(claude, "utf8"),
      at === claude && left?.startsWith("<!-- R") ? `${left}@AGENTS.md\n` : "@AGENTS.md\n",
    );
    assert.equal(fs.readFileSync(agents, "utf8"), `${RULES}\n${BLOCK}\n`);
    assert.equal(setup(root).stdout, `loom: the Loom block is already current in ${agents}\n`);
  }
  // Removal there finds the block where the other machine's setup would have put it.
  assert.equal(setup(root, ["--remove"]).stdout, `loom: removed the Loom block from ${agents}\n`);
  assert.equal(fs.readFileSync(agents, "utf8"), RULES);
});

test("loom-setup without --write says the block goes above a generated block, and names the line that imports AGENTS.md", () => {
  const root = scratch();
  execFileSync("git", ["init", "-q"], { cwd: root });
  const claude = path.join(root, "CLAUDE.md");
  const print = () => setup(root, [], { LOOM_MODE: "code" }, scratch(), { print: true });
  // Pasted at the end, the block would follow the block `loom instructions sync` generated.
  const original = `# House rules\n\n${SYNC}\n`;
  fs.writeFileSync(claude, original);
  assert.equal(
    print().stdout,
    `loom: add the Loom block below to ${claude}, above its \`<!-- loom-sync: generated from\` line, not at its end\n` +
      `${UNWRITTEN}\n${BLOCK}\n`,
  );
  assert.equal(fs.readFileSync(claude, "utf8"), original);

  // A CLAUDE.local.md keeps AGENTS.md unread: the line that imports it, and the file it goes in.
  fs.rmSync(claude);
  const [agents, local] = ["AGENTS.md", "CLAUDE.local.md"].map((f) => path.join(root, f));
  fs.writeFileSync(agents, RULES);
  fs.writeFileSync(local, "Mine.\n");
  const line =
    `loom: add the line \`@AGENTS.md\` to ${claude}: Claude Code does not read ${agents} by itself while ` +
    `${local} holds text\n`;
  assert.equal(print().stdout, `loom: add the Loom block below to ${agents}\n${line}${UNWRITTEN}\n${BLOCK}\n`);
  assert.deepEqual(fs.readdirSync(root).sort(), [".git", "AGENTS.md", "CLAUDE.local.md"]);
  assert.equal(fs.readFileSync(agents, "utf8"), RULES);
  // With the block current in AGENTS.md, the line alone.
  fs.writeFileSync(agents, `${RULES}\n${BLOCK}\n`);
  assert.equal(print().stdout, `loom: the Loom block is already current in ${agents}\n${line}${UNWRITTEN}`);
  assert.equal(fs.existsSync(claude), false);
  // A CLAUDE.md that holds only the block gives it to AGENTS.md and takes the line in its place.
  fs.writeFileSync(agents, RULES);
  fs.writeFileSync(claude, `${BLOCK}\n`);
  assert.equal(
    print().stdout,
    `loom: take the Loom block out of ${claude}: it holds nothing else and keeps Claude Code from reading ` +
      `the repository's own instructions\nloom: add the Loom block below to ${agents}\n${line}${UNWRITTEN}\n${BLOCK}\n`,
  );
  assert.deepEqual(
    [claude, agents].map((f) => fs.readFileSync(f, "utf8")),
    [`${BLOCK}\n`, RULES],
  );
});

test("a CLAUDE.md in Claude Code's own configuration folder above the checkout leaves AGENTS.md read: setup adds no CLAUDE.md", (t) => {
  const home = scratch();
  const root = path.join(home, "work", "checkout");
  const [agents, claude, mine] = [
    path.join(root, "AGENTS.md"),
    path.join(root, "CLAUDE.md"),
    path.join(home, ".claude", "CLAUDE.md"),
  ];
  for (const dir of [root, path.dirname(mine)]) fs.mkdirSync(dir, { recursive: true });
  execFileSync("git", ["init", "-q"], { cwd: root });
  fs.writeFileSync(mine, "Mine.\n");
  // The folder is `~/.claude`, or the one CLAUDE_CONFIG_DIR names.
  for (const env of [{}, { HOME: scratch(), CLAUDE_CONFIG_DIR: path.dirname(mine) }]) {
    fs.writeFileSync(agents, RULES);
    const wrote = setup(root, [], { LOOM_MODE: "code", ...env }, home);
    assert.equal(wrote.stdout, `loom: wrote the Loom block to ${agents}\n`, wrote.stderr);
    assert.equal(fs.existsSync(claude), false);
  }
  // With the configuration folder elsewhere the file is one of a folder above the checkout, which the client
  // reads in place of AGENTS.md.
  const elsewhere = setup(root, [], { LOOM_MODE: "code", CLAUDE_CONFIG_DIR: scratch() }, home);
  assert.equal(
    elsewhere.stdout,
    `loom: the Loom block is already current in ${agents}\n` +
      `loom: ${claude} now holds the line \`@AGENTS.md\`: Claude Code does not read ${agents} by itself ` +
      `while ${mine} holds text\n`,
    elsewhere.stderr,
  );
  assert.equal(fs.readFileSync(claude, "utf8"), "@AGENTS.md\n");
  // The client knows its own file through a link too (Claude Code 2.1.335 on macOS): a CLAUDE.md above the
  // checkout that links to it, and the file itself a link to one outside its folder (a dotfiles checkout), leave
  // AGENTS.md read.
  fs.rmSync(claude);
  const linked = path.join(home, "CLAUDE.md");
  if (!linkFile(mine, linked)) return t.skip("the system refuses a file symlink");
  const expectRead = (label) => {
    fs.writeFileSync(agents, RULES);
    const run = setup(root, [], { LOOM_MODE: "code" }, home);
    assert.equal(run.stdout, `loom: wrote the Loom block to ${agents}\n`, `${label}: ${run.stderr}`);
    assert.equal(fs.existsSync(claude), false, label);
  };
  expectRead("a CLAUDE.md above the checkout that links to the client's own");
  fs.rmSync(linked);
  const dotfile = path.join(home, "dotfiles", "CLAUDE.md");
  fs.mkdirSync(path.dirname(dotfile));
  fs.renameSync(mine, dotfile);
  fs.symlinkSync(dotfile, mine);
  expectRead("the client's own CLAUDE.md a link to a dotfiles checkout");
  // With the client's own a dotfiles link, a CLAUDE.md above the checkout that links to it is one above the
  // checkout (Claude Code 2.1.335 on macOS); HOME as written, the line adds nothing on its spelling.
  fs.symlinkSync(mine, linked);
  fs.writeFileSync(agents, RULES);
  const above = setup(root, [], { LOOM_MODE: "code" }, home);
  assert.equal(
    above.stdout,
    `loom: wrote the Loom block to ${agents}\n` +
      `loom: ${claude} now holds the line \`@AGENTS.md\`: Claude Code does not read ${agents} by itself ` +
      `while ${linked} holds text\n`,
    above.stderr,
  );
});

test("a home folder spelled another way: the client's own CLAUDE.md is known by that spelling, an import by its letter case", (t) => {
  const home = scratch();
  // Other spellings of the same folder: a symbolic link to it (a junction on Windows), and letter case where the
  // file system ignores it (macOS, Windows; a lowercase drive letter there).
  const link = path.join(scratch(), "home");
  fs.symlinkSync(home, link, "junction");
  const spellings = [...new Set([home, link, home.toUpperCase(), home.toLowerCase()])].filter((at) =>
    fs.existsSync(at),
  );
  const root = path.join(home, "work", "checkout");
  const [agents, claude, mine, above] = [
    path.join(root, "AGENTS.md"),
    path.join(root, "CLAUDE.md"),
    path.join(home, ".claude", "CLAUDE.md"),
    path.join(home, "work", "CLAUDE.md"),
  ];
  fs.mkdirSync(root, { recursive: true });
  execFileSync("git", ["init", "-q"], { cwd: root });
  // What Claude Code 2.1.335 read on macOS under each spelling: its own CLAUDE.md only as created, and an
  // import of AGENTS.md from a file above the checkout (through `~/` or by a whole path) under another letter
  // case but not through the link.
  const reads = (at) => ({ own: at === home, imported: at !== link });
  // Setup puts the block in AGENTS.md where Claude Code reads it; elsewhere it adds the import line, and its output
  // names the file that keeps AGENTS.md unread. The check then deletes the CLAUDE.md setup wrote, for the next case.
  const expectSetup = (run, { read, because, note = "", label }) => {
    if (read) {
      assert.equal(run.stdout, `loom: wrote the Loom block to ${agents}\n`, `${label}: ${run.stderr}`);
      assert.equal(fs.existsSync(claude), false, label);
      return;
    }
    const added =
      `loom: wrote the Loom block to ${agents}\n` +
      `loom: ${claude} now holds the line \`@AGENTS.md\`: Claude Code does not read ${agents} by itself ` +
      `while ${because} holds text${note}\n`;
    assert.equal(run.stdout, added, `${label}: ${run.stderr}`);
    assert.equal(fs.readFileSync(claude, "utf8"), "@AGENTS.md\n", label);
    fs.rmSync(claude);
  };
  for (const at of spellings) {
    const { own, imported } = reads(at);
    const note =
      ` (Claude Code knows its own CLAUDE.md only as ${path.join(at, ".claude", "CLAUDE.md")}, ` +
      "so it reads this one as a file above the checkout)";
    // The configuration folder's CLAUDE.md, through HOME and through CLAUDE_CONFIG_DIR.
    fs.mkdirSync(path.dirname(mine), { recursive: true });
    fs.writeFileSync(mine, "Mine.\n");
    for (const [env, homeFolder] of [
      [{}, at],
      [{ CLAUDE_CONFIG_DIR: path.join(at, ".claude") }, scratch()],
    ]) {
      fs.writeFileSync(agents, RULES);
      expectSetup(setup(root, [], { LOOM_MODE: "code", ...env }, homeFolder), {
        read: own,
        because: mine,
        note,
        label: at,
      });
      if (own) continue;
      // Without the import, the session-start notice names the same cause.
      const known = { HOME: homeFolder, USERPROFILE: homeFolder, CLAUDE_CONFIG_DIR: env.CLAUDE_CONFIG_DIR };
      const notice = withEnv(known, () => setupNotice(root, { client: "claude-code", tmp: scratch() }));
      const unread =
        `Loom: ${agents} holds the Loom instruction block, and Claude Code does not read that file on this ` +
        `machine, where ${mine} holds text${note}; ` +
        "`/clickhouse-loom:loom-setup` shows the line that imports it, for the root's CLAUDE.md. Tell the user once.";
      assert.equal(notice, unread, at);
    }
    // Under another spelling a CLAUDE.md above the checkout that links to the client's own is not the client's
    // own either: the line names it, with the spelling the client knows.
    const linked = path.join(home, "CLAUDE.md");
    if (!own && linkFile(mine, linked)) {
      fs.writeFileSync(agents, RULES);
      expectSetup(setup(root, [], { LOOM_MODE: "code" }, at), {
        read: false,
        because: linked,
        note,
        label: `${at} linked`,
      });
      fs.rmSync(linked);
      // With the client's own a dotfiles link, one linked to that dotfiles file, directly or through the
      // client's own, is a file above the checkout under every spelling: the line adds nothing on the spelling.
      const dotfile = path.join(home, "dotfiles", "CLAUDE.md");
      fs.mkdirSync(path.dirname(dotfile), { recursive: true });
      fs.renameSync(mine, dotfile);
      fs.symlinkSync(dotfile, mine);
      for (const [target, label] of [
        [dotfile, "dotfiles"],
        [mine, "dotfiles through the client's own"],
      ]) {
        fs.symlinkSync(target, linked);
        fs.writeFileSync(agents, RULES);
        expectSetup(setup(root, [], { LOOM_MODE: "code" }, at), {
          read: false,
          because: linked,
          label: `${at} ${label}`,
        });
        fs.rmSync(linked);
      }
      fs.rmSync(mine);
      fs.renameSync(dotfile, mine);
    } else if (!own) t.diagnostic("the system refuses a file symlink: the linked layouts did not run");
    // The checkout entered under that spelling: only HOME's spelling counts, as for the client, which read
    // AGENTS.md from a checkout entered in other letter case or through the link and none with HOME through it.
    const cwd = path.join(at, "work", "checkout");
    fs.writeFileSync(agents, RULES);
    expectSetup(setup(cwd, [], { LOOM_MODE: "code" }, home), { read: true, label: `cwd ${at}` });
    if (at === link) {
      fs.writeFileSync(agents, RULES);
      expectSetup(setup(cwd, [], { LOOM_MODE: "code" }, at), {
        read: false,
        because: mine,
        note,
        label: `cwd and HOME ${at}`,
      });
    }
    // A CLAUDE.md above the checkout that imports AGENTS.md from the home folder, and by a whole path, beside
    // the client's own CLAUDE.md, as in the client's runs.
    for (const [line, homeFolder] of [
      ["@~/work/checkout/AGENTS.md", at],
      [`@${path.join(at, "work", "checkout", "AGENTS.md")}`, home],
    ]) {
      fs.writeFileSync(above, `${line}\n`);
      fs.writeFileSync(agents, RULES);
      expectSetup(setup(root, [], { LOOM_MODE: "code" }, homeFolder), {
        read: imported,
        because: above,
        label: `${at} ${line}`,
      });
    }
    fs.rmSync(above);
    // The root's CLAUDE.local.md importing through `~/`: a path outside the checkout as written counts as one from
    // a file above it, by setup's rule (the client was not run on this layout).
    const local = path.join(root, "CLAUDE.local.md");
    fs.writeFileSync(local, "Mine.\n@~/work/checkout/AGENTS.md\n");
    fs.writeFileSync(agents, RULES);
    expectSetup(setup(root, [], { LOOM_MODE: "code" }, at), {
      read: imported,
      because: local,
      label: `${at} CLAUDE.local.md`,
    });
    fs.rmSync(local);
    fs.rmSync(path.dirname(mine), { recursive: true });
  }
});

test("loom-setup writes nothing where no code index answers, and still removes there", () => {
  const root = scratch();
  execFileSync("git", ["init", "-q"], { cwd: root });
  const file = path.join(root, "CLAUDE.md");
  const home = scratch();
  saveInstall({ CLAUDE_PLUGIN_ROOT: "/plugin", CLAUDE_PLUGIN_OPTION_SERVER_URL: endpointFor("memory") }, { tmp: home });
  const memory = setup(root, [], { LOOM_MODE: "code" }, home);
  assert.equal(memory.status, 0, memory.stderr);
  assert.equal(
    memory.stdout,
    "loom: this install runs in memory mode, which leaves Loom's code index out: this checkout gets no block\n",
  );
  assert.equal(fs.existsSync(file), false);
  const invalid = setup(root, [], { CLAUDE_PLUGIN_OPTION_SERVER_URL: "http://localhost:7777" }, home);
  assert.match(invalid.stdout, /the installed MCP endpoint is invalid.*gets no block/);
  assert.equal(fs.existsSync(file), false);
  saveInstall({ CLAUDE_PLUGIN_ROOT: "/plugin", CLAUDE_PLUGIN_OPTION_SERVER_URL: endpointFor("code") }, { tmp: home });
  assert.match(setup(root, [], { LOOM_MODE: "memory" }, home).stdout, /wrote the Loom block to/);
  assert.match(setup(root, ["--remove"], { LOOM_MODE: "memory" }).stdout, EMPTIED);

  // A checkout a session looked up and found in no index.
  const bare = lookedUp(false);
  assert.equal(noBlockReason(bare.root, "both", ASKED), "", "another tmp: no lookup known");
  const unindexed = setup(bare.root, [], {}, bare.tmp);
  assert.equal(unindexed.stdout, "loom: no Loom code index holds this checkout: this checkout gets no block\n");
  assert.deepEqual(fs.readdirSync(bare.root), [".git"]);
  // One a lookup found in an index gets the block where its prompts get no pointers.
  const held = lookedUp(true);
  assert.match(setup(held.root, [], { LOOM_PROMPT_PACK: "off" }, held.tmp).stdout, /wrote the Loom block to/);
});

test("loom-setup in agent mode reads the hooks' lookup with the agent token saved for their server", () => {
  const root = scratch();
  execFileSync("git", ["init", "-q"], { cwd: root });
  const home = scratch();
  const hooks = "http://hooks.example";
  saveInstall(
    { CLAUDE_PLUGIN_ROOT: "/plugin", CLAUDE_PLUGIN_OPTION_SERVER_URL: `${hooks}/mcp?toolset=coding` },
    { tmp: home },
  );
  const agent = { LOOM_CLIENT_ID: "ci", LOOM_WORKLOAD_TOKEN: "proof" };
  const tokenFile = agentTokenPath({ ...agent, HOME: home });
  fs.mkdirSync(path.dirname(tokenFile), { recursive: true });
  const exp = Math.floor(Date.now() / 1000) + 3600;
  const saved = JSON.stringify({
    client_id: "ci",
    server: hooks,
    proof: proofHash(agent),
    exp,
    ttl: 7200,
    token: "agent-token",
  });
  fs.writeFileSync(tokenFile, saved);
  writeCache(root, { ts: Date.now(), indexed: false }, home, { serverUrl: hooks, token: "agent-token" });
  // The shell's own base names another server, where no exchange may go.
  const run = setup(root, [], { ...agent, LOOM_BASE_URL: "http://127.0.0.1:9" }, home);
  assert.equal(run.stdout, "loom: no Loom code index holds this checkout: this checkout gets no block\n", run.stderr);
  assert.equal(fs.readFileSync(tokenFile, "utf8"), saved);
});

/** What setup prints where prompts get pointers, ahead of what it did: the
 *  setting it read, and under `auto` what the last lookup found. */
const POINTERS_LINE =
  "loom: `prompt_pack` is `auto` and Loom indexes this checkout's own repository, so this checkout needs no block\n";
const POINTERS_SAID = `${POINTERS_LINE}loom: `;
const ON_SAID = "loom: `prompt_pack` is `on`, so this checkout needs no block\nloom: ";

test("loom-setup under auto writes no block where the last lookup found the checkout's own repository indexed, and removes the one it finds", () => {
  const file = ({ root }) => path.join(root, "CLAUDE.md");
  const text = (box) => fs.readFileSync(file(box), "utf8");
  // Indexed at setup time: prompts get the pointers here, and no file is created.
  const held = lookedUp(true);
  const none = setup(held.root, [], {}, held.tmp);
  assert.equal(none.status, 0, none.stderr);
  assert.equal(none.stdout, `${POINTERS_SAID}no Loom block in ${file(held)}\n`);
  assert.deepEqual(fs.readdirSync(held.root), [".git"]);
  // A block an earlier setup wrote goes; the file stays, empty, when the block was all it held.
  fs.writeFileSync(file(held), `${POINTED}\n`);
  assert.equal(setup(held.root, [], {}, held.tmp).stdout, `${POINTERS_SAID}${emptied(file(held))}`);
  assert.equal(text(held), "");
  // The team's own lines stay byte for byte.
  const rules = "# House rules\n\nUse tabs.\n";
  fs.writeFileSync(file(held), `${rules}\n${BLOCK}\n\n## After\n\nKept.\n`);
  assert.match(setup(held.root, [], {}, held.tmp).stdout, /removed the Loom block from/);
  assert.equal(text(held), `${rules}\n## After\n\nKept.\n`);
  assert.match(setup(held.root, [], {}, held.tmp).stdout, /no Loom block in/);
  assert.equal(text(held), `${rules}\n## After\n\nKept.\n`);
  fs.rmSync(file(held));
  // The entry's age does not matter: the prompt hook reads it the same way.
  writeCache(held.root, { ts: Date.now() - 60 * 60 * 1000, indexed: true, own: true }, held.tmp, ASKED);
  assert.match(setup(held.root, [], {}, held.tmp).stdout, /no Loom block in/);
  // Another server's answer, or another token's, is not this session's.
  for (const other of [{ LOOM_BASE_URL: "http://other.example" }, { LOOM_API_KEY: "another" }]) {
    assert.match(setup(held.root, [], other, held.tmp).stdout, /^loom: wrote the Loom block to/);
    assert.equal(text(held), `${BLOCK}\n`);
    assert.match(setup(held.root, [], {}, held.tmp).stdout, EMPTIED);
    assert.equal(text(held), "");
  }
  // An index matched through another remote, a fork's parent or the configured
  // repository is not searched under auto: the block.
  writeCache(held.root, { ts: Date.now(), indexed: true, own: false, matchedVia: "upstream" }, held.tmp, ASKED);
  assert.match(setup(held.root, [], {}, held.tmp).stdout, /^loom: wrote the Loom block to/);
  assert.equal(text(held), `${BLOCK}\n`);
  writeCache(held.root, { ts: Date.now(), indexed: true, own: true }, held.tmp, ASKED);
  assert.match(setup(held.root, [], {}, held.tmp).stdout, EMPTIED);
  // The same checkout with the pointers off, then on, whatever the index says.
  assert.match(setup(held.root, [], { LOOM_PROMPT_PACK: "off" }, held.tmp).stdout, /^loom: wrote the Loom block to/);
  assert.equal(text(held), `${BLOCK}\n`);
  assert.match(setup(held.root, [], { LOOM_PROMPT_PACK: "on" }, held.tmp).stdout, EMPTIED);
  assert.equal(text(held), "");
  // An index still being built, or one whose first index stopped, may send
  // no pointers: the block, under either setting, until a lookup finds it ready.
  for (const standing of [{ stage: "embedding", searchable: false }, { stage: "error" }]) {
    for (const env of [{}, { LOOM_PROMPT_PACK: "on" }]) {
      writeCache(held.root, { ts: Date.now(), indexed: true, own: true, ...standing }, held.tmp, ASKED);
      assert.match(setup(held.root, [], env, held.tmp).stdout, /^loom: wrote the Loom block to/, standing.stage);
      assert.equal(text(held), `${BLOCK}\n`);
      writeCache(held.root, { ts: Date.now(), indexed: true, own: true, stage: "ready" }, held.tmp, ASKED);
      assert.match(setup(held.root, [], env, held.tmp).stdout, EMPTIED);
    }
  }

  // Not known to be indexed (no lookup, or one the server did not answer): the
  // block. One a lookup found in no index gets none (the test above).
  const unknown = lookedUp(false);
  fs.rmSync(cachePathFor(unknown.root, unknown.tmp, ASKED));
  assert.match(setup(unknown.root, [], {}, unknown.tmp).stdout, /^loom: wrote the Loom block to/);
  assert.equal(text(unknown), `${BLOCK}\n`);
  writeCache(unknown.root, { ts: Date.now(), indexed: false, unresolved: true }, unknown.tmp, ASKED);
  assert.match(setup(unknown.root, [], {}, unknown.tmp).stdout, /already current/);
  // Once a lookup finds it, the next run removes the block.
  writeCache(unknown.root, { ts: Date.now(), indexed: true, own: true }, unknown.tmp, ASKED);
  assert.match(setup(unknown.root, [], {}, unknown.tmp).stdout, EMPTIED);
  assert.equal(text(unknown), "");
  // The session that saved the option decides, as for the mode.
  saveInstall({ CLAUDE_PLUGIN_ROOT: "/plugin", CLAUDE_PLUGIN_OPTION_PROMPT_PACK: "false" }, { tmp: unknown.tmp });
  assert.match(setup(unknown.root, [], {}, unknown.tmp).stdout, /^loom: wrote the Loom block to/);
  assert.equal(text(unknown), `${BLOCK}\n`);
});

test("where prompts get pointers, setup stops at a file it cannot change safely and leaves the import line", () => {
  const held = lookedUp(true);
  const file = path.join(held.root, "CLAUDE.md");
  // Two blocks: which one stays is the person's to say, with pointers too.
  const two = `${BLOCK}\n\nA paragraph.\n\n${POINTED}\n`;
  fs.writeFileSync(file, two);
  const stopped = setup(held.root, [], {}, held.tmp);
  assert.equal(stopped.status, 1);
  assert.match(stopped.stderr, /^loom: could not change the instruction file: .*CLAUDE\.md holds 2 Loom blocks/);
  assert.equal(fs.readFileSync(file, "utf8"), two);
  // The line that imports AGENTS.md may be the person's own: the block goes, the line stays.
  const agents = path.join(held.root, "AGENTS.md");
  fs.writeFileSync(file, "@AGENTS.md\n");
  fs.writeFileSync(agents, `# Rules\n\n${BLOCK}\n`);
  assert.equal(setup(held.root, [], {}, held.tmp).stdout, `${POINTERS_SAID}removed the Loom block from ${agents}\n`);
  assert.equal(fs.readFileSync(agents, "utf8"), "# Rules\n");
  assert.equal(fs.readFileSync(file, "utf8"), "@AGENTS.md\n");
  // An AGENTS.md that held only the block stays, empty; the line stays, and a second run changes nothing.
  fs.writeFileSync(agents, `${BLOCK}\n`);
  assert.equal(setup(held.root, [], {}, held.tmp).stdout, `${POINTERS_SAID}${emptied(agents)}`);
  assert.equal(fs.readFileSync(agents, "utf8"), "");
  assert.equal(setup(held.root, [], {}, held.tmp).stdout, `${POINTERS_SAID}no Loom block in ${agents}\n`);
  assert.equal(fs.readFileSync(file, "utf8"), "@AGENTS.md\n");
});

test("where prompts get pointers, one run of setup leaves no block in a file Claude Code reads", () => {
  const held = lookedUp(true);
  const claude = path.join(held.root, "CLAUDE.md");
  const agents = path.join(held.root, "AGENTS.md");
  const removed = (file) => `loom: removed the Loom block from ${file}\n`;
  const gone = (file) => `loom: ${emptied(file)}`;
  // Each plugin's setup wrote a file that holds only the block. With the CLAUDE.md empty Claude Code reads the
  // AGENTS.md, so its block goes in the same run. Without --write the run says so and changes nothing.
  fs.writeFileSync(claude, `${BLOCK}\n`);
  fs.writeFileSync(agents, `${POINTED}\n`);
  const take = (file) =>
    `loom: remove the Loom block, the lines from \`<!-- loom:start\` to \`<!-- loom:end -->\`, from ${file}, ` +
    "which then holds nothing else\n";
  const shown = setup(held.root, [], {}, held.tmp, { print: true });
  assert.equal(shown.stdout, `${POINTERS_LINE}${take(claude)}${take(agents)}${UNWRITTEN}`);
  assert.deepEqual(
    [claude, agents].map((f) => fs.readFileSync(f, "utf8")),
    [`${BLOCK}\n`, `${POINTED}\n`],
  );
  const both = setup(held.root, [], {}, held.tmp);
  assert.equal(both.status, 0, both.stderr);
  assert.equal(both.stdout, POINTERS_LINE + gone(claude) + gone(agents));
  assert.deepEqual(
    [claude, agents].map((f) => fs.readFileSync(f, "utf8")),
    ["", ""],
  );
  // Claude Code reads the AGENTS.md beside a CLAUDE.md without text, empty or not.
  assert.equal(setup(held.root, [], {}, held.tmp).stdout, `${POINTERS_SAID}no Loom block in ${agents}\n`);
  // The team's lines in that AGENTS.md stay byte for byte.
  fs.writeFileSync(claude, `${BLOCK}\n`);
  fs.writeFileSync(agents, `# Rules\n\n${BLOCK}\n`);
  assert.equal(setup(held.root, [], {}, held.tmp).stdout, POINTERS_LINE + gone(claude) + removed(agents));
  assert.equal(fs.readFileSync(claude, "utf8"), "");
  assert.equal(fs.readFileSync(agents, "utf8"), "# Rules\n");
  // An AGENTS.md setup cannot change safely stops the run before it changes any file.
  const two = `${BLOCK}\n\n${POINTED}\n`;
  fs.writeFileSync(claude, `${BLOCK}\n`);
  fs.writeFileSync(agents, two);
  const stopped = setup(held.root, [], {}, held.tmp);
  assert.equal(stopped.status, 1);
  assert.equal(stopped.stdout, "");
  assert.match(stopped.stderr, /AGENTS\.md holds 2 Loom blocks/);
  assert.deepEqual(
    [claude, agents].map((f) => fs.readFileSync(f, "utf8")),
    [`${BLOCK}\n`, two],
  );
  // Without --write the run stops at the same step and prints no change.
  const stoppedShown = setup(held.root, [], {}, held.tmp, { print: true });
  assert.deepEqual([stoppedShown.status, stoppedShown.stdout], [1, ""]);
  assert.match(stoppedShown.stderr, /AGENTS\.md holds 2 Loom blocks/);
  // `--remove` takes out one block, the one in the file Claude Code reads, and leaves the AGENTS.md beside it.
  fs.writeFileSync(claude, `${BLOCK}\n`);
  fs.writeFileSync(agents, `${BLOCK}\n`);
  assert.equal(setup(held.root, ["--remove"], {}, held.tmp).stdout, `loom: ${emptied(claude)}`);
  assert.equal(fs.readFileSync(agents, "utf8"), `${BLOCK}\n`);
});

/** The repository-documents notice `code.repos` serves while a repository's own Markdown is off. */
const DOCUMENTS_NOTICE =
  "Loom can mark docs in widgets when the code they describe changes. Turning it on also puts " +
  "widgets' Markdown in loom_search and the file hook for everyone who reads widgets, and makes " +
  "Loom's copies read-only (you edit the file and commit). Run loom docs enable --repo widgets in your terminal.";

test("the lookup keeps the repository-documents notice code.repos serves, and none from a server without it", async () => {
  const tmp = scratch();
  const root = path.join(tmp, "checkout");
  fs.mkdirSync(root);
  const row = { org: "acme", namespace: "widgets", repo: "acme/widgets", branch: "main", primary_namespace: "widgets" };
  const lookup = (documents) =>
    resolveIndexedRepo(root, {
      env: { LOOM_CODE_REPO: "acme/widgets" },
      tmp,
      post: async (op) => (op === "code.repos" ? { repos: [{ ...row, documents }] } : { git_head: "abc" }),
      token: "t",
    });
  assert.equal((await lookup({ enabled: false, notice: DOCUMENTS_NOTICE })).documentsNotice, DOCUMENTS_NOTICE);
  assert.equal(readCache(root, Date.now(), tmp, { token: "t" }).documentsNotice, DOCUMENTS_NOTICE);
  fs.rmSync(cachePathFor(root, tmp, { token: "t" }));
  assert.equal((await lookup(undefined)).documentsNotice, "");
});

test("loom-setup relays the repository-documents notice of the hooks' last lookup after its own lines", () => {
  const { root, tmp } = lookedUp(false);
  writeCache(root, { ts: Date.now(), indexed: true, own: false, documentsNotice: DOCUMENTS_NOTICE }, tmp, ASKED);
  // Without --write the notice follows the line that says setup changed no file, and the block ends the output.
  const file = path.join(realPath(root), "CLAUDE.md");
  assert.equal(
    setup(root, [], {}, tmp, { print: true }).stdout,
    `loom: add the Loom block below to ${file}\n${UNWRITTEN}loom: ${DOCUMENTS_NOTICE}\n\n${BLOCK}\n`,
  );
  const run = setup(root, [], {}, tmp);
  assert.equal(run.status, 0, run.stderr);
  assert.equal(
    run.stdout,
    `loom: wrote the Loom block to ${path.join(realPath(root), "CLAUDE.md")}\nloom: ${DOCUMENTS_NOTICE}\n`,
  );
  // Taking the block out is not setting Loom up: the notice is not repeated.
  assert.doesNotMatch(setup(root, ["--remove"], {}, tmp).stdout, /mark docs/);
});

test("loom-setup reads the prompt's pointers as the last session saved them, else as the environment says", () => {
  const root = scratch();
  execFileSync("git", ["init", "-q"], { cwd: root });
  const file = path.join(root, "CLAUDE.md");
  const written = () => fs.readFileSync(file, "utf8");
  // Claude Code: the option reaches the SessionStart hook, which saves the answer.
  const home = scratch();
  saveInstall({ CLAUDE_PLUGIN_ROOT: "/plugin", CLAUDE_PLUGIN_OPTION_PROMPT_PACK: "true" }, { tmp: home });
  // The line names the setting: under `on` setup asks no lookup whether an index holds the checkout.
  assert.equal(setup(root, [], {}, home).stdout, `${ON_SAID}no Loom block in ${file}\n`);
  assert.equal(fs.existsSync(file), false);
  // A session that turned off everything a prompt gets, by the option or for itself
  // alone, saved the same answer: the committed file stays without a block.
  for (const silenced of [{ CLAUDE_PLUGIN_OPTION_PROMPT_CONTEXT: "false" }, { LOOM_PROMPT_CONTEXT: "off" }]) {
    saveInstall(
      { CLAUDE_PLUGIN_ROOT: "/plugin", CLAUDE_PLUGIN_OPTION_PROMPT_PACK: "true", ...silenced },
      { tmp: home },
    );
    assert.match(setup(root, [], silenced, home).stdout, /no Loom block in/);
    assert.equal(fs.existsSync(file), false);
  }
  // The pointers option back at its default, in a checkout nothing found
  // indexed: the next run writes the block, whatever the variable says.
  saveInstall({ CLAUDE_PLUGIN_ROOT: "/plugin" }, { tmp: home });
  assert.match(setup(root, [], { LOOM_PROMPT_PACK: "on" }, home).stdout, /^loom: wrote the Loom block to/);
  assert.equal(written(), `${BLOCK}\n`);
  // A wiring with no install option (Codex, a hand-wired client): the environment's
  // pointers switch, and LOOM_PROMPT_CONTEXT changes nothing.
  assert.match(setup(root, [], { LOOM_PROMPT_PACK: "on" }).stdout, EMPTIED);
  assert.equal(written(), "");
  assert.match(setup(root, [], { LOOM_PROMPT_PACK: "on", LOOM_PROMPT_CONTEXT: "off" }).stdout, /no Loom block in/);
  assert.match(setup(root, [], { LOOM_PROMPT_CONTEXT: "off" }).stdout, /^loom: wrote the Loom block to/);
  assert.equal(written(), `${BLOCK}\n`);
});

test("the integration page shows the block setup writes", () => {
  const page = fileURLToPath(new URL("../../../docs/features/integrations/claude-code.md", import.meta.url));
  // a Windows checkout may hold the page with CRLF line endings
  const text = fs.readFileSync(page, "utf8").replace(/\r\n/g, "\n");
  assert.ok(text.includes(BLOCK), "the block");
  assert.equal(text.split("<!-- loom:start (managed").length, 2, "and no other");
});

test("loom-setup under the Codex plugin prints the block for AGENTS.md, and writes it there with --write", () => {
  const root = scratch();
  execFileSync("git", ["init", "-q"], { cwd: root });
  const script = fileURLToPath(new URL("../../codex-plugin/bin/loom-setup.mjs", import.meta.url));
  const home = scratch();
  const run = (args) =>
    spawnSync(process.execPath, [script, ...args], {
      cwd: root,
      encoding: "utf8",
      env: hostEnv({
        PATH: process.env.PATH,
        HOME: home,
        TMPDIR: home,
        LOOM_MODE: "code",
        CLAUDE_PLUGIN_OPTION_SERVER_URL: endpointFor("memory"),
      }),
    });
  // With no flags it prints the block and the file, and changes none.
  const agents = path.join(root, "AGENTS.md");
  const shown = run([]);
  assert.equal(shown.status, 0, shown.stderr);
  assert.equal(shown.stdout, `loom: add the Loom block below to ${agents}\n${UNWRITTEN}\n${BLOCK}\n`);
  assert.deepEqual(fs.readdirSync(root), [".git"]);
  const r = run(["--write"]);
  assert.equal(r.status, 0, r.stderr);
  assert.equal(fs.readFileSync(agents, "utf8"), `${BLOCK}\n`);
  assert.equal(fs.existsSync(path.join(root, "CLAUDE.md")), false);
});

test("the status check warns about a checkout without the current block and passes with it", async () => {
  const fetchImpl = async () => ({ status: 503, json: async () => ({}) });
  const base = { serverUrl: "http://127.0.0.1:9", token: "", scope: {}, fetchImpl, tempDirectory: scratch() };
  const line = async (instructions) =>
    (await clientStatus({ ...base, instructions })).checks.find((c) => c.name === "instructions");
  assert.equal(await line(undefined), undefined, "outside a checkout: no line");
  assert.deepEqual(await line({ file: "/r/CLAUDE.md", state: "current" }), {
    name: "instructions",
    grade: "PASS",
    detail: "/r/CLAUDE.md holds the Loom instruction block",
  });
  const missing = await line({ file: "/r/CLAUDE.md", state: "missing", client: "claude-code" });
  assert.equal(missing.grade, "WARN");
  assert.match(
    missing.detail,
    /has no Loom instruction block, so the agent rarely calls Loom's code tools here; `\/clickhouse-loom:loom-setup` shows the block to add/,
  );
  const outdated = await line({ file: "/r/AGENTS.md", state: "outdated", client: "codex" });
  assert.equal(outdated.grade, "WARN");
  assert.match(outdated.detail, /`\$loom-setup` shows the current one/);
  // Where prompts get pointers: no line for a file without a block, a warning for one with it.
  assert.equal(await line({ file: "/r/CLAUDE.md", state: "none", client: "claude-code" }), undefined);
  assert.deepEqual(await line({ file: "/r/AGENTS.md", state: "unneeded", client: "codex" }), {
    name: "instructions",
    grade: "WARN",
    detail:
      "/r/AGENTS.md holds a Loom instruction block, which a checkout whose prompts get Loom's code pointers " +
      "does not need; `$loom-setup` shows how to remove it",
  });
  // The block in AGENTS.md under Claude Code: the line names the rule that makes the client read it.
  assert.deepEqual(await line({ file: "/r/AGENTS.md", state: "current", client: "claude-code" }), {
    name: "instructions",
    grade: "PASS",
    detail:
      "/r/AGENTS.md holds the Loom instruction block; Claude Code reads AGENTS.md where no CLAUDE.md holds text, " +
      "or through one that imports it",
  });
  assert.equal(
    (await line({ file: "/r/AGENTS.md", state: "current", client: "codex" })).detail,
    "/r/AGENTS.md holds the Loom instruction block",
  );
  const unread = { file: "/r/AGENTS.md", state: "unread", client: "claude-code", because: "/CLAUDE.md" };
  assert.deepEqual(await line(unread), {
    name: "instructions",
    grade: "WARN",
    detail:
      "/r/AGENTS.md holds the Loom instruction block, and Claude Code does not read that file on this machine, " +
      "where /CLAUDE.md holds text; " +
      "`/clickhouse-loom:loom-setup` shows the line that imports it, for the root's CLAUDE.md",
  });
  assert.deepEqual(await line({ file: "/r/CLAUDE.md", state: "alone", client: "claude-code" }), {
    name: "instructions",
    grade: "WARN",
    detail:
      "/r/CLAUDE.md holds only the Loom instruction block, so Claude Code reads it and not this repository's " +
      "AGENTS.md; `/clickhouse-loom:loom-setup` shows how to move the block into AGENTS.md",
  });
  // A CLAUDE.md a link shares: the warning names no command, since setup does not clear that file.
  const linked = { file: "/r/CLAUDE.md", state: "linked", client: "claude-code", shadows: "/r/AGENTS.md" };
  assert.deepEqual(await line(linked), {
    name: "instructions",
    grade: "WARN",
    detail:
      "/r/CLAUDE.md holds only the Loom instruction block, so Claude Code reads it and not /r/AGENTS.md; " +
      SHARED_BY_LINK,
  });
});

test("a root CLAUDE.local.md that imports AGENTS.md through a symbolic link inside the checkout leaves it read", () => {
  // Claude Code 2.1.335 on macOS reads `.claude/AGENTS.md` through `@config/AGENTS.md` there, `config` a link to
  // `.claude`, and through `@.claude/agents.md`, and no AGENTS.md beside a CLAUDE.local.md without such a line.
  const root = scratch();
  execFileSync("git", ["init", "-q"], { cwd: root });
  const [agents, local] = [path.join(root, ".claude", "AGENTS.md"), path.join(root, "CLAUDE.local.md")];
  fs.mkdirSync(path.dirname(agents));
  fs.writeFileSync(agents, `${RULES}\n${BLOCK}\n`);
  fs.symlinkSync(".claude", path.join(root, "config"), "junction");
  fs.writeFileSync(local, "Mine.\n");
  assert.equal(instructionStatus(root, "claude-code").state, "unread");
  fs.writeFileSync(local, "Mine.\n@config/AGENTS.md\n");
  assert.deepEqual(instructionStatus(root, "claude-code"), { file: agents, state: "current", client: "claude-code" });
  assert.deepEqual(apply(root, { client: "claude-code" }), { file: agents, action: "unchanged" });
  assert.equal(fs.existsSync(path.join(root, "CLAUDE.md")), false);
  // Another letter case reads the file only where the file system ignores letter case, through the link too.
  const folds = fs.existsSync(path.join(root, ".claude", "agents.md"));
  for (const line of ["@.claude/agents.md", "@CONFIG/AGENTS.md"]) {
    fs.writeFileSync(local, `Mine.\n${line}\n`);
    assert.equal(instructionStatus(root, "claude-code").state, folds ? "current" : "unread", line);
  }
});

test("the repository's own import picks the block's file by its spelling, on every file system", () => {
  // `@agents.md` reads AGENTS.md where the file system ignores letter case and nothing where it does not:
  // the block stays in the CLAUDE.md, so every machine of the repository picks the same file.
  const root = scratch();
  fs.writeFileSync(path.join(root, "AGENTS.md"), "# Rules\n");
  fs.writeFileSync(path.join(root, "CLAUDE.md"), "# Project\n\n@agents.md\n");
  assert.equal(instructionFile(root, "claude-code"), path.join(root, "CLAUDE.md"));
  // An import through a symbolic link inside the repository, which Claude Code follows: the
  // block goes in the file it names, on every machine of the repository.
  fs.mkdirSync(path.join(root, ".claude"));
  fs.writeFileSync(path.join(root, ".claude", "AGENTS.md"), "# Rules\n");
  fs.symlinkSync(".claude", path.join(root, "config"), "junction");
  fs.writeFileSync(path.join(root, "CLAUDE.md"), "# Project\n\n@config/AGENTS.md\n");
  assert.equal(instructionFile(root, "claude-code"), path.join(root, ".claude", "AGENTS.md"));
});
