// The instruction block Loom's setup prints for a repository's instruction
// file, and writes there when asked to (`--write`): CLAUDE.md for Claude
// Code, or the AGENTS.md it reads where no CLAUDE.md holds text, and AGENTS.md
// for Codex. Setup deletes no file. An agent follows what
// its project's instruction file says and rarely acts on a tool listing or a
// server's instructions alone. The block is one text, kept between two
// markers so setup can replace or remove it and nothing else. It names code
// tools only: the hooks already put Loom's memory in a session.
//
// Every request of every session re-reads the block: each line states one
// fact the agent acts on (when a search of the index is worth a request,
// which call reads several definitions at once, which tools answer for a
// definition's callers and tests, that results need checking).
//
// A checkout whose prompts get the index's pointers (`promptsGetPointers`)
// holds no block: the prompt hook has searched the index with the prompt
// before the agent reads it (`lib/prompt-pack.mjs`), and the pointer block of
// a search answer says of itself that its lines are candidates to check and
// that a search is for a task none fits. A block there would say that again
// on every request. A prompt that gets no such block has no line there that
// names the search. A named definition, callers or impact question is one:
// its answer opens with a line of its own. So is a prompt the hook sends
// nothing for: among others a self-contained request, a local-only change, a
// memory question and a search answer the index does not rate low-risk and
// no pick worded high or medium, and
// every prompt of a session with `prompt_context` off unless what started it
// put the pointers in the prompt. Nothing the hook sends names the read of
// several definitions. Only the tool listing names it, which an agent rarely
// acts on alone.
import { existsSync, lstatSync, readFileSync, readlinkSync, realpathSync, statSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { basename, dirname, join, relative, resolve, sep } from "node:path";

import { planeEnabled, promptPointersSetting, realPath } from "./loom-client.mjs";
import { cachedUnindexed, indexStanding, ownIndexed } from "./repo-scope.mjs";
import { readJsonFile, tmpStatePath, writeJsonFile } from "./tmp-state.mjs";

const START = "<!-- loom:start (managed by Loom setup: edits here are overwritten) -->";
const END = "<!-- loom:end -->";
/** The block as a file holds it, whatever the start marker's note says. The
 *  start marker is one line, and the match never runs past a second one: a
 *  start marker that lost its `-->` or its end is not paired with a later
 *  block's, which would take in the text between them. */
const BLOCK_RE = /<!-- loom:start[^>\n]*-->(?:(?!<!-- loom:start)[\s\S])*?<!-- loom:end -->/;
/** A marker's opening, whole or cut short: outside a block it is unpaired. */
const MARKER_RE = /<!-- loom:(?:start|end)/;
/** The header line `loom instructions sync` writes, matched whole and alone
 *  on its line. A line breaks only at `\n`, as for the sync command's `re.M`
 *  (the `m` flag also breaks one at `\r`, U+2028 and U+2029). The source
 *  excludes U+001C-U+001F and U+0085, which only Python's `\s` holds, and
 *  U+FEFF, which only JavaScript's holds: the sync command's header pattern
 *  has the same class, so both engines refuse the same sources. Fence-blind,
 *  as BLOCK_RE is. */
const SYNC_LINE_RE =
  /(?<![^\n])<!-- loom-sync: generated from [^\s()\x1c-\x1f\x85\uFEFF]+ \(sha256:[0-9a-f]{12}\);[^\n]*-->[ \t]*\r?(?![^\n])/;
/** The generated block's last line. */
const SYNC_END = "<!-- loom-sync: end -->";
/** The opening the header line and the end line share. */
const SYNC_PREFIX = "<!-- loom-sync:";
const BOM = "\uFEFF";

// Nothing has searched the index for the agent: the block says when a search
// of it is worth a request, and asks for none before the agent's own search.
// A line that puts the search ahead of that search costs every task a tool
// lookup and the call, also where the agent's own command finds the code.
//
// The second line is the read. An agent that can name the definitions it
// wants spends a request locating them and another reading them; this call
// returns their bodies and tests in one reply. Only for two or more: a single
// definition costs the agent one command of its own, and the reply holds the
// whole body. The line names the tool, its argument and the two forms a name
// takes, which an agent that has not loaded the schema cannot see, and no
// more: the client loads the schema, which says the rest, through its tool
// search.
const LINES = [
  "- Call `loom_code_search` only when your own search misses the code or the task names no file or symbol.",
  "- `loom_code_edit_context` with `names` (`symbol` or `path:symbol`) reads two or more definitions you can name, " +
    "and their tests, in one call.",
  "- `loom_code_callers` and `loom_code_impact` give a symbol's callers and tests.",
  "- The index holds committed code: check what it returns against the files.",
];

/** The block, markers included, with no final newline. The blank lines
 *  inside the markers are the ones a Markdown formatter adds, so formatting
 *  the file leaves the block as setup wrote it. */
export function instructionBlock() {
  return [START, "", "## Loom", "", ...LINES, "", END].join("\n");
}

/** Where the block `loom instructions sync` generated starts in `text`, or
 *  -1: the block the sync command parses, one header line with its end after
 *  that line and no other `<!-- loom-sync:` in the text. A header inside a code
 *  fence counts, as it does for the sync command, so both take the same block.
 *  A file the sync command calls malformed has none: a header with no end
 *  after it, one with placeholders such as a fenced example of the format, a
 *  second header or a second end. */
function generatedAt(text) {
  if (text.split(SYNC_PREFIX).length !== 3) return -1;
  const header = SYNC_LINE_RE.exec(text);
  return header && text.includes(SYNC_END, header.index + header[0].length) ? header.index : -1;
}

/** Where `withBlock` puts a block into `text` that holds none: the index of
 *  the header of the block `loom instructions sync` generated, read after a
 *  byte order mark, or -1 for after its last line. */
const insertAt = (text) => generatedAt(text.startsWith(BOM) ? text.slice(1) : text);

/** `text` holding `block`: in place of the block it has, else directly above
 *  a block `loom instructions sync` generated, so setup writes nothing below
 *  it, else after its last line. The block takes the line ending the file
 *  uses. A byte order mark stays first, and the rules read the text after it. */
export function withBlock(text, block) {
  if (text.startsWith(BOM)) return BOM + withBlock(text.slice(1), block);
  const eol = text.includes("\r\n") ? "\r\n" : "\n";
  const own = block.replaceAll("\n", eol);
  if (BLOCK_RE.test(text)) return text.replace(BLOCK_RE, () => own);
  const at = insertAt(text);
  if (at >= 0) {
    const before = text.slice(0, at);
    const gap = !before || before.endsWith(eol + eol) ? "" : eol;
    return `${before}${gap}${own}${eol}${eol}${text.slice(at)}`;
  }
  const gap = !text || text.endsWith(eol + eol) ? "" : text.endsWith(eol) ? eol : eol + eol;
  return `${text}${gap}${own}${eol}`;
}

/** `text` without its block and the blank line setup put before it. A file
 *  that ended with no line ending, or with a blank line, before setup added
 *  the block ends with one line ending after it. A blank line setup added
 *  between the text and a block it put above a generated block stays. A byte
 *  order mark stays first. */
export function withoutBlock(text) {
  if (text.startsWith(BOM)) return BOM + withoutBlock(text.slice(1));
  const found = BLOCK_RE.exec(text);
  if (!found) return text;
  const before = text.slice(0, found.index);
  const after = text.slice(found.index + found[0].length).replace(/^\r?\n/, "");
  if (!after) return before.replace(/(\r?\n)\r?\n$/, "$1");
  return before + (before === "" || /\n\r?\n$/.test(before) ? after.replace(/^\r?\n/, "") : after);
}

/** Whether `text` holds the block: "current", "outdated" (an older plugin's
 *  wording or an edited one) or "missing". Whitespace is not compared: a
 *  formatter that re-wraps the lines leaves the block current. */
export function blockState(text) {
  const found = BLOCK_RE.exec(text);
  if (!found) return "missing";
  const words = (t) => t.split(/\s+/).join(" ");
  return words(found[0]) === words(instructionBlock()) ? "current" : "outdated";
}

/** The files a run of setup reads: the disk, with the text the run stages
 *  (`changes`, {file, text} under `fileKey`) in place of the disk's. A run
 *  that prints its change and one that writes it stage the same changes, so
 *  both decide alike, also where one change decides the next. Keyed by the
 *  file, a change to AGENTS.md is what a CLAUDE.md that links to it reads,
 *  through a symbolic link or a hard one. */
function stagedView() {
  const changes = new Map();
  /** The text the run staged for `file`, undefined where it staged none (no
   *  lookup of the file while nothing is staged, as in `DISK`). */
  const staged = (file) => (changes.size ? changes.get(fileKey(file))?.text : undefined);
  return {
    changes,
    staged,
    stage: (file, text) => changes.set(fileKey(file), { file, text }),
    /** The file's text, "" where it cannot be read. */
    read: (file) => staged(file) ?? tried(() => readFileSync(file, "utf8")) ?? "",
    exists: (file) => staged(file) !== undefined || existsSync(file),
  };
}

/** The key a change to `file` is staged under: its device and inode where
 *  the file exists, which every name of the file shares, symbolic or hard;
 *  else `linksResolved`, the path its links resolve to where the file system
 *  reports no inode, and the path as given where the file is missing (no step
 *  stages two names of a missing file). */
function fileKey(file) {
  const id = tried(() => statSync(file, { bigint: true }));
  return id?.ino ? `${id.dev}:${id.ino}` : linksResolved(file);
}

/** The files as they are. Nothing stages a change here. */
const DISK = stagedView();

/** The file's text for a write, "" where there is no file. Throws for a file
 *  that cannot be read and for bytes that are not UTF-8: a write from either
 *  would change what is outside the markers. A byte order mark stays. */
function readWhole(file, view) {
  const staged = view.staged(file);
  if (staged !== undefined) return staged;
  let bytes;
  try {
    bytes = readFileSync(file);
  } catch (e) {
    if (e.code === "ENOENT") return "";
    throw e;
  }
  try {
    return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
  } catch {
    throw new Error(`${file} is not UTF-8 text, so setup cannot change it and keep the rest as it is`);
  }
}

const claudeFiles = (root) => [join(root, "CLAUDE.md"), join(root, ".claude", "CLAUDE.md")];
const agentsFiles = (root, view) =>
  [join(root, "AGENTS.md"), join(root, ".claude", "AGENTS.md")].filter((f) => view.exists(f));
const holdsBlock = (file, view) => BLOCK_RE.test(view.read(file));
/** What `file` holds outside a block: "" for a file setup alone wrote. */
const ownText = (file, view) => view.read(file).replace(BLOCK_RE, "").trim();
/** Whether `file` holds text outside HTML comments. Claude Code reads
 *  AGENTS.md beside a CLAUDE.md that holds none, as it does where there is no
 *  CLAUDE.md. A Loom block is text: its markers are comments, its lines not. */
const hasText = (file, view) =>
  view
    .read(file)
    .split(/<!--[\s\S]*?-->/)
    .some((part) => part.trim() !== "");
/** The line of `claude` that imports `agents`: its path from that file's folder. */
const importLine = (claude, agents) => `@${relative(dirname(claude), agents).split(sep).join("/")}`;

/** The AGENTS.md Claude Code reads where no CLAUDE.md holds text: at the root
 *  or under `.claude/`, the one that holds a block first. Undefined where
 *  the repository has neither. */
function agentsFile(root, view) {
  const files = agentsFiles(root, view);
  return files.find((f) => holdsBlock(f, view)) || files[0];
}

/** `file` with its symbolic links resolved and its letter case kept, unlike
 *  `realPath`; as given where the file is missing. */
function linksResolved(file) {
  return tried(() => realpathSync(file)) ?? file;
}

/** What `read()` returns, undefined where it throws. */
function tried(read) {
  try {
    return read();
  } catch {
    return undefined;
  }
}

/** Whether `file` has another name through a hard link, which changes with
 *  it; false where `statSync` fails (a missing file). */
function hardLinked(file) {
  return (tried(() => statSync(file).nlink) ?? 1) > 1;
}

/** `p` in the file system's letter case where it holds no symbolic link and
 *  differs from the file system's name in letter case alone, which the file
 *  system ignores; as written otherwise, so a path through a link stays
 *  apart: Claude Code does not follow an import from a file above the
 *  checkout through a linked home folder. */
function diskCase(p) {
  const disk = realPath(p);
  return linksResolved(p) === p && disk.toLowerCase() === p.toLowerCase() ? disk : p;
}

/** The CLAUDE.md of Claude Code's own configuration folder, spelled as the
 *  client knows it: HOME (USERPROFILE on Windows) or CLAUDE_CONFIG_DIR as
 *  written. */
function clientFile() {
  return join(process.env.CLAUDE_CONFIG_DIR || join(homedir(), ".claude"), "CLAUDE.md");
}

/** Whether a line of `file` imports `target`: `@` and the path, from the
 *  file's folder, from the home folder (`~/`) or whole. A line inside a
 *  fenced code block is none: Claude Code evaluates no import there. Both
 *  sides are named by `spelling`. */
function imports(file, target, spelling, view) {
  const want = spelling(target);
  let fence = "";
  return view
    .read(file)
    .split(/\r?\n/)
    .some((line) => {
      const text = line.trim();
      const mark = /^(?:`{3,}|~{3,})/.exec(text)?.[0];
      // A fence ends at a run of its own character, at least as long.
      if (mark && !fence) fence = mark;
      else if (mark?.startsWith(fence)) fence = "";
      const to = !mark && !fence && /^@(\S+)$/.exec(text)?.[1];
      return Boolean(to) && spelling(resolve(dirname(file), to.replace(/^~(?=\/)/, homedir()))) === want;
    });
}

/** The file outside the repository's CLAUDE.md that makes Claude Code leave
 *  the repository's `agents` file unread, undefined where there is none: a
 *  CLAUDE.local.md at the root, or a CLAUDE.md (also under `.claude/`) or a
 *  CLAUDE.local.md in a folder above the root, with text in it. Where one of
 *  them imports `agents`, the client reads it through that line and there is
 *  none. The CLAUDE.md of the client's own configuration folder (`~/.claude`,
 *  or the one CLAUDE_CONFIG_DIR names) is not one, also above the checkout:
 *  the client reads it in every checkout, and AGENTS.md beside it (Claude
 *  Code 2.1.333, whose listing of loaded files shows the rule). The client
 *  knows that file only as `clientFile` spells it: a file above the checkout
 *  is that one where its path, or the path its links resolve to, is that
 *  spelling. So a dotfiles link in its place is the client's own, and so is
 *  another file that links to a plain one; a file that reaches a dotfiles
 *  file, and a file under another letter case or through a linked folder,
 *  are ones above the checkout (checked on Claude Code 2.1.335 on macOS). An
 *  import line is named as `diskCase` names it, or from the root's
 *  CLAUDE.local.md as `localSpelling` does. */
function agentsUnreadFor(root, agents, view) {
  const names = ["CLAUDE.md", join(".claude", "CLAUDE.md"), "CLAUDE.local.md"];
  const local = join(root, "CLAUDE.local.md");
  // From the root's CLAUDE.local.md the client follows an import of a path inside the checkout through a
  // symbolic link there or under another letter case (Claude Code 2.1.335 on macOS); a path outside it is
  // named as from a file above the checkout.
  const localSpelling = (p) => (p.startsWith(root + sep) ? realPath(p) : diskCase(p));
  const files = [local];
  let dir = root;
  while (dir !== dirname(dir)) {
    dir = dirname(dir);
    files.push(...names.map((name) => join(dir, name)));
  }
  const user = clientFile();
  const own = files.filter((file) => hasText(file, view) && file !== user && linksResolved(file) !== user);
  return own.some((file) => imports(file, agents, file === local ? localSpelling : diskCase, view))
    ? undefined
    : own[0];
}

/** The file the block belongs in, the same one on every machine: no file
 *  outside the repository changes it. Codex reads AGENTS.md. Claude Code
 *  reads CLAUDE.md at the root or under `.claude/`, and an AGENTS.md that
 *  file imports (`imports`: a line `@AGENTS.md`, the path from the
 *  CLAUDE.md's folder), so a repository both agents work in keeps one copy. Where it finds no
 *  CLAUDE.md with text, Claude Code reads the repository's AGENTS.md, and a
 *  block in a CLAUDE.md beside that file would end it: the block goes in the
 *  AGENTS.md. Of the files Claude Code reads, the one that already holds a
 *  block keeps it. */
export function instructionFile(root, client, view = DISK) {
  const agents = join(root, "AGENTS.md");
  if (client === "codex") return agents;
  const files = claudeFiles(root);
  const own = files.find((f) => hasText(f, view));
  if (!own) {
    const repoAgents = agentsFile(root, view);
    if (repoAgents) return repoAgents;
    return files.find((f) => view.exists(f)) || files[0];
  }
  // The repository's own import by its letter case as written, so a file system
  // that folds case picks no other file, and through a symbolic link inside it,
  // which Claude Code 2.1.335 follows on macOS.
  const shared = [agents, join(root, ".claude", "AGENTS.md")].find((f) => imports(own, f, linksResolved, view));
  return [...files, ...(shared ? [shared] : [])].find((f) => holdsBlock(f, view)) || shared || own;
}

/** The CLAUDE.md that holds the Loom block and nothing else beside an
 *  AGENTS.md with text of the repository's own, "" where there is none.
 *  Only setup writes such a file, and with it Claude Code reads the block in
 *  place of the repository's instructions. */
function blockOnlyClaude(root, client, view = DISK) {
  const present = claudeFiles(root).filter((f) => hasText(f, view));
  if (client === "codex" || present.length !== 1 || !agentsFiles(root, view).some((f) => ownText(f, view))) return "";
  const [claude] = present;
  return holdsBlock(claude, view) && !ownText(claude, view) ? claude : "";
}

/** The AGENTS.md with the repository's own text that a block-only `claude`
 *  (`blockOnlyClaude`) keeps unread, where setup does not clear that
 *  CLAUDE.md; "" where it does. Setup writes no link: a CLAUDE.md reached
 *  through a symbolic one (the file or its `.claude` folder), one an
 *  AGENTS.md links to, or one with a hard link is the person's layout, and
 *  emptying it, which truncates the file in place, would empty a file the
 *  layout shares, an AGENTS.md or one outside the repository. An AGENTS.md
 *  is that file where it is the same file (`fileKey`), also through a link
 *  spelled in another letter case where the file system ignores case. */
function agentsHiddenByLink(root, claude, view = DISK) {
  const key = fileKey(claude);
  const agents = agentsFiles(root, view);
  if (!hardLinked(claude) && !throughLink(root, claude) && !agents.some((f) => fileKey(f) === key)) return "";
  return agents.find((f) => ownText(f, view));
}

/** The file a change to `file` lands in where a part of it below `root` is a
 *  symbolic link, "" where none is or where that file is `file` itself. A
 *  link that names a missing file, and a missing file under a linked folder,
 *  land where the link points; a relative link from the folder it is in. */
function landsIn(root, file) {
  if (!throughLink(root, file)) return "";
  const target =
    tried(() => realpathSync(file)) ??
    tried(() => resolve(linksResolved(dirname(file)), readlinkSync(file))) ??
    tried(() => join(realpathSync(dirname(file)), basename(file)));
  return target && target !== file ? target : "";
}

/** What else a change to `file` reaches: `target`, the file it lands in
 *  through a symbolic link (`landsIn`), and `hardLinked` where the file has
 *  another name through a hard link, which changes with it. */
function reach(root, file) {
  const target = landsIn(root, file);
  return { ...(target ? { target } : {}), ...(hardLinked(file) ? { hardLinked: true } : {}) };
}

/** Whether a part of `file` below `root` is a symbolic link. */
function throughLink(root, file) {
  for (let at = file; at !== root && at !== dirname(at); at = dirname(at)) {
    try {
      if (lstatSync(at).isSymbolicLink()) return true;
    } catch {
      // A missing part is no link.
    }
  }
  return false;
}

/** {importer, because, spelled}: the CLAUDE.md that has to import the
 *  repository's AGENTS.md for Claude Code to read it on this machine, the
 *  root's, where no CLAUDE.md holds text and a file of the person's own
 *  (`because`, `agentsUnreadFor`) keeps AGENTS.md unread; undefined where the
 *  client reads that file already or the repository has none. `spelled` is
 *  the client's spelling of its own CLAUDE.md, set where `because`, or the
 *  path its links resolve to, is that file in its folder as the file system
 *  names that folder. With the import every machine reads both files, so the
 *  layout is one to commit. */
function missingImport(root, client, view = DISK) {
  const files = claudeFiles(root);
  const agents = agentsFile(root, view);
  if (client === "codex" || !agents || files.some((f) => hasText(f, view))) return undefined;
  const because = agentsUnreadFor(root, agents, view);
  if (!because) return undefined;
  // `because` is not the client's file as the client spells it (`agentsUnreadFor`), so a match with that file
  // in its folder as the file system names that folder is the spelling's doing.
  const user = clientFile();
  const known = join(realPath(dirname(user)), "CLAUDE.md");
  const respelled = because === known || linksResolved(because) === known;
  return { importer: files[0], because, ...(respelled ? { spelled: user } : {}) };
}

/** The setting of the prompt's code pointers (`auto`, `on` or `off`), as a
 *  script in the agent's shell knows it: what the last SessionStart saved
 *  from the options Claude Code gives hooks alone (`saved`), else the
 *  environment (Codex, a hand-wired client). */
export function setupPointers(env = process.env, saved = undefined) {
  return saved ?? promptPointersSetting(env);
}

/** Whether a checkout's prompts get the index's pointers, where setup
 *  writes no block and removes the one it finds: under `on`, and under
 *  `auto` where the server holds the checkout's own repository in an index
 *  the session reads (`ownIndexed`). `entry` is the checkout's last lookup,
 *  null where there is none. An index that is still being built, or whose
 *  first index stopped on an error (`indexStanding`), is none under either
 *  setting: its searches are incomplete, so a prompt there may get no
 *  pointers, and the `pointers` check warns of it
 *  (`lib/pointers-status.mjs`). `prompt_context` is not asked: it silences a
 *  session, and the block is a committed file. */
export function promptsGetPointers(setting, entry) {
  if (entry?.indexed && indexStanding(entry) !== "ready") return false;
  return setting === "on" || (setting === "auto" && ownIndexed(entry));
}

/** Why a checkout gets no block, "" when it gets one. The block names a code
 *  tool: a `memory` install leaves the code plane out, and in a checkout a
 *  lookup found unindexed the search answers nothing. `dir` is any folder of
 *  the checkout; `asked` names the server and token whose lookup is read
 *  (unset, this process's own). */
export function noBlockReason(dir, mode, asked = {}) {
  if (mode === null) return "the installed MCP endpoint is invalid";
  if (!planeEnabled("code", { LOOM_MODE: mode }))
    return "this install runs in memory mode, which leaves Loom's code index out";
  return cachedUnindexed(dir, { asked }) ? "no Loom code index holds this checkout" : "";
}

/** Where the repository's block stands for `client`: {file, state, client},
 *  `because` and `spelled` for "unread" (`missingImport`), and `shadows`, with
 *  `target` and `hardLinked` for the file it shares (`reach`), for "linked".
 *  The state is the block's (`blockState`), "alone" for a CLAUDE.md that holds
 *  only the block beside the repository's AGENTS.md (`blockOnlyClaude`),
 *  "linked" for such a file that setup does not clear and the AGENTS.md it
 *  keeps unread (`agentsHiddenByLink`), or "unread" for a current block in an
 *  AGENTS.md that Claude Code reads on this machine only through a CLAUDE.md
 *  that imports it. Where prompts get the index's pointers (`pointers`:
 *  `promptsGetPointers`) setup writes no block: "none" for a file without one
 *  and "unneeded" for a file with one. With `shared`, a current block there
 *  stays "current" unless it is alone in its CLAUDE.md: under `auto` the block
 *  follows each checkout's index, and the file is one the repository's
 *  checkouts share (a clone of it and a clone of a fork of it, whose prompts
 *  get no pointers). */
export function instructionStatus(root, client, pointers = false, shared = false) {
  const file = instructionFile(root, client);
  const blockOnly = blockOnlyClaude(root, client);
  const state = blockState(DISK.read(file));
  if (pointers) {
    if (state === "missing") return { file, state: "none", client };
    return { file, state: shared && state === "current" && !blockOnly ? "current" : "unneeded", client };
  }
  const shadows = blockOnly && agentsHiddenByLink(root, blockOnly);
  if (shadows) return { file, state: "linked", client, shadows, ...reach(root, blockOnly) };
  if (blockOnly) return { file, state: "alone", client };
  const unread = state === "current" && missingImport(root, client);
  if (!unread) return { file, state, client };
  const { importer, ...cause } = unread;
  return { file, state: "unread", client, ...cause };
}

/** What a run that writes or keeps the block does, by the state it found. */
const ACTION = { current: "unchanged", missing: "written", outdated: "updated" };

/** One step of a run, staged in `view` (`stagedView`): the block written or
 *  removed. {file, action}, with action "written", "updated", "unchanged",
 *  "removed" or "absent"; `emptied` where a removal leaves the file with
 *  nothing else in it; `aboveGenerated` where a block written to the file
 *  goes above the block `loom instructions sync` generated (`withBlock`), not
 *  after its last line; `target` and `hardLinked` where a step that changes
 *  the file reaches another one, through a symbolic link or a hard link
 *  (`reach`).
 *  Where a CLAUDE.md held only the block beside the repository's AGENTS.md,
 *  the block goes in that AGENTS.md and comes out of that CLAUDE.md
 *  (`cleared`), so Claude Code reads the repository's instructions again;
 *  where a link shares that CLAUDE.md, the step does not clear it
 *  and `shadows` names the AGENTS.md it keeps unread (`agentsHiddenByLink`),
 *  with `target` and `hardLinked` for the file it shares, also where the
 *  block is current.
 *  Where a file of the person's own keeps the AGENTS.md that holds the block
 *  unread (`missingImport`), the root's CLAUDE.md ends with the line that
 *  imports it, in a new file or after the comments the file held: `imports`
 *  is {importer, line, because, spelled}, with `target` and `hardLinked` as
 *  for the block's file. A removal leaves that line: a person may have
 *  written it. No file is deleted: one left empty stays, for the person to
 *  delete.
 *  Throws when the block's file holds a marker outside a whole block (a start
 *  marker whose end was lost, or the reverse) or more than one block: where
 *  the block ends, and which one stays, is the person's to say. Throws when
 *  the file cannot be read as UTF-8 text. */
function stageInstructions(root, client, remove, view) {
  const blockOnly = remove ? "" : blockOnlyClaude(root, client, view);
  const shadows = blockOnly && agentsHiddenByLink(root, blockOnly, view);
  const cleared = shadows ? "" : blockOnly;
  const file = cleared ? agentsFile(root, view) : instructionFile(root, client, view);
  const text = readWhole(file, view);
  const blocks = new RegExp(BLOCK_RE, "g");
  if (MARKER_RE.test(text.replace(blocks, ""))) {
    throw new Error(
      `${file} holds a Loom marker without its pair (a \`<!-- loom:start\` line with no ` +
        `\`${END}\` line after it, or the reverse); delete that line and run setup again`,
    );
  }
  const count = (text.match(blocks) || []).length;
  if (count > 1) throw new Error(`${file} holds ${count} Loom blocks; delete all but one and run setup again`);
  const state = blockState(text);
  const through = reach(root, file);
  if (remove) {
    if (state === "missing") return { file, action: "absent" };
    const rest = withoutBlock(text);
    if (rest.trim()) {
      view.stage(file, rest);
      return { file, action: "removed", ...through };
    }
    view.stage(file, "");
    return { file, action: "removed", emptied: true, ...through };
  }
  if (state !== "current") view.stage(file, withBlock(text, instructionBlock()));
  // What the file holds besides the block is whitespace (`blockOnlyClaude`).
  if (cleared) view.stage(cleared, "");
  const above = state === "missing" && insertAt(text) >= 0;
  const done = {
    file,
    action: ACTION[state],
    ...(above ? { aboveGenerated: true } : {}),
    ...(state === "current" && !shadows ? {} : through),
    ...(cleared ? { cleared } : {}),
    ...(shadows ? { shadows } : {}),
  };
  const missing = missingImport(root, client, view);
  if (!missing) return done;
  const { importer, ...cause } = missing;
  // Read whole, as the block's file is: bytes that are not UTF-8 stop the run.
  const kept = readWhole(importer, view).trimEnd();
  const line = importLine(importer, file);
  view.stage(importer, `${kept}${kept && "\n"}${line}\n`);
  return {
    ...done,
    imports: { importer, line, ...cause, ...reach(root, importer) },
  };
}

/** Setup's run: the steps it takes (`stageInstructions`), each staged before
 *  any file changes, so a run that prints its change (the default) and one
 *  that writes it (`write`) take the same steps. With `remove` it takes the
 *  block out. Where prompts get the index's pointers (`pointers`) it takes
 *  the block out as well, and where that leaves a CLAUDE.md with no text,
 *  Claude Code reads the next file (the AGENTS.md beside it, say), whose
 *  block goes in the same run. Throws, with every file as it was, where a
 *  step throws; with `write`, where a file cannot be written, naming the
 *  files the run wrote before it. */
export function applyInstructions(root, { client, remove = false, pointers = false, write = false }) {
  const view = stagedView();
  let done = stageInstructions(root, client, remove || pointers, view);
  const steps = [done];
  while (pointers && done.action === "removed") {
    done = stageInstructions(root, client, true, view);
    if (done.action === "removed") steps.push(done);
  }
  if (!write) return steps;
  const written = [];
  for (const { file, text } of view.changes.values()) {
    try {
      writeFileSync(file, text);
    } catch (e) {
      if (!written.length) throw e;
      throw new Error(`${e.message} (setup had written ${written.join(" and ")})`, { cause: e });
    }
    written.push(file);
  }
  return steps;
}

/** Whether a step changes a file. */
export const changesFile = (done) =>
  ["written", "updated", "removed"].includes(done.action) || Boolean(done.cleared || done.imports);

/** Why the block's file goes unread, from `missingImport`'s `because` and
 *  `spelled`: the file that holds text, and where that file, or the path its
 *  links resolve to, is the client's own CLAUDE.md under another spelling of
 *  its folder, the spelling the client knows. */
export function unreadCause({ because, spelled }) {
  return spelled
    ? `${because} holds text (Claude Code knows its own CLAUDE.md only as ${spelled}, ` +
        "so it reads this one as a file above the checkout)"
    : `${because} holds text`;
}

/** What to do about a block-only CLAUDE.md that setup does not clear (`agentsHiddenByLink`). */
export const SHARED_BY_LINK =
  "setup does not clear a CLAUDE.md a link shares, since emptying it empties the file it shares too, so move the block into that AGENTS.md and change the link yourself";

/** `path` with what else a change to it reaches (`reach`): the file a
 *  symbolic link (the file's or a folder's) lands it in, which may be outside
 *  the checkout, and the other name a hard link gives the file. */
export function reachNote(path, { target, hardLinked }) {
  const notes = [
    ...(target ? [`through a symbolic link, in ${target}`] : []),
    ...(hardLinked ? ["its file has another name through a hard link, which changes too"] : []),
  ];
  return notes.length ? `${path} (${notes.join("; ")})` : path;
}

/** What a check says about a repository whose block is not as setup leaves
 *  it (`instructionStatus`), with the command the person types: the skill
 *  runs only when invoked, and without `--write` it prints the change and
 *  changes no file. "linked" names no command: setup does not clear that
 *  file. */
export function missingBlockMessage(status) {
  const { file, state, client } = status;
  const run = client === "codex" ? "$loom-setup" : "/clickhouse-loom:loom-setup";
  if (state === "unneeded")
    return `${file} holds a Loom instruction block, which a checkout whose prompts get Loom's code pointers does not need; \`${run}\` shows how to remove it`;
  if (state === "alone")
    return `${file} holds only the Loom instruction block, so Claude Code reads it and not this repository's AGENTS.md; \`${run}\` shows how to move the block into AGENTS.md`;
  if (state === "linked")
    return `${reachNote(file, status)} holds only the Loom instruction block, so Claude Code reads it and not ${status.shadows}; ${SHARED_BY_LINK}`;
  if (state === "unread")
    return `${file} holds the Loom instruction block, and Claude Code does not read that file on this machine, where ${unreadCause(status)}; \`${run}\` shows the line that imports it, for the root's CLAUDE.md`;
  return state === "outdated"
    ? `${file} holds a Loom instruction block from an older plugin or with edits; \`${run}\` shows the current one`
    : `${file} has no Loom instruction block, so the agent rarely calls Loom's code tools here; \`${run}\` shows the block to add`;
}

/** SessionStart's line for a checkout whose block is not as setup leaves it,
 *  at most once a day for each instruction file (the marker is a state file
 *  the daily sweep removes), so a client that reads another file of the
 *  checkout still hears about its own; "" when the block is current, and
 *  when prompts get pointers and the file holds none. The hook writes
 *  nothing to the repository, and the command it names prints the change:
 *  the person makes it, or runs setup with `--write`. The line for "linked"
 *  names no command (`missingBlockMessage`). */
export function setupNotice(root, { client, tmp, pointers = false, shared = false } = {}) {
  if (!root) return "";
  const status = instructionStatus(root, client, pointers, shared);
  const { file, state } = status;
  if (state === "current" || state === "none") return "";
  const marker = tmpStatePath("setup-notice", file, { tmp });
  if (readJsonFile(marker, null)) return "";
  writeJsonFile(marker, { state });
  return `Loom: ${missingBlockMessage(status)}. Tell the user once.`;
}
