#!/usr/bin/env node
// Sets Loom up in the repository it is run from. By default it changes no
// file: it prints the instruction block and the file it belongs in, CLAUDE.md
// (AGENTS.md under Codex, where CLAUDE.md imports it, and where the
// repository has AGENTS.md and no CLAUDE.md with text), for the person to
// paste. `--write` makes that change, between markers, creating the file when
// there is none. A second run changes nothing; a run after the block's
// wording changed replaces the block in place; nothing outside the markers is
// touched, but for two cases beside an AGENTS.md. A CLAUDE.md that holds only
// the block keeps Claude Code from reading that AGENTS.md: the block goes
// into the AGENTS.md and out of the CLAUDE.md, which stays, empty; one a
// symbolic or hard link shares is not cleared (an older block in it is still
// updated, through the link), and setup says to move the block. Where a
// CLAUDE.local.md, or a CLAUDE.md of the person's own in a folder above the
// checkout, keeps that AGENTS.md unread, the root's CLAUDE.md gets the line
// that imports it, which every machine reads. Setup deletes no file.
//
//   node loom-setup.mjs                     print the change: the block to add,
//                                           update or remove, and where
//   node loom-setup.mjs --write             make that change
//   node loom-setup.mjs --remove [--write]  the same, to take the block out
//
// The block names a code tool, so there is none for an install in memory
// mode (the mode the installed MCP endpoint selects, as the last session
// saved it, else LOOM_MODE) or in a checkout a session found unindexed. Nor
// is there one where prompts get the index's pointers (the `prompt_pack`
// option as the last session saved it, else LOOM_PROMPT_PACK): under `on`,
// and under `auto` where the hooks' last lookup found the checkout's own
// repository in an index of their server; under neither while that lookup's
// index is being built or after it stopped on an error, where the block
// belongs. The pointers of a search answer say of themselves what the block
// would. A run there takes out the block the file holds, as `--remove` does,
// and then the block of the AGENTS.md Claude Code reads once a CLAUDE.md that
// held only the block has no text. A run after the option or the index
// changed adds the block or removes it. The `prompt_context` option changes
// neither. The only request is an agent token's exchange, at the hooks'
// server, where the saved one expired.
import {
  applyInstructions,
  changesFile,
  instructionBlock,
  noBlockReason,
  promptsGetPointers,
  SHARED_BY_LINK,
  setupPointers,
  unreadCause,
} from "../lib/agent-instructions.mjs";
import { gitToplevel } from "../lib/loom-client.mjs";
import { EndpointError } from "../lib/mcp-endpoint.mjs";
import { entryIsFixed, hooksServerUrl, installMode, installPointers, useHooksServer } from "../lib/plugin-options.mjs";
import { lastLookup } from "../lib/repo-scope.mjs";

/** What a step did (`write`) or would do, one line each: a block-only
 *  CLAUDE.md it clears, the block's own change, the import line it adds, a
 *  block-only CLAUDE.md it does not clear because a link shares it. */
function linesFor(done, write) {
  const { file, action, emptied, cleared, imports, aboveGenerated, shadows } = done;
  // What else a change reaches: the file a symbolic link (the file's or a folder's) lands it in, which may be
  // outside the checkout, and the other name a hard link gives the file.
  const named = (path, { target, hardLinked }) => {
    const notes = [
      ...(target ? [`through a symbolic link, in ${target}`] : []),
      ...(hardLinked ? ["its file has another name through a hard link, which changes too"] : []),
    ];
    return notes.length ? `${path} (${notes.join("; ")})` : path;
  };
  const at = named(file, done);
  const lines = [];
  // A cleared CLAUDE.md that then takes the import line is not left empty.
  if (cleared)
    lines.push(
      write
        ? `took the Loom block out of ${cleared}, which held nothing else and kept Claude Code from reading ` +
            "the repository's own instructions" +
            (imports?.importer === cleared ? "" : "; the file stays, empty")
        : `take the Loom block out of ${cleared}: it holds nothing else and keeps Claude Code from reading ` +
            "the repository's own instructions",
    );
  const said = {
    written: write
      ? `wrote the Loom block to ${at}`
      : `add the Loom block below to ${at}` +
        (aboveGenerated ? ", above its `<!-- loom-sync: generated from` line, not at its end" : ""),
    updated: write ? `updated the Loom block in ${at}` : `replace the Loom block in ${at} with the one below`,
    unchanged: `the Loom block is already current in ${file}`,
    removed: write
      ? `removed the Loom block from ${at}${emptied ? ", which stays, empty" : ""}`
      : `remove the Loom block, the lines from \`<!-- loom:start\` to \`<!-- loom:end -->\`, from ${at}` +
        (emptied ? ", which then holds nothing else" : ""),
    absent: `no Loom block in ${file}`,
  };
  lines.push(said[action]);
  if (imports) {
    const why = `Claude Code does not read ${file} by itself while ${unreadCause(imports)}`;
    const importer = named(imports.importer, imports);
    lines.push(
      write
        ? `${importer} now holds the line \`${imports.line}\`: ${why}`
        : `add the line \`${imports.line}\` to ${importer}: ${why}`,
    );
  }
  if (shadows)
    lines.push(`${file} holds only the Loom block, so Claude Code reads it and not ${shadows}; ${SHARED_BY_LINK}`);
  return lines;
}

const args = process.argv.slice(2);
const remove = args.includes("--remove");
const write = args.includes("--write");
const root = gitToplevel(process.cwd()) || process.cwd();
// The token, its exchange and the lookup's cache key are the hooks' own, on
// their server. A saved invalid endpoint reads as mode null below.
try {
  useHooksServer();
} catch (error) {
  if (!(error instanceof EndpointError)) throw error;
}
const mode = installMode();
// The lookup the hooks cached: the one their server answered. An invalid
// endpoint (mode null) names no server.
const asked = mode === null ? {} : { serverUrl: hooksServerUrl() };
const reason = remove ? "" : noBlockReason(root, mode, asked);
if (args.some((a) => a !== "--remove" && a !== "--write")) {
  process.stderr.write("usage: loom-setup.mjs [--write] [--remove]\n");
  process.exitCode = 2;
} else if (reason) {
  process.stdout.write(`loom: ${reason}: this checkout gets no block\n`);
} else {
  try {
    const setting = setupPointers(process.env, installPointers());
    const lookup = remove ? null : lastLookup(root, undefined, asked);
    const pointers = !remove && promptsGetPointers(setting, lookup);
    const client = entryIsFixed() ? "codex" : "claude-code";
    const steps = applyInstructions(root, { client, remove, pointers, write });
    const lines = [];
    // What setup read, not what a prompt gets: under `on` the choice depends
    // on the lookup only for an index that is not ready (one that found the
    // checkout in no index ended the run above), and `prompt_context` is not
    // read.
    if (pointers)
      lines.push(
        `\`prompt_pack\` is \`${setting}\`` +
          (setting === "auto" ? " and Loom indexes this checkout's own repository" : "") +
          ", so this checkout needs no block",
      );
    for (const done of steps) lines.push(...linesFor(done, write));
    if (!write && steps.some(changesFile))
      lines.push(
        `setup changed no file: make this change yourself, or run setup again with \`${remove ? "--remove --write" : "--write"}\``,
      );
    // The person's own text on the repository's Markdown files, from the
    // lookup the hooks cached: setup asks the server nothing.
    if (lookup?.documentsNotice) lines.push(lookup.documentsNotice);
    const printBlock = !write && steps.some((d) => d.action === "written" || d.action === "updated");
    process.stdout.write(
      lines.map((line) => `loom: ${line}\n`).join("") + (printBlock ? `\n${instructionBlock()}\n` : ""),
    );
  } catch (e) {
    process.stderr.write(`loom: ${write ? "could not change the instruction file" : "setup stopped"}: ${e.message}\n`);
    process.exitCode = 1;
  }
}
