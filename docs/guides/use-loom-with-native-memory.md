---
title: Use Loom with Claude Code auto memory or Codex memories
description: What the Loom plugin says when Claude Code auto memory or Codex memories keep notes beside Loom, how to keep both, and how to import the notes into Loom, undo an import and switch native memory off.
---

# Use Loom with Claude Code auto memory or Codex memories

Claude Code's auto memory and Codex's memories keep notes on your machine, in files only
that client reads. Loom holds the facts your teammates and your other tools share. The
Loom plugin reads which native memory is on and how many notes it holds, says so once,
and leaves the choice to you: keep both, or import the notes into Loom and switch native
memory off. The plugin never changes the client's settings or its notes.

## What session start shows

Where the memory plane runs and native memory is on with notes, session start shows you
one notice, for example:

```text
Loom: Claude Code auto memory keeps 12 notes for this project beside Loom. To switch it off, set "autoMemoryEnabled": false in ~/.claude/settings.json. How-to: https://loom.clickhouse.com/docs/guides/use-loom-with-native-memory
```

The agent gets a line in its needs-attention section, once a week and sooner when the
count rises:

```text
12 Claude Code auto memory notes for this project sit beside Loom; if asked where memories go, explain, but never change that setting.
```

The notice shows once for each memory folder on the machine, whichever Loom namespace
the session uses, and again when native memory is newly turned on. A note written while
settings say native memory is off shows it once more, worded "was written … although
settings say off". Codex counts the rollout summaries of its memories, which cover all
projects.

`/clickhouse-loom:loom-status` (Codex: `$loom-status`) and `loom doctor --client` show
the same state on a `native memory` row: on or off, what decided it, the folder and the
count. Under Claude Code both read the settings of the directory the session started in,
also after the agent changed directory. [Limits](#limits) names where the two rows differ.

## Keep both

To keep native memory beside Loom and stop the line and the notice, set any one of:

- the Claude Code plugin option `native_memory` to `both`
  (`claude plugin install clickhouse-loom@loom --config native_memory=both`);
- `LOOM_NATIVE_MEMORY=both` in the environment the client starts in;
- `"native_memory": "both"` in `~/.loom/config.json`, which Codex reads too.

From then on, session start shows no line about native memory. It shows the notice once
more if native memory is later newly turned on, or a note is written while settings say
it is off. `loom-status` adds `native_memory=both keeps session start
quiet about it` to its row. `loom doctor --client` runs in your shell, where the plugin
option never arrives, so it reads only `LOOM_NATIVE_MEMORY` and `~/.loom/config.json`.

## Install the loom CLI

The import runs on the machine that holds the notes, from the `loom` command of the
server package. The plugin does not ship it. With Python 3.12 or later:

```console
$ uv tool install clickhouse-loom-server
```

or `pipx install clickhouse-loom-server`, from a release that has
`import-native-memory`. From a clone of the repository, `pip install -e .` installs the
same command. Loom Lite's `clickhouse-loom-lite` puts no `loom` on `PATH`. The command
reads the server URL and token in the plugin hooks' order, with the session `loom login`
stored put in ([client commands](../reference/cli.md)).

## Import the notes

Run the import from the project, with `--client codex` for Codex's memories, or name
another project with `--project`. It writes to the namespace the plugin hooks write to
from that project, the project's own under `LOOM_PROJECT_SCOPE=namespace`; `--namespace`
names another. Without `--apply` it lists what it would write and writes nothing:

```console
$ loom import-native-memory --client claude-code
Importing Claude Code auto memory (dry run)
  from:    ~/.claude/projects/-home-you-src-acme/memory (3 files)
  into:    coding on http://localhost:7777 as agent claude-code; project notes tagged repo:aa6c006e85
  readers: coding is not your own namespace; 0 people and agents with a grant on it; personal notes are skipped
  new        native/claude-code/acme-dafbd2a5/feedback-testing  (feedback_testing.md)
  new        native/claude-code/acme-dafbd2a5/project-layout  (project_layout.md)
  skipped    user_role.md — personal note; coding is not your own namespace (--include-personal imports it)
Total: 2 new, 1 skipped.
dry run: nothing was written; re-run with --apply to write
```

Each Claude Code topic file becomes one memory, and each section of Codex's
`memory_summary.md` (all projects) and of the project's task groups in Codex's
`MEMORY.md` becomes one. A memory's key names the client, the project, the file and the
section, never the text, so the next import finds it again. The project is the main
checkout's folder name and a short hash of your token's subject and the checkout's path:
an import from a linked worktree finds the keys an import from the main checkout wrote,
while a second clone of the repository, or another person's import, keeps its own.
Codex's summary is keyed by the short hash of your token's subject alone. Writes are
`imported` content tagged `source:native-memory`, `native-type:<the note's type>`, the
batch (`import-batch:imp_<16 hex>`) and, for a project note, the repository tag the
plugin's captures carry, or `project:<folder name>` without a git remote. Secrets are
redacted before anything is sent.

Two kinds of note stay on your machine unless you name a flag:

- **Personal notes**, Claude Code's `user` notes and Codex's user profile and
  preferences, go only into a namespace that only you can read
  (`--include-personal` writes them anyway).
- **Notes an off-the-record session may have written**: a note that last changed after
  an off-the-record session began, in a session that could reach its folder, is skipped,
  and so is a note whose own session the plugin marks off the record
  (`--include-off-record` writes them anyway).

`--apply` writes the notes and prints how to undo the import, on stderr when the run
stops after it began writing:

```console
$ loom import-native-memory --client claude-code --apply
...
Total: 2 new, 1 skipped.
Now served: 2 of 2 entries in coding.
Undo this import: loom import-native-memory --client claude-code --server-url http://localhost:7777 --namespace coding --agent claude-code --undo imp_40de03264309814e --apply
```

A run, a dry run or an undo whose answers name fields the server did not apply, or a
part it could not read, prints after its output, on standard error, one line for each
distinct list of fields and one for each part, with the number of calls that carried
it: `not applied by the server: <field>, ... (in <n> calls)` or
`degraded: <entry> (in <n> calls)`. A dry run's `dry run:` line follows them.

A run writes at most 500 notes; the next run carries on where it stopped. Each line
names what happened to one note:

| Status      | Meaning                                                                                                      |
| ----------- | ------------------------------------------------------------------------------------------------------------ |
| `new`       | Written, or with `--apply` to be written, under a key Loom does not hold.                                    |
| `changed`   | The note changed since the last import; written as the key's next version.                                   |
| `unchanged` | Loom serves the same text under the key.                                                                     |
| `pending`   | Loom holds the same text as a proposal waiting for review.                                                   |
| `in Loom`   | Loom holds the text under another key, or as a duplicate; not written.                                       |
| `held`      | The namespace requires independent review and the key holds an accepted fact; an admin revises it.           |
| `retired`   | Loom replaced the note's fact with a later one; not written again.                                           |
| `rejected`  | An admin rejected the proposal in review; not written again.                                                 |
| `deleted`   | The key, or the text, was deleted in Loom; see [undo an import](#undo-an-import).                            |
| `removed`   | Loom holds a key whose note is gone from the folder; Loom keeps it until you delete it.                      |
| `skipped`   | Left on this machine, with the reason: personal, off the record, too long, unreadable, or an unknown format. |
| `failed`    | Loom answered with an error; the run exits 1 and the next run tries again.                                   |
| `later`     | Past the 500 notes of this run.                                                                              |

## Import again after an edit

Run the same command again. A note you edited is written as the key's next version, and
the rest are left as they are:

```console
$ loom import-native-memory --client claude-code --apply
...
  changed    native/claude-code/acme-dafbd2a5/feedback-testing  (feedback_testing.md)
  unchanged  native/claude-code/acme-dafbd2a5/project-layout  (project_layout.md)
...
Total: 1 changed, 1 unchanged, 1 skipped.
```

## Undo an import

`--undo` with the batch id the import printed removes what that import wrote. A key it
created is deleted, a proposal it made is withdrawn, a key it revised gets its earlier
value back, and a key changed in Loom since is kept. A revised key is deleted instead
when its earlier value was redacted, or when Loom holds that value under another key,
which the undo names. It is kept when Loom refuses that value, because it was deleted or
because the key or a memory close to the value is pinned; when only a memory outside your
read scope holds that value; or when the same import wrote that value under another key,
whose own undo takes it away. Without `--apply` it only lists them, asking Loom what each
would do; with `--apply` it removes them:

```console
$ loom import-native-memory --client claude-code --server-url http://localhost:7777 --namespace coding --agent claude-code --undo imp_40de03264309814e --apply
  removed    native/claude-code/acme-dafbd2a5/feedback-testing
  removed    native/claude-code/acme-dafbd2a5/project-layout
Undo of imp_40de03264309814e: 2 removed, 0 withdrawn, 0 restored, 0 kept.
Loom now refuses the removed text: a later import lists these notes as deleted, and with --include-deleted writes one again once its text no longer holds what was removed.
```

A deletion in Loom, by an undo, by you or by an admin, is kept: the next import lists the
note as `deleted` and writes nothing. Loom also refuses the deleted text itself, under
any key. With `--include-deleted` the import writes a deleted note again once its text
has changed so that it no longer holds the deleted text; a note that still holds it is
listed as `deleted` with "its text was deleted in Loom, which refuses it".

## Check the notes are served

A namespace whose review rule holds new writes as proposals keeps the imported notes out
of recall until an admin accepts them. The import then says how many of its writes wait
for review and who can accept them. Search for one of the notes, or look on the
dashboard's Memories page, before you switch native memory off.

## Switch native memory off

The notice names the place that turned native memory on:

- **A settings file.** Set `"autoMemoryEnabled": false` in the file the notice names: your
  `~/.claude/settings.json` (or the one under `CLAUDE_CONFIG_DIR`), or the project's
  `.claude/settings.local.json`. A project's `.claude/settings.json` is shared through the
  repository, so when it turns auto memory on, the notice names that project's
  `.claude/settings.local.json`, which overrides it on your machine only.
- **Managed settings.** The notice says managed settings turn it on. Ask whoever manages
  the machine.
- **A settings `env` block.** Set `CLAUDE_CODE_DISABLE_AUTO_MEMORY` to `"1"` under `env`
  in the file the notice names.
- **The shell.** Set `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1` where Claude Code starts.
  Unsetting it is not enough: without it the settings files decide, and auto memory is
  on by default.
- **Codex.** Set `memories = false` under `[features]` in `~/.codex/config.toml` (or under
  `CODEX_HOME`).

The notes stay in their folder after you switch native memory off; nothing deletes them.
The client no longer reads them into its sessions.

## What Loom counts

When a session ends, the plugin's run for it records which store the session saved to:

- **Agent saves to Loom**: the agent's calls of a Loom memory write tool
  (`loom_memory_set`, `loom_memory_update`, `loom_memory_update_by_id`,
  `loom_memory_pin`, `loom_memory_bulk_set`, `loom_decision_record`, or `loom_op` naming
  one of them). A failed call is not counted.
- **Agent saves to Claude Code auto memory or Codex memories**: the agent's file edits in
  the native memory folder. `MEMORY.md`, the folder's index, is not counted.
- **Written by the harness**: native memory files that are new or changed since the
  session started and that no edit of this session's agent names, such as the summaries
  Codex writes for its memories. See [Limits](#limits) for what else this count includes.

The plugin counts from file names, times and sizes on your machine; it reads no note and
sends none. A count shows as "no data" when the plugin cannot know it: all three for a
session that started before the plugin counted, or that went a day without a tool call
(the plugin's state for it is then removed), the native and harness counts where the
plugin cannot locate the native memory folder, the harness count for a folder of more
than 1,000 files, and a Codex session's Loom saves until its hooks see a Loom tool. A
session that went off the record sends no counts.

On the dashboard, a run's replay on the Runs page lists them under **Where this run
saved**, and its **Wrote** column adds the native saves, as in `3 · auto memory 1`. With
a Loom server of this release or later, only you and your namespace's admins see a run's
counts; an older server keeps them as ordinary run metadata, which every member of the
namespace can read. Health's **This namespace's memory** section shows the share of agent saves that went to
native memory over the sessions closed in its window. `LOOM_RUN_LEDGER=off` turns the
counts off with the session's run.

## Limits

- Session start and `loom-status` read neither macOS managed preferences nor the Windows
  registry policy (`SOFTWARE\Policies\ClaudeCode`); `loom doctor --client` reads both, so
  on such a machine their rows can differ.
- `CLAUDE_CODE_PROJECT_DIR_NAME` is not a settings key, so `loom doctor --client` sees it
  only when run from the shell that sets it.
- With git older than 2.13, started in a subdirectory of a checkout, the plugin cannot
  tell which checkout is the main one. It looks the folder up from the directory the
  session started in, and may not find it.
- Codex settings written as an inline table, an array or a multi-line value are not read
  at session start or by `loom-status`, which then say nothing about Codex's memories;
  `loom doctor --client` reads them.
- The harness count also includes edits by other sessions to the same folder, and files
  the agent wrote with a shell command. Sessions in linked worktrees of one repository
  share a Claude Code auto memory folder, and Codex keeps one folder for all projects.
  The namespace's total counts such a file once for each session open when it changed.
- The import's off-the-record check goes by when a note file last changed and which
  folder a session could reach, since a note file keeps no record of which session wrote
  which part. A note that changed after an off-the-record session of the same project
  began is skipped, whichever session made the change. Codex keeps one folder for all
  projects, so any Codex off-the-record session counts.
- Keys tell people apart by token subject, not machines. Two machines that import into
  one namespace and agent with the same token subject share the keys of Codex's summary,
  and of a project whose main checkouts have the same path on both, such as
  `/workspaces/<repo>` in dev containers. Each import then rewrites the other machine's
  notes of the same name as `changed` and lists its other notes as `removed`.
- A note held only by a memory outside your read scope, such as another person's, is
  listed `in Loom` and not written, and your sessions do not recall it; the
  `Now served` count leaves it out.
- A dry run cannot tell that Loom refuses a text because it was deleted. An import lists
  such a note as `new`, and the run with `--apply` lists it as `deleted`; an undo lists a
  key whose earlier value Loom refuses as `restored`, and the run with `--apply` keeps it.
- An undo without `--apply` asks Loom about each key before any key is undone. A key
  whose earlier value the same import wrote under another key is listed `kept`; with
  `--apply` it is `restored` when that other key is listed before it and gets its own
  earlier value back.
- `deleted` lasts while Loom keeps the key's tombstone. The import names only the
  namespace's own retention window; a window set for the org or the server is not shown.
- A run checks and writes at most 500 notes; run it again for the rest. A note skipped
  as off the record is checked again by every run.
- The import draws on the namespace's rate limits and waits when Loom asks it to: about
  a minute to write 500 notes, and up to two to check 500 sessions.
