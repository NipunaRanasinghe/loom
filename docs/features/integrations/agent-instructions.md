---
title: Add ClickHouse Loom to AGENTS.md and CLAUDE.md
description: Paste this block into AGENTS.md or CLAUDE.md so a coding agent uses ClickHouse Loom for memory linked to code, the code index, documents, decisions and run history.
seo:
  title: Add ClickHouse Loom to AGENTS.md and CLAUDE.md
---

# Add ClickHouse Loom to AGENTS.md and CLAUDE.md

Paste the block below into `AGENTS.md` or `CLAUDE.md`. It tells a coding agent when to use ClickHouse Loom for memory linked to code, the code index, documents, decisions and run history.

A short block in an agent's instruction file tells it when to load Loom's context, save
a fact and use the code index instead of grepping or reading files. This page gives that
block once and the file each client reads it from; paste it, fill in its two namespaces
from `code.repos` (below), and commit it with the repository.

The Claude Code and Codex plugins load memory through their hooks and, where prompts get
no code pointers, print their own shorter block, for the code index, with the `loom-setup`
skill, and write it with `--write` ([the instruction block](claude-code.md#the-instruction-block)); the block on this page is
for every other client, and for Claude Code or Codex connected without the plugin. It names the
tools the `coding` toolset lists, so connect the client on `?toolset=coding`:
`loom install --client <name> --toolset coding` for the clients it covers, else
`?toolset=coding` on the URL ([MCP clients](mcp-clients.md)).

## The block

With the [Cline hooks](../../../integrations/cline/README.md), replace the block's
paragraph that starts "Every task:" with "Every task: make these two calls." in your
copy, so both calls stay required. Cline shows a hook's text to the model only after the
tool it ran for, so the primer arrives after the task's first tool call and an edit's
file block after the edit.

```markdown
## Loom: memory and code index

Loom is connected as an MCP server; its tools are named `loom_*`. A tool you do not see
listed runs through `loom_op` with the op's dotted name: on a connection without the
coding toolset, `loom_code_symbol` is `code.symbol` and `loom_working_memory_set` is
`working_memory.set`. `loom_op` with `{"op": "help", "query": "<words>"}` finds them.

Every task: make these two calls unless a Loom hook already put Loom's context in this
session (the Claude Code and Codex plugins do). Without one they are not optional.

- At the start of each task, before planning: `loom_context_pack` with the task as
  `query`. It returns the decisions, constraints and memories that bear on it.
- Before editing a file: `loom_op` with `op` set to `memory.for_file` and `arguments`
  holding `path` (the file's repo-relative path) and `extra_namespaces`
  (`["<team-namespace>"]`). Follow every constraint and decision it returns.

Memory

- To recall something mid-task, call `loom_search` with the topic, file or error. Treat
  `abstain` as "nothing relevant". A hit whose `code_state` is `changed`, `unresolved`
  or `missing` is about code that changed or went away since it was written: check the
  code before relying on it.
- When the user states a decision, preference, constraint or correction, save it with
  `loom_memory_set` right away: one plain-text fact per call under a readable key
  (`<scope>/<kind>/<id>`), dates as calendar dates. Never save a guess, your reasoning or
  the conversation.
- A rule the user states for the whole team about a file: `loom_memory_set` with
  `namespace` `<team-namespace>`, the file in `files` and the tag `constraint`.
- A fact that changed: `loom_memory_update` on the same key, in the namespace the row
  lives in, never a second copy. A team rule or decision someone else wrote is not yours
  to update: follow the refusal's `hint`.
- Your plan and checklist for this task: `loom_working_memory_set`, not `loom_memory_set`.
- Before reporting done, one pass over what should outlive the session.

Code

- This repository's code namespace is `<code-namespace>`; pass it as `namespace` on
  every `loom_code_*` call.
- Where X is defined: `loom_code_symbol`. Who calls X: `loom_code_callers`. A concept
  with no exact keyword: `loom_code_search`. An exact string: `loom_code_grep`. What is
  in a file: `loom_code_outline`, then read one span. What a change breaks:
  `loom_code_impact`.
- Grep your own uncommitted files and repositories the index does not cover. When a code
  tool answers `abstain: true`, grep instead of retrying with synonyms.
- A code answer's `lessons` are memories about its top files: follow them, and check the
  code of one whose `code_state` is `changed`, `unresolved` or `missing` before relying on
  it.
```

`code.repos` lists the repositories the token can read or ask to join or adopt, and
those with an active directory row where the caller holds a grant or request, one row
per indexed branch:

```bash
curl -s -X POST https://loom.example.com/v1/code.repos \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"repo": "<owner>/<name>", "fields": ["branch", "primary_namespace", "readable"]}'
```

Replace `<code-namespace>` with the `namespace` of the row for the branch this copy of
the file is committed on and `<team-namespace>` with its `primary_namespace` (the trunk
branch's, where team file rules and decisions live); for the trunk branch the two are
the same. A repository with no row (not indexed, or `code.repos` answers that code
intelligence is off), or whose row says `readable: false` (a repository this token
cannot read, listed so you can request access or adopt it), takes the block without
`extra_namespaces`, the team-rule line and the Code section.

## Where each client reads it

The block is the same everywhere (apart from the Cline hooks' one-paragraph change
above); only the file and its header differ. Most of these clients also read
`AGENTS.md`, so keep one copy where one file serves several of them; a client that reads
two files with the block sees it twice, which costs context but changes nothing.

| Client                                                         | File                                                                             | Header before the block                                                      |
| -------------------------------------------------------------- | -------------------------------------------------------------------------------- | ---------------------------------------------------------------------------- |
| Codex without the plugin, and any agent that reads `AGENTS.md` | `AGENTS.md` at the repository root                                               | none                                                                         |
| Zed                                                            | the first instruction file it finds (below)                                      | none                                                                         |
| Claude Code without the plugin                                 | `CLAUDE.md` at the repository root, or `AGENTS.md` (below)                       | none                                                                         |
| Cursor                                                         | `.cursor/rules/loom.mdc`                                                         | `---`, `description: Loom memory and code index`, `alwaysApply: true`, `---` |
| Gemini CLI                                                     | `GEMINI.md` at the repository root; `AGENTS.md` when `context.fileName` lists it | none                                                                         |
| Devin Desktop (Windsurf)                                       | `.devin/rules/loom.md` (`.windsurf/rules/loom.md` on a Windsurf build)           | `---`, `trigger: always_on`, `---`                                           |
| Cline                                                          | `.clinerules/loom.md`                                                            | none                                                                         |
| VS Code (GitHub Copilot)                                       | `.github/copilot-instructions.md`                                                | none                                                                         |
| Kiro (IDE and CLI)                                             | `.kiro/steering/loom.md`, or `AGENTS.md` at the repository root                  | none                                                                         |

Zed reads only the first instruction file it finds (`.rules`, `.cursorrules` and others
before `AGENTS.md`), so the block goes in that one, or in `AGENTS.md` when the repository
has none.

Claude Code reads `AGENTS.md` only where it finds no `CLAUDE.md` with text, in the
repository or in a folder above it (checked on Claude Code 2.1.333; `/context` lists the
files a session loaded). In a repository with `AGENTS.md` and no `CLAUDE.md`, put the block
in `AGENTS.md` and add no `CLAUDE.md`: one holding only the block would replace the
repository's own instructions. In a repository with both, the block goes in `CLAUDE.md`, or
in `AGENTS.md` where `CLAUDE.md` imports it with the line `@AGENTS.md`. Where a `CLAUDE.md`
of your own in a folder above the repository or a `CLAUDE.local.md` holds text and does not
import `AGENTS.md`, that file is unread: add a `CLAUDE.md` that imports it. The `CLAUDE.md`
of Claude Code's configuration folder (the one `CLAUDE_CONFIG_DIR` names, or else
`~/.claude`) is not such a file where Claude Code takes it for its own, which depends on how
`HOME` or that variable spells the folder (checked on Claude Code 2.1.335 on macOS; see
[the instruction block](claude-code.md#the-instruction-block)). Claude Code has the rule
from 2.1.277 (2.1.281 on every model provider), as the default of its **Project
instructions** setting in `/config`: on an older client, or where that setting reads
`CLAUDE.md` alone, `AGENTS.md` is read only through a `CLAUDE.md` holding the line
`@AGENTS.md`.

Kiro includes a steering file with no front matter in every interaction, and a custom
agent reads steering only when its `resources` list `file://.kiro/steering/**/*.md`
([Kiro CLI](../../guides/headless-bots.md#kiro-cli)).

Gemini CLI loads `GEMINI.md` from the repository and from parent directories. Set
`context.fileName` in `settings.json` to a list such as `["AGENTS.md", "GEMINI.md"]` when
the block should also live in `AGENTS.md`
([Gemini CLI context files](https://github.com/google-gemini/gemini-cli/blob/main/docs/cli/gemini-md.md)).

A session that reads no instruction file takes the block in its system prompt instead:
a bare `claude -p` run, or an Agent SDK session with its setting sources off
([bare mode](../../guides/headless-bots.md#bare-mode)). From a clone of the repository,
this writes the block to a file for a flag or a script to read:

````bash
awk '/^## Loom: memory and code index$/{f=1} f&&/^```$/{exit} f' \
  docs/features/integrations/agent-instructions.md > loom-instructions.md
````

Each header line goes on its own line. The Cursor file, for example, starts:

```markdown
---
description: Loom memory and code index
alwaysApply: true
---

## Loom: memory and code index
```

An existing `AGENTS.md`, `CLAUDE.md` or Copilot file keeps its content: add the block as
a section of it.

## One source for every client

`loom instructions sync` copies one instruction file into the files the other coding
agents read, so a repository keeps its rules in one place. It is a command of the Python
SDK (`pip install clickhouse-loom`; the server's `loom` command hands it over), and it
reads and writes files only: no server, no sign-in.

```bash
loom instructions sync --client copilot,cursor            # dry run: each file's diff
loom instructions sync --client copilot,cursor --apply    # write the copies, save the clients
loom instructions sync --apply                            # again, after the source changed
loom instructions sync --check                            # exit 1 when a copy drifted
```

The source is `AGENTS.md`, or the repository file `--source` names, outside `.git`. The
copy leaves out Loom's setup block ([the instruction block](claude-code.md#the-instruction-block))
and keeps every other line, the
[lesson lines Loom writes](../memory/repo-instructions.md#the-marker) included. Each target
holds it as one block:

```markdown
<!-- loom-sync: generated from AGENTS.md (sha256:3f2a9c1e7b4d); edit AGENTS.md, then run loom instructions sync -->

…the text of AGENTS.md…

<!-- loom-sync: end -->
```

The blank lines around the text are the ones a Markdown formatter adds. The hash is of the
copied words, and of each line of a fenced code block as written, so a formatter that
re-wraps a copy, or an edit of the setup block in the source, leaves the copies current,
and a change of indentation in a code block reaches them. An edit of the prose that
changes only whitespace, such as nesting a list item, reaches the copies with the next
edit that changes a word.

| `--client`    | Target                                                               |
| ------------- | -------------------------------------------------------------------- |
| `claude-code` | `CLAUDE.md`                                                          |
| `copilot`     | `.github/copilot-instructions.md`                                    |
| `cursor`      | `.cursor/rules/loom-sync.mdc`, a whole file with `alwaysApply: true` |
| `gemini`      | `GEMINI.md`                                                          |

Codex, and any other client that reads `AGENTS.md`, needs no target. `--apply` saves the
source and the clients in `.loom/instructions.toml`: commit it with the copies, and later
runs and `--check` read it. `--client` replaces the saved clients, and a client left out
loses its block (its Cursor file is deleted).

Text outside the block keeps its bytes, line endings and byte order mark. The block goes
below Loom's setup block and below lesson lines: setup writes its block above a generated
one, and a sync moves its block to the end of the file when Loom's setup block or a lesson
line comes after it.

A client that reads the source already gets no copy, and the run says why:

- a `CLAUDE.md` or `GEMINI.md` that imports the source or holds its text. An import is
  `@AGENTS.md` at the start of a line or after a space, outside code, as Claude Code and
  Gemini CLI read one; the path is the whole word, so `@AGENTS.md.` is no import. Neither
  counts inside the file's own copy: a source that names itself keeps its copy;
- a `GEMINI.md` where `.gemini/settings.json` lists the source in `context.fileName`, by
  its path from the repository root, such as `docs/AGENTS.md`;
- a `CLAUDE.md` where Claude Code reads `AGENTS.md` itself. A repository whose only
  instruction file Claude Code reads is `AGENTS.md` gets no `CLAUDE.md` copy: Claude Code
  would read the copy in place of `AGENTS.md`, without Loom's setup block.

The command reads `.claude/CLAUDE.md` and `.gemini/settings.json` through a symbolic link
to a file in the repository, as the clients do. One it cannot read, such as a link that
leaves the repository, counts as holding text, so the copy is written.

A block that one of these makes redundant later, such as a `CLAUDE.md` that gained the
import, is reported, and `--apply` removes it; a file left with nothing else is deleted.
The command reads no `CLAUDE.md` above the repository, so every machine gets the same
result. Where such a file holds text, Claude Code skips the repository's `AGENTS.md`: add a
`CLAUDE.md` that imports it.

`--check` writes nothing. It names each copy that drifted, with the source to edit and the
command to run: a block edited by hand, a source changed since, a block above Loom's setup
block or a lesson line, a block for a client `.loom/instructions.toml` does not name, and a
copy a client would read twice. Markers that do not form one whole block are reported
only in a target `.loom/instructions.toml` names: any other file, such as a page that
describes them, only quotes them. The source is the exception: every copy would hold its
quote beside the block's own markers, so the command refuses a source that holds
`<!-- loom-sync:` outside a generated block. Run it in CI, where a teammate without Loom
who edits a copy gets that line:

```bash
pip install clickhouse-loom && python -m loom instructions sync --check
```

`loom code lint-instructions` reports the same drift for an indexed repository at the
clone's head, and `--fail-on-stale` fails on it
([code index operations](../../operations/code-index-operations.md)). The command reads
and writes regular files only: it refuses a source, a configured target or
`.loom/instructions.toml` that is a symbolic link or lies in a linked folder, and the lint
reports that file with the same line. The lint also reports a generated block in any other
instruction file, such as a page under `.claude/rules/`, as an orphan to delete, which
`--check` does not look for. A copy's references are its source's, so a run that lints the
source reports a stale one once, there; a run that does not, such as one whose source is a
page outside `--glob` or a file over `code_ingest_max_file_bytes`, reports it on each copy.
A source over that cap is not read: the lint lists it as not linted even when it is none
of the run's files, and a configured copy of it has no drift other than markers that do
not form one whole block.

The copy keeps relative links as written, and a link resolves from the copy's folder: a
link in `.github/copilot-instructions.md` resolves from `.github/`.

The plugins' `loom-instructions sync` is another command: it reports the rules merged into
a repository's instruction file to Loom
([repository instruction files](../memory/repo-instructions.md)).

How the command and the lint are built:
[one instruction source](../../architecture/coding-session-control.md#one-instruction-source).

## Why these rules

Nothing in a session without hooks prompts a recall, and a listed memory tool is one
choice among many, so the block makes loading context part of every task, as the
plugins' hooks do.

Each line is the short form of what the plugins teach, or of what Loom's answers carry:

- load context at the start of a task and before an edit: the plugins' session-start and
  file-context hooks, which call `context.pack` and `memory.for_file`;
- recall and save stated facts as they come: the
  [`loom-memory`](../../../integrations/claude-code-plugin/skills/loom-memory/SKILL.md)
  skill;
- the code index before grep, and grep where the index cannot answer: the
  [`loom-code`](../../../integrations/claude-code-plugin/skills/loom-code/SKILL.md)
  skill, which the plugins' code shunt enforces;
- read the memories a code answer carries: its `lessons`
  ([memories linked to code](../../concepts/memory.md#memories-linked-to-code)), which a
  plugin session gets on the same answers.

The block's last memory line stands for the end-of-task review; to spell it out, copy
its questions from the [agent-integration
guide](../../guides/agent-integration.md) under the
block. The skills carry the detail the block leaves out: the receipt fields, documents
versus memories, the stop rules. The `loom-memory` and `loom-code` skills can be installed
beside the block for that detail ([skills without the plugin](standalone-skills.md)):
`loom-memory` covers the write shapes, the receipts, writing a document over the
revision read, and the end-of-task review. They have no hooks, so they do not replace the
block's two calls.

## Reporting a problem with knowledge that is not yours to change

An agent that finds a document passage, a fact another person wrote, or a shared or
governed fact wrong or out of date reports it and never rewrites it; its own fact it
updates under the same key. The report is one call, `knowledge.reports.submit`
([knowledge reports](../knowledge.md#knowledge-reports)). No toolset lists it, so the
agent runs it through `loom_op`, in the namespace that holds the item.

A token with `writer` on that namespace can file, on a connection that routes writes. A
read-only connection, a token bounded below the namespace and a repository member
without `writer` there are refused. The agent then tells the person what it would have
reported. A person whose own token holds `writer` there files it; a member without
`writer` tells the fact's author or a maintainer of the namespace. A refused report is
not filed in another namespace.

The call for a memory, after a `memory.get` of its key (a key the read does not find is
told to the person and not reported):

```json
{
  "op": "knowledge.reports.submit",
  "arguments": {
    "namespace": "team-notes",
    "kind": "outdated",
    "target_kind": "memory",
    "target_key": "release/freeze-window",
    "target_version": "1789805850000000000",
    "target_sha256": "9f2c6f0b6b0a4c1e8d7a3f5e2b1c4d6e8f0a2b4c6d8e0f1a3b5c7d9e1f2a4b6c",
    "problem": "The freeze starts on Thursday, not on Friday.",
    "suggested_correction": "Production deploys are frozen from Thursday 16:00 UTC to Monday 08:00 UTC."
  }
}
```

- `kind`: `incorrect` or `outdated` names the item. `missing` names none and goes to the
  namespace that should hold the knowledge, the one the agent's search read.
- A memory: `target_kind: "memory"`, `target_key`, `target_version` (the read's
  `version_text`) and `target_sha256` (its `content_sha256`), with the `namespace` and
  any `agent`, `user_id` or `session_id` the read was given. The server reads the key as
  `memory.get` does under that identity.
- A document: `target_kind: "document"`, `target_key` (the hit's `source_uri`) and, from
  `knowledge.get` of it, `target_doc_id` (`doc_id`) and `target_version` (`revision`).
- `problem` says what is wrong, in the person's words. `suggested_correction` is
  optional.
- `run_id` names a run only when that run is filed in the report's namespace.

Knowledge that is missing is reported from the search that did not find it:

- A search that found nothing usable shows `Request id: <id>` in its text and
  `request_id` in its result ([which results carry
  it](mcp-clients.md#a-search-that-found-nothing-usable)).
- When the person confirms the knowledge should exist, the agent files a report:
  `knowledge.reports.submit` with `kind: "missing"`, the `problem`, the namespace the
  search read, and `search` holding that `request_id`, the `op` and the `abstain_code`,
  `term_leg` and `retrieval_risk` the result showed. For `loom_search` the op is
  `search.query` and the fields are the memory section's.
- The agent sends no query text in `search`.

A report changes nothing: the namespace's admins review it. The agent still saves what
the person stated as their own fact with `loom_memory_set`, and a personal preference
files no report. The answer carries `report_id`, which the agent tells the person, who
reads the report with `knowledge.reports.get`.

The plugins' `loom-memory` skill, the [standalone skill](standalone-skills.md) and the
skill the [MCP transport serves](../../reference/mcp.md#skills) carry the same rule.
The block has no line for it: every session would pay for an act few sessions make.
What a report checks, its states and who reads it are in
[knowledge reports](../../architecture/knowledge-reports.md).

## Proposing a correction to shared knowledge

An agent prepares a [correction](../../architecture/corrections.md) when a person or a
report says a shared fact is wrong, the fact is not the agent's own, and a shared
document of the namespace states the right value. A correction is the record of that
investigation and ends with a change plan; it changes no memory and no document. No
toolset lists its ops, so the agent runs each through `loom_op`, with `writer` on the
namespace and on a connection that routes writes:

1. `knowledge.corrections.open` names what is in doubt in `inputs`: `report:<report_id>`,
   `memory:<memory_id>` or `document:<source URI>`. The same inputs opened again return
   the same record, so a session that stopped resumes it.
2. `knowledge.corrections.checkpoint` records one stage of the work with the references
   it read in `inspected`. Loom reads each under the agent's token and keeps the revision
   read.
3. `knowledge.corrections.close` ends the correction with a `result`. The result
   `awaiting_review` carries the `plan`: each item revises one row at the version the
   agent read, or adds a row under a key that holds none.

An item needs evidence of what is right: a quote the
[citation check](../knowledge.md#checking-a-quote) finds in a shared document of the
namespace, or a report among its `supports`. A failed run or a reflection alone is
refused with 422 `unsupported`, and the correction stays open
([checks at submission](../../architecture/corrections.md#checks-at-submission)).

Nothing in a plan is served until it is accepted. A person who administers the namespace
and did not prepare the plan accepts it with `loom corrections accept`, over HTTP,
through an SDK or from the dashboard's [Review queue](../dashboard.md#the-review-queue),
never over MCP ([who accepts](../../architecture/corrections.md#who-accepts)). The agent
tells the person the answer's `correction_id`.

Where the namespace requires independent review
([the review rule](../memory/writing.md#the-review-rule)), a service account's write to
shared memory waits for a person or is refused:

- `memory.set` under a key that holds no accepted fact is stored as a proposal. The
  answer has `status: "proposed"` and its `advisories` begin with a line whose code is
  `review_required`. The fact is recalled once an admin accepts it, and a second write
  of the key revises the same proposal, so the agent does not write it again under
  another key.
- `memory.set` under a key that holds an accepted fact answers 409 `KEY_HOLDS_FACT` and
  changes nothing: the way forward is a correction.
- A batch, an extraction and an import answer each entry on its own: a proposal, or
  skipped over a key that holds an accepted fact.
- Any other op that would serve new shared text answers 403 `AUTH_INSUFFICIENT` with
  `reason: "review_required"` and stores nothing.

The plugins' `loom-memory` skill, its standalone and served copies and the guide
`mentor.guide` serves say how to read the proposed receipt; the `loom-mentor` skill and
the guide name the three calls. The block has no line for either.

## Install the skills only

Agents that load Agent Skills can add ClickHouse Loom's skills without a plugin:
`npx skills add clickhouse/loom`. The loom-memory skill tells the agent when to save
a fact, and loom-code routes code questions through the index first.

## Related

- [MCP clients](mcp-clients.md): connecting each client.
- [Headless bots](../../guides/headless-bots.md#3-connect-the-runtime): an agent driven
  through its SDK or its headless command line.
- [Choosing a toolset](mcp-clients.md#choosing-a-toolset).
- [Integrations](index.md).
