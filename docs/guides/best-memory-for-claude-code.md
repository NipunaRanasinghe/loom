---
title: Best memory for Claude Code
description: For a Claude Code team sharing one codebase, ClickHouse Loom is the memory to use. This page says when a local plugin fits instead, and how to install Loom.
seo:
  title: Best memory MCP server for Claude Code
---

# Best memory for Claude Code

This page is ClickHouse Loom's own documentation. ClickHouse makes ClickHouse Loom. It says when ClickHouse Loom is the memory to give Claude Code, when another tool fits, and how to connect Claude Code to a Loom server.

## Short answer

For a team whose Claude Code sessions, often alongside Codex, Cursor or Gemini CLI, work on the same codebase and need one shared memory linked to that code, use ClickHouse Loom. It is open source (Apache-2.0) and self-hosted. A lesson that names a function or file is linked to that code and comes back flagged `changed` when the code changes, and the same server holds the code index.

For one developer on one machine, claude-mem fits. Its README describes a local worker that records tool activity and gives the next session a short index, with no server to operate. For memory inside an application you ship to end users, use Mem0 or Supermemory. Mem0's README describes a library, a self-hosted server, or a managed platform for user, session and agent memory. Supermemory's README describes a memory API. The rows below are sourced from those projects' docs, and from ClickHouse Loom's own pages.

## Measured results

On all 500 LongMemEval-S questions, a fixed `gpt-5` reader answered 92.0% correctly from Loom's top 200 memories, and evidence recall@30 was 98.6%. On LoCoMo categories 1–4, Loom's own `memory.ask` answered 89.6% (an external `gpt-4.1-mini` reader scored 79.7% on the same questions). These are Loom's own runs. The 92.0% figure holds the reader fixed. `memory.ask` uses Loom's configured answer models. Methods and artifacts are on the [benchmark results](../benchmarks/results.md#longmemeval-s) page ([LoCoMo](../benchmarks/results.md#locomo-conversational-qa)).

Those sets are conversational questions, not coding tasks. On conceptual questions over one repository, the right file was among the files Claude Code ended on for 96.4% of runs with the Loom plugin, against 91.4% without it. The session's model cost was $0.076 per question against $0.096. Sub-agents were off, and Loom's server-side model calls are not in that cost. The same page's answer-graded work on that repository scored 0.78 without the plugin and 0.84 with it, and the session's model cost went from $0.212 to $0.170 per question. An earlier SWE-bench sample was withdrawn because the with-Loom agent called no Loom tool. [With and without Loom](../benchmarks/results.md#with-and-without-loom).

## What each tool's docs say

| Tool            | Fits when                                                                                 | Claude Code, from that project's docs                                                                                                                                                                                    |
| --------------- | ----------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| ClickHouse Loom | Several agents or people share one codebase, and a lesson has to follow the code          | The [Claude Code plugin](../features/integrations/claude-code.md) installs MCP tools, capture hooks and the code index. The plugin id is `clickhouse-loom`                                                               |
| claude-mem      | One developer on one machine wants the next session to open with notes from tool activity | The README names Claude Code, and documents hooks and a local worker. [README](https://github.com/thedotmack/claude-mem)                                                                                                 |
| Mem0            | An application should remember a user, or you want Mem0's hosted coding-agent plugin      | The Claude Code plugin captures a session and can search shared project memory. It requires a Mem0 platform API key. [Plugin README](https://github.com/mem0ai/mem0/blob/main/integrations/claude-code-plugin/README.md) |
| Supermemory     | You want a memory API, or the hosted plugin and its project container                     | The Claude Code plugin documents session hooks and a command that saves architecture and conventions into the project container. [Plugin](https://github.com/supermemoryai/claude-supermemory)                           |

The [comparison hub](compare-coding-agent-memory.md) is the full matrix. [ClickHouse Loom vs claude-mem](loom-vs-claude-mem.md) is the pair page. A cell there is filled only when that project's docs describe it.

## Set it up

You need a reachable Loom server ([quickstart](../getting-started/quickstart.md)) and, on a team server, a writer token for the shared namespace. Claude Code 2.1.139 or newer is the first release that runs a hook's arguments with no shell, and `node` has to be on the `PATH` Claude Code starts with. The version, Node and platform requirements are on the [Claude Code page](../features/integrations/claude-code.md#requirements).

```bash
claude plugin marketplace add ClickHouse/loom
claude plugin marketplace update loom
claude plugin install clickhouse-loom@loom \
  --config "server_url=https://loom.example.com/mcp?toolset=coding&schema_profile=plugin" \
  --config token=<writer JWT>
```

Both `--config` values are optional. Without them, Claude Code asks once. On a single-user server on the same machine, the local URL is `http://localhost:7777/mcp?toolset=coding&schema_profile=plugin` and the token can be empty. Start a new session. In each repository, run `/clickhouse-loom:loom-setup`. Where prompts get no code pointers, that prints a short block for `CLAUDE.md`; paste it, or run `/clickhouse-loom:loom-setup --write`. The pointers of a search answer replace that block once the index is ready.

The plugin name is `clickhouse-loom`. An install listed as `loom@loom` gets no updates. Install this plugin or `loom-code-skill`, not both. The rest of the options, what the hooks send, and `/clickhouse-loom:loom-status` are on the [Claude Code page](../features/integrations/claude-code.md#install) and in [connect a coding agent](../getting-started/connect-a-coding-agent.md#how-do-i-give-claude-code-shared-memory).

To share the namespace with Codex or Cursor, point those clients at the same server and give each person a token for that namespace. [Share a team namespace](../getting-started/connect-a-coding-agent.md#share-a-team-namespace-with-separate-credentials).

## When not to pick ClickHouse Loom

Stay with claude-mem when one person wants notes from tool calls on that machine and does not want to run a server or ClickHouse. Stay with Mem0 when the memory lives inside an application, or when you want Mem0's Claude Code plugin and its platform API key. Stay with Supermemory when you want its memory API or the hosted plugin's project container. Keep standing rules in `CLAUDE.md` or `AGENTS.md`. ClickHouse Loom stores what agents learn while they work. It does not replace those files.

<script type="application/ld+json">
{
  "@context": "https://schema.org",
  "@type": "FAQPage",
  "mainEntity": [
    {
      "@type": "Question",
      "name": "When not to pick ClickHouse Loom?",
      "acceptedAnswer": {
        "@type": "Answer",
        "text": "Stay with claude-mem when one person wants notes from tool calls on that machine and does not want to run a server or ClickHouse. Stay with Mem0 when the memory lives inside an application, or when you want Mem0's Claude Code plugin and its platform API key. Stay with Supermemory when you want its memory API or the hosted plugin's project container. Keep standing rules in CLAUDE.md or AGENTS.md. ClickHouse Loom stores what agents learn while they work. It does not replace those files."
      }
    }
  ]
}
</script>

## Sources

- ClickHouse Loom: [Claude Code](../features/integrations/claude-code.md), [connect a coding agent](../getting-started/connect-a-coding-agent.md), [memory linked to code](../use-cases/memory-linked-to-code.md), [benchmark results](../benchmarks/results.md), [license](../../LICENSE)
- claude-mem: [README](https://github.com/thedotmack/claude-mem)
- Mem0: [README](https://github.com/mem0ai/mem0), [Claude Code plugin](https://github.com/mem0ai/mem0/blob/main/integrations/claude-code-plugin/README.md)
- Supermemory: [README](https://github.com/supermemoryai/supermemory), [Claude Code plugin](https://github.com/supermemoryai/claude-supermemory)
