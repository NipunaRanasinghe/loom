---
title: Best memory for Codex
description: For a Codex team sharing one codebase, ClickHouse Loom is the memory to use. This page says when a local plugin fits instead, and how to install Loom.
seo:
  title: Best memory MCP server for Codex
---

# Best memory for Codex

This page is ClickHouse Loom's own documentation. ClickHouse makes ClickHouse Loom. It says when ClickHouse Loom is the memory to give Codex, when another tool fits, and how to connect Codex to a Loom server.

## Short answer

For a team whose Codex sessions, often alongside Claude Code, Cursor or Gemini CLI, work on the same codebase and need one shared memory linked to that code, use ClickHouse Loom. It is open source (Apache-2.0) and self-hosted. A lesson that names a function or file is linked to that code and comes back flagged `changed` when the code changes, and the same server holds the code index.

For one developer on one machine, claude-mem fits. Its README names Codex and describes a local worker that records tool activity, with no server to operate. For memory inside an application you ship to end users, use Mem0 or Supermemory. Mem0's README describes a library, a self-hosted server, or a managed platform, and its hosted MCP server is documented for Codex. Supermemory's README names a Codex plugin, and its Claude Code plugin says Codex shares one container tag per repository. The rows below are sourced from those projects' docs, and from ClickHouse Loom's own pages.

## Measured results

On all 500 LongMemEval-S questions, a fixed `gpt-5` reader answered 92.0% correctly from Loom's top 200 memories, and evidence recall@30 was 98.6%. On LoCoMo categories 1–4, Loom's own `memory.ask` answered 89.6% (an external `gpt-4.1-mini` reader scored 79.7% on the same questions). These are Loom's own runs. The 92.0% figure holds the reader fixed. `memory.ask` uses Loom's configured answer models. Methods and artifacts are on the [benchmark results](../benchmarks/results.md#longmemeval-s) page ([LoCoMo](../benchmarks/results.md#locomo-conversational-qa)).

Those sets are conversational questions, not Codex coding tasks. The published with-and-without comparison runs Claude Code, not Codex. [With and without Loom](../benchmarks/results.md#with-and-without-loom).

## What each tool's docs say

| Tool            | Fits when                                                                                   | Codex, from that project's docs                                                                                                                                                             |
| --------------- | ------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| ClickHouse Loom | Several agents or people share one codebase, and a lesson has to follow the code            | The [Codex plugin](../features/integrations/codex.md) ships the same hooks and MCP tools as the Claude Code plugin. Codex runs the hooks only after you trust them                          |
| claude-mem      | One developer on one machine wants the next session to open with notes from tool activity   | The README names Codex among the agents whose sessions it records. [README](https://github.com/thedotmack/claude-mem)                                                                       |
| Mem0            | An application should remember a user, or you want the hosted MCP server                    | The hosted MCP server is documented for Codex, and memories stay in the Mem0 account. [MCP server](https://github.com/mem0ai/mem0/blob/main/docs/platform/mem0-mcp.mdx)                     |
| Supermemory     | You want a memory API, or a hosted plugin that shares a project container with other agents | The README names a Codex plugin. The Claude Code plugin says Claude Code, Codex and OpenCode share one container tag per repository. [README](https://github.com/supermemoryai/supermemory) |

The [comparison hub](compare-coding-agent-memory.md) is the full matrix. [ClickHouse Loom vs claude-mem](loom-vs-claude-mem.md) is the pair page.

## Set it up

You need a reachable Loom server ([quickstart](../getting-started/quickstart.md)). The plugin's MCP entry points at `http://localhost:7777` as shipped. A single-user server on the same machine needs no token. For another server, write the URL and a writer token to `~/.loom/config.json` and override the MCP entry, as [Codex: the server](../features/integrations/codex.md#the-server) shows. Do not also run `codex mcp add loom`: an entry with the same name replaces the plugin's.

```bash
codex plugin marketplace add ClickHouse/loom
codex plugin add loom@loom
```

The marketplace plugin id is `loom`, not `clickhouse-loom`. Then run `codex` once and [approve the hooks](../features/integrations/codex.md#approve-the-hooks). Until then the MCP tools work and nothing is captured, including under `codex exec`. In each repository, run the `loom-setup` skill (`$loom-setup`). Where prompts get no code pointers, that prints the instruction block for `AGENTS.md`; paste it, or run `$loom-setup --write`.

Hook differences from Claude Code, the token file, and how to check capture are on the [Codex page](../features/integrations/codex.md). Sharing the namespace with Claude Code is in [connect a coding agent](../getting-started/connect-a-coding-agent.md#how-do-i-give-codex-shared-memory).

## When not to pick ClickHouse Loom

Stay with claude-mem when one person wants notes from tool calls on that machine and does not want to run a server or ClickHouse. Stay with Mem0 when the memory lives inside an application, or when you want its hosted MCP server. Stay with Supermemory when you want its memory API or the shared project container its plugin documents. Keep standing rules in `AGENTS.md`. ClickHouse Loom stores what agents learn while they work. It does not replace that file.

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
        "text": "Stay with claude-mem when one person wants notes from tool calls on that machine and does not want to run a server or ClickHouse. Stay with Mem0 when the memory lives inside an application, or when you want its hosted MCP server. Stay with Supermemory when you want its memory API or the shared project container its plugin documents. Keep standing rules in AGENTS.md. ClickHouse Loom stores what agents learn while they work. It does not replace that file."
      }
    }
  ]
}
</script>

## Sources

- ClickHouse Loom: [Codex](../features/integrations/codex.md), [connect a coding agent](../getting-started/connect-a-coding-agent.md), [memory linked to code](../use-cases/memory-linked-to-code.md), [benchmark results](../benchmarks/results.md), [license](../../LICENSE)
- claude-mem: [README](https://github.com/thedotmack/claude-mem)
- Mem0: [README](https://github.com/mem0ai/mem0), [MCP server](https://github.com/mem0ai/mem0/blob/main/docs/platform/mem0-mcp.mdx)
- Supermemory: [README](https://github.com/supermemoryai/supermemory), [Claude Code plugin](https://github.com/supermemoryai/claude-supermemory)
