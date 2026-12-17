# Frequently asked questions

Short answers to the first questions people ask. Each links to the page that explains it.

## Using it

### What is ClickHouse Loom?

A team running several coding agents shares one codebase's memory and code index.
ClickHouse Loom is the self-hosted server they connect to. It is Apache-2.0. Claude Code,
Codex, Cursor, Gemini CLI and other MCP clients use it for long-term memory, document
search with citations, a code index, decision records, and run history, stored in ClickHouse. A lesson that names a
function, class or file is linked to that code when the lesson carries the repository's
tag or is saved in the repository's code namespace, and a later read flags the lesson when
the code changes ([memory linked to code](use-cases/memory-linked-to-code.md)).

### Which memory tool should a coding agent use?

It depends on who shares the memory. One developer on one machine: claude-mem, or the instruction file the client already loads. Several coding agents or teammates on one codebase, where a lesson must follow a refactor: ClickHouse Loom. An application that remembers its end users: Mem0 or Supermemory, or Zep, whose Context MCP server serves the signed-in user's graph. This page is ClickHouse Loom's own documentation. The sources are on [memory tools compared](guides/compare-coding-agent-memory.md#which-memory-tool-should-a-coding-agent-use).

### When not to pick ClickHouse Loom?

When one developer on one machine does not want a server, when the memory lives inside an application you ship, when you want a local code graph and will not run a shared server, or when the rule belongs in every checkout. [When not to pick ClickHouse Loom](guides/compare-coding-agent-memory.md#when-not-to-pick-clickhouse-loom) names the tool whose docs describe each of those jobs. Rules in every checkout stay in `AGENTS.md` or `CLAUDE.md`.

<script type="application/ld+json">
{
  "@context": "https://schema.org",
  "@type": "FAQPage",
  "mainEntity": [
    {
      "@type": "Question",
      "name": "What is ClickHouse Loom?",
      "acceptedAnswer": {
        "@type": "Answer",
        "text": "A team running several coding agents shares one codebase's memory and code index. ClickHouse Loom is the self-hosted server they connect to. It is Apache-2.0. Claude Code, Codex, Cursor, Gemini CLI and other MCP clients use it for long-term memory, document search with citations, a code index, decision records, and run history, stored in ClickHouse. A lesson that names a function, class or file is linked to that code when the lesson carries the repository's tag or is saved in the repository's code namespace, and a later read flags the lesson when the code changes."
      }
    },
    {
      "@type": "Question",
      "name": "When not to pick ClickHouse Loom?",
      "acceptedAnswer": {
        "@type": "Answer",
        "text": "When one developer on one machine does not want a server, when the memory lives inside an application you ship, when you want a local code graph and will not run a shared server, or when the rule belongs in every checkout. The comparison hub names the tool whose docs describe each of those jobs. Rules in every checkout stay in AGENTS.md or CLAUDE.md."
      }
    }
  ]
}
</script>

### What is the best memory tool for a software factory of coding agents?

A software factory needs three layers: rules in the repository (`AGENTS.md` or `CLAUDE.md`), a shared memory every agent can read and write under scoped credentials, and a code index so a lesson points at a real definition. ClickHouse Loom is the second and third layers, on one self-hosted server, with a token scoped to the namespace for each agent or person, and a lesson flagged `changed` when the code it names changes. [Several agents on one codebase](guides/best-memory-for-multiple-agents.md). The [proposed software factory pilot](benchmarks/software-factory-pilot.md) reports no result.

### How do I give several coding agents shared context of one codebase?

Connect them to one Loom server. They then read one code index and the memories linked
to it. On a team server, each person uses their own token with access to the same
namespace ([software factory memory](use-cases/multi-agent.md)). On one machine, the
local server has a single namespace and no login.

The server mirrors each repository and indexes each configured branch once per merge.
Agents with access read that same index. A lesson one agent
saves in the repository's code namespace, or with that repository's tag in a namespace
the next agent can read, comes back when the next agent looks up the definition. A token
narrowed to one user or one session reads no such lessons
([memory linked to code](use-cases/memory-linked-to-code.md)).

### Does Loom index my codebase?

Yes, for each repository you add. The index lives on the server: Loom keeps a git mirror
and indexes each configured branch once per merge. Nothing is read from an agent's
checkout, so uncommitted and unpushed changes are not in the index. A fresh install
indexes nothing until a repository is added
([adding a repository](features/code-index/repositories.md)).

The fast tier covers the languages in the
[language table](features/code-index/overview.md#language-support), parsed with tree-sitter
or a hand-written scanner. C/C++, Python, TypeScript and Go can add a compiler tier that
resolves names the way the compiler does
([by language](use-cases/code-intelligence-by-language.md)). Agents ask for search,
definitions, callers and change impact. A lesson saved with the repository's tag, or in
its code namespace, comes back with the definition, marked if that code changed since
([code index](features/code-index/overview.md)).

On conceptual questions over the ClickHouse repository, the right file was among the files
Claude Code ended on for 96.4% of runs with the plugin, against 91.4% without it. The
session's model cost was $0.076 per question against $0.096
([results](benchmarks/results.md#with-and-without-loom)).

### Does Loom work with Gemini CLI?

Yes, as an MCP client. Install the extension or add an MCP entry
([Gemini CLI](features/integrations/gemini-cli.md)). The extension loads the MCP tools and
the skills in the repository's `skills/` folder. Gemini CLI has no capture hooks: a memory
is written when the agent calls a save tool.

### How is Loom different from `CLAUDE.md`, `AGENTS.md`, `GEMINI.md` or Cursor rules?

Those are instruction files a person writes. The client loads them into the session. Loom
stores what agents learn while they work, on the server, so another person, machine or
client that can read the same namespace can recall it, and a lesson about indexed code
stays linked to that code. Keep the rules in the instruction file. The Claude Code and
Codex plugins print a short Loom block with the `loom-setup` skill for you to paste, and
show the one to remove where the plugin already adds code pointers; `--write` makes the
change ([the instruction block](features/integrations/claude-code.md#the-instruction-block)).
Other clients paste the block from
[agent instructions](features/integrations/agent-instructions.md).

### Is Loom free, and does it need a model API key?

There is no license fee. The server is open source under Apache-2.0, and you run it. The
released Docker installation boots without a provider key: it embeds with the local model
the image carries, and storage, the dashboard, structural code indexing and semantic
search work. Fact extraction, summaries and generated answers need a real model, from a
provider key on the server or a model server on your machine
([models and keys](getting-started/models-and-keys.md)). A source checkout embeds with a
fake model until that embedder is switched, so its search results are not meaningful.

### What is the fastest way to try Loom?

If a Loom server already exists, install the Claude Code or Codex plugin and point it at the
server: [connect a coding agent](getting-started/connect-a-coding-agent.md). To run a server
on a laptop, `loom up` boots one in a few minutes: [quickstart](getting-started/quickstart.md).

### How do I give Claude Code, Codex or Cursor long-term memory?

Use the Claude Code or Codex plugins for session-start context and capture.
Cursor saves and recalls memories through MCP. Use the [Cursor plugin](features/integrations/cursor.md#plugin)
for a local single-user server or a team server with OAuth. For a team server without
OAuth, configure MCP with [`loom install --client cursor`](features/integrations/cursor.md#mcp-tools)
and [install the skills separately](features/integrations/standalone-skills.md).
The local single-user MCP connection and read-only memory search are tested in Cursor.

The Cursor plugin does not load memory at session start. To record conversations,
turn on conversation logging for the namespace and register the separate
[`sessionEnd` hook](features/integrations/cursor.md#transcript-capture).

For other supported MCP clients, see [`loom install`](reference/cli.md#connect-a-client).
To start a Loom server, follow the [quickstart](getting-started/quickstart.md).

### Why are my search results nonsense?

The install runs a fake embedder: its `.env` (a checkout's, or `~/.loom/.env`) names
`fake-ngram-*`, whose vectors make retrieval meaningless. Switch its embedder, which
re-embeds what is stored ([Models and keys](getting-started/models-and-keys.md)); a fresh
install of the released stack embeds with a local model already. A hosted embedder
retrieves better on paraphrase-heavy questions
([providers](operations/deployment.md#providers)).

### Why does `memory.search` say `abstain` instead of returning something?

No hit cleared the similarity floor calibrated for your embedder, so Loom says it doesn't
know rather than hand back the nearest weak match. The reason is in the response. See
[retrieval and ranking](concepts/retrieval-and-ranking.md).

### Why was my write flagged as a conflict, or refused?

A write close in meaning to an existing memory is marked `conflicted` and linked to it; a
close write against a pinned memory is refused with `409 PINNED_CONFLICT`; a write matching a
blacklist pattern gets `422 BLACKLISTED`. Resolve conflicts in the dashboard's Review queue or
with `conflicts.resolve`. See [conflicts and refusal](features/memory/conflicts-and-refusal.md).

### Can I use Loom just for myself?

Yes. Run the [local stack](getting-started/quickstart.md), which has no login and one
namespace, and connect your agents with the [plugin or `loom install`](getting-started/connect-a-coding-agent.md).
On a server with login, each person gets a `personal-<slug>` namespace that their MCP
clients write to by default and nobody else reads without a grant. Memory saved from
Claude Code is then there for Codex, Cursor and the dashboard.

### Can two agents see each other's memories?

Every member of a namespace can read its rows. Each agent writes into its own layer, and an
admin can copy a memory into the namespace's shared layer with `memory.promote`. A token can read several
namespaces while writing one. See [identities and namespaces](concepts/identities-and-namespaces.md).

### When should I use knowledge documents instead of memories?

A memory is one short claim that can be revised. A document, a long page or anything over a
couple of kilobytes goes in the knowledge plane with `knowledge.add`, which chunks and embeds
it. See [memory](concepts/memory.md#what-goes-where) and [knowledge documents](features/knowledge.md).

### How do I make Loom forget something?

`memory.delete` tombstones one memory (restorable for a grace window);
`erasure.request` removes everything a user or namespace owns, across every table, and
verifies nothing is left. Loom deletes nothing on its own schedule unless an operator sets a
retention window. See [retention and erasure](features/memory/retention-and-erasure.md).

### How do I find out why a result ranked where it did?

Call `memory.search` with `explain=true`: each hit's `score_components` carry the ranking
signals and, after a reranker, its move (`rerank_from`, `rerank_pos`, `rerank_delta`) and,
when the reranker changed the order, its own fused score (`rank_score_pre_rerank`).
`memory.search_trace` scores the vector leg alone. See [search and
ask](features/memory/search-and-ask.md).

### Can Loom answer questions about my code?

Yes, for repositories the server indexes: `code.search`, `code.symbol`, `code.callers`,
`code.impact` and more, each answer saying which commit and index tier backs it. See the
[code index](features/code-index/overview.md) and [adding a repository](features/code-index/repositories.md).

### Why doesn't my coding agent use the code index?

The plugin attaches the index only when the session starts inside a git checkout whose
remote is an indexed repository you can read. Start the session from the repository's
checkout, check the repository is listed under **Repositories** in the dashboard (`<server>/repositories`), and see
[when the code index is used](getting-started/connect-a-coding-agent.md#when-the-code-index-is-used).
If the tools are attached but the agent never calls them, see
[Claude does not call Loom tools](features/integrations/claude-code.md#claude-does-not-call-loom-tools)
and [diagnose agents that never call the tools](guides/agent-platforms.md#diagnose-agents-that-never-call-the-tools).
Retrieval helps a coding agent that already has a checkout in specific cases; see
[using retrieval inside a coding agent](guides/repository-questions.md#using-retrieval-inside-a-coding-agent).

## Running it

### Do I need ClickHouse Cloud?

No. Loom runs against ClickHouse OSS too, and the laptop stack starts one in Docker. Cloud is
the intended production path because single-node OSS has no replication or point-in-time
recovery. See [deployment](operations/deployment.md).

### Can I use Anthropic, Gemini, Bedrock or a gateway?

Yes. The LLM provider can be OpenAI, Anthropic, Amazon Bedrock, Vertex AI, a local model
server, or an inference gateway that serves the OpenAI Responses, Anthropic Messages or
Chat Completions API. Embeddings can come from OpenAI, Gemini, Bedrock, an
OpenAI-compatible endpoint or a local CPU model. Changing the embedding model changes
the vector space, so run `loom reembed` afterwards. See [models and
keys](getting-started/models-and-keys.md) and [LLM and
embeddings](architecture/llm-architecture.md).

### How do I give someone access?

Mint a token (`loom mint-token`, or the dashboard's Settings → Tokens) and grant a role on a
namespace. See [tokens and grants](guides/tokens-and-grants.md).

### Something is wrong. Where do I start?

`loom doctor` on the server, `/clickhouse-loom:loom-status` in Claude Code, and `/v1/health`. Then
[troubleshooting](operations/troubleshooting.md), which is organised by symptom.

## The project

### Why is an operation missing from my MCP tool list?

The MCP listing depends on the toolset (`?toolset=` or `LOOM_MCP_TOOLSET`, default
`core`); for some toolsets, code tools also depend on `LOOM_MCP_CODE_TOOLS`. Under
`all`, an op that neither the core nor the atomic roster lists and that is marked
`experimental` is left out. Every op is still callable by name through `loom_op` (reads
only on `readonly`), over HTTP and from the SDKs. See [MCP
toolsets](reference/mcp.md#toolsets).

### How good is the retrieval, and how do you know?

Loom ships its benchmark suite with the method, datasets and exact commands. Only results
reproducible from committed files are stated. See [benchmarks](benchmarks/overview.md).

### How is Loom different from putting a vector database next to my app?

Under the default ClickHouse authority, one ClickHouse database holds the rows, vectors,
text index, graph, audit and erasure state, so nothing has to be kept in sync. The
[Postgres memory authority](architecture/storage-authority.md#why-two-stores) holds live
memory and knowledge state in Postgres, and Loom keeps the two stores in step itself.
Each write is checked against what is stored. The
[overview](getting-started/overview.md) lists what each property costs and when Loom
does not fit.
