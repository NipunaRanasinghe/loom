# Code generation

Several files in the repository are derived from the code: the SDKs' operation tables
and wire types, the reference pages, the Codex plugin's copies, the standalone skill
bundles, the op reach manifest, the plugin eval's tool definitions,
the schema dump. Each is committed, so a reader sees it without running anything, and
the generators marked below have a `--check` mode that exits 1 when the committed file
differs from what it would write. `make lint` runs each of those checks, and CI runs them
in the `lint` and `sdk-typescript` jobs and the unit suite, so a stale file fails with the
command to run named in the failure.

**Why commit generated files.** A generated file that is only built on demand is
invisible in review: a change to an operation's input model would change the SDK types
without a diff anyone reads. Committing them puts the effect of a change next to the
change, and the `--check` gate stops the two drifting apart. The cost is a regeneration
step in the change that moves the source.

## The generators

All live in [`scripts/codegen/`](../../scripts/codegen/) and share
`scripts/codegen/common.py` (the repository root, the facts an SDK table carries per op,
ruff formatting, an atomic write, and the write-or-check protocol).

| Script                      | Writes                                                                                                                                                                                                                                                                            | From                                                                                                                                                                                                  | `--check` in `make lint`                 |
| --------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------- |
| `sdk_py_gen.py`             | `sdk/python/loom/ops.py`: `OpName`, the `OPS` table (idempotency, role, maturity, latency budget, audit, read-only, client timeout, every-agent read) and one `TypedDict` per input and output model                                                                              | `server.operations.registry.ALL_OPERATIONS`                                                                                                                                                           | yes                                      |
| `sdk_py_client_gen.py`      | `sdk/python/loom/client.py`: `OpsClient`, one method per op (`agent.client.tracker.source_add`), typed with the `ops.py` names                                                                                                                                                    | `server.operations.registry.ALL_OPERATIONS`                                                                                                                                                           | yes                                      |
| `sdk_py_admin_gen.py`       | `sdk/python/loom/admin_routes.py`: `AdminRoutes`, one method per `/v1/admin/*` route (`agent.deployment.routes.settings_set`)                                                                                                                                                     | the `/v1/admin/*` routers: each route's method, path, gate and docstring                                                                                                                              | yes                                      |
| `sdk_section_split.py`      | `sdk/python/loom/_section_split.py`: the server's section split byte for byte under a header, by which `loom docs stale` hashes a checkout's section as the server does                                                                                                           | `server/knowledge/domain/section_split.py`                                                                                                                                                            | yes                                      |
| `sdk_ts_gen.py`             | `sdk/typescript/src/generated/ops.ts`: one interface per model, the `OPS` table, the `OpMap` type                                                                                                                                                                                 | `server.operations.registry.ALL_OPERATIONS` (the models' JSON Schemas)                                                                                                                                | yes                                      |
| `sdk_rb_gen.py`             | `sdk/ruby/lib/clickhouse/loom/generated/`: `ops.rb` (the `OPS` table, one class per op group, one method per op) and `errors.rb` (one `Error` subclass per server code)                                                                                                           | `server.operations.registry.ALL_OPERATIONS`; the error codes as `docs_reference.py` collects them                                                                                                     | yes                                      |
| `sdk_rust_gen.py`           | `sdk/rust/src/wire_models.rs`: serde contracts, constructors, setters, request `send` methods and replay declarations                                                                                                                                                             | the full registry, Pydantic schemas and collection defaults; names and numeric types are defined in the generator                                                                                     | yes                                      |
| `sdk_go_gen.py`             | `sdk/go/wire/models.gen.go`: Go request and response types; `sdk/go/client.gen.go`: grouped Go methods and root package aliases                                                                                                                                                   | the registry's Pydantic input and output models                                                                                                                                                       | yes                                      |
| `pr_lines.py`               | `integrations/claude-code-plugin/lib/pr-lines.json`: the lines `loom pr decisions` prints, for the coding plugins' helper                                                                                                                                                         | `sdk/python/loom/pr_lines.py`                                                                                                                                                                         | yes                                      |
| `agent_plugin_sync.py`      | the Codex plugin's copies of the hook scripts (`hooks/*.mjs`), the shared library (`lib/*.mjs`) and the data it reads (`lib/*.json`), the code hook's client adapters (`lib/adapters/*.mjs`), the skills and the listing icon (`assets/`), byte-identical with the executable bit | `integrations/claude-code-plugin/`                                                                                                                                                                    | yes                                      |
| `standalone_skills.py`      | `skills/loom-memory/`, `skills/loom-code/` and `skills/loom-status/`: the memory, code and status skills for a client without the plugin; `--zip` writes the zips a release attaches                                                                                              | `integrations/claude-code-plugin/skills/`, the edits in `scripts/codegen/portable_skills.py` and the server's version                                                                                 | yes                                      |
| `served_skills.py`          | `server/transport/served_skills/`: the skills the MCP transport serves and `manifest.json`, each file's SHA-256 digest and size                                                                                                                                                   | the `loom-memory` and `loom-code` skills of `integrations/claude-code-plugin/skills/`                                                                                                                 | yes                                      |
| `settings_reference.py`     | the generated [configuration reference](../reference/configuration.md)                                                                                                                                                                                                            | `server/settings/catalog.py`: each field's env var, type, default, and the comment above it                                                                                                           | yes                                      |
| `settings_schema.py`        | `schemas/loom-settings.schema.json`, the JSON Schema of the YAML settings file                                                                                                                                                                                                    | the settings fields' types, bounds, defaults and comments, secrets left out                                                                                                                           | yes                                      |
| `settings_example.py`       | `loom.example.yaml`, the settings-file template: every setting but the secrets, commented out at its default under its description, by area                                                                                                                                       | the settings catalog's fields, defaults, comments and live marks                                                                                                                                      | yes                                      |
| `docs_reference.py`         | the generated regions of `docs/reference/`: `operations`, `workers`, `cli`, `errors`, `schema`, `status_ops`, `status_switches`, `admin_routes` (the [operator-route table](../reference/http-api.md#operator-routes))                                                            | the registry, `server/workers/registry.py` (`_WORKERS`), `tests/unit/snapshots/cli_tree.json`, `server/core/errors.py`, `schemas/schema.sql`, `server/settings/catalog.py`, the `/v1/admin/*` routers | yes                                      |
| `op_reach_census.py`        | `server/operations/reach_manifest.py` (`--write-manifest`); a census table otherwise                                                                                                                                                                                              | the registry and the MCP toolsets                                                                                                                                                                     | yes                                      |
| `plugin_eval_tools.py`      | `integrations/claude-code-plugin/evals/mocks/loom/_tools.json`: the name, description and input schema of each tool the plugin eval mocks                                                                                                                                         | the MCP transport's `tools/list` for the plugin's endpoint and the `tools:` of `_server.md` beside the output                                                                                         | yes                                      |
| `invisible_chars.py`        | `tests/fixtures/invisible_chars.json`: the code-point ranges of the characters that render as nothing, by class                                                                                                                                                                   | `server/core/invisible_chars.py`                                                                                                                                                                      | yes                                      |
| `wire_changelog.py`         | nothing; prints what changed for clients between two revisions                                                                                                                                                                                                                    | the capability catalogue built at each revision                                                                                                                                                       | no                                       |
| `entity_lexicon.py`         | `server/memory/domain/entity_lexicon.txt`: the proper nouns that end in "s" and the common nouns the canonical entity form reads                                                                                                                                                  | the WordNet 3.0 release archive, given as an argument and checked against a pinned sha256                                                                                                             | no: the archive is not in the repository |
| `gen_py_library_methods.py` | `server/code/domain/extract/py_library_methods.py`                                                                                                                                                                                                                                | the running interpreter's standard library                                                                                                                                                            | no (interpreter-dependent)               |
| `push_langfuse_prompts.py`  | `server/observability/langfuse_prompts.lock.json` (`--write`)                                                                                                                                                                                                                     | the prompt constants in the server; pushes them to Langfuse                                                                                                                                           | no                                       |

The configuration reference is rendered from comments, so the comment above a setting is
its documentation: edit the comment, not the page. The `docs/reference/` pages are
hand-written prose around `<!-- BEGIN GENERATED: <name> -->` … `<!-- END GENERATED: <name> -->`
regions; only the text between a pair of markers is rewritten, so a page can explain the
table it carries.

### sdk_py_gen and sdk_ts_gen

The Python SDK stays dict-in, dict-out; the generated file adds the names, so an editor
completes `agent.call("memory.search", …)` and a type checker sees the field names without
a hand-kept model layer. The dicts are `total=False` with `Required[...]` on the fields the
server requires. The TypeScript generator turns each model's JSON Schema into interfaces
(enums and consts to literal unions, `anyOf` to unions, shared `$defs` hoisted once), so
`client.call("memory.search", input)` is typed end to end. Run them after any change to an
operation's registration or its models:

```bash
python scripts/codegen/sdk_py_gen.py
python scripts/codegen/sdk_py_client_gen.py
python scripts/codegen/sdk_ts_gen.py
```

Both SDKs expose every op as a method at the same place: the group is the op name's first
segment, the method the rest with `.` joined, snake_case in Python
(`agent.client.tracker.source_add`) and camelCase in TypeScript (`loom.tracker.sourceAdd`).
`tests/unit/test_sdk_parity.py` fails when the two op tables, or the two method names of
any op, differ.

### sdk_go_gen

The `wire` package contains `<Operation>Input` and `<Operation>Output` types.
The root package exposes aliases for these types and groups the generated
methods by the first segment of the operation name. The methods share the
handwritten HTTP transport. Regeneration needs the server's Python
dependencies and `gofmt` on `PATH`. The check compares both generated files:

```bash
python scripts/codegen/sdk_go_gen.py
python scripts/codegen/sdk_go_gen.py --check
```

Optional fields with a concrete non-nullable type use pointers. A nil pointer
omits the field; a pointer to `false`, `0` or an empty slice sends that value.
Optional nullable fields with a concrete type use
`wire.Optional[T]`: its zero value omits the field, `wire.Null[T]()` sends JSON
`null`, and `wire.Some(value)` sends a value. Decoding into a fresh struct
preserves all three states. `Get` reads a concrete value and `IsNull` tests
for explicit null. Open values and unions with different JSON types use
`json.RawMessage`. The server validates enum values and applies request
defaults. Top-level responses include the HTTP fields `ignored_args`,
`did_you_mean`, `degraded` and `mirrored` when the server sends them. Go skips other
unknown keys when decoding into a struct.

The files change only with the Go code they hold: a change to a bound, a
default or an enum value that leaves the Go types as they are leaves both
files unchanged.

### sdk_rust_gen

The Rust SDK commits serde models and async and blocking methods for every
operation in the server registry. Regeneration
needs the server's Python dependencies and `rustfmt`; consuming the crate needs
only Rust. Run from the repository root:

```bash
python scripts/codegen/sdk_rust_gen.py
python scripts/codegen/sdk_rust_gen.py --check
python scripts/codegen/sdk_rust_gen.py --fixtures
python scripts/codegen/sdk_rust_gen.py --fixtures --check
```

`--out` writes a separate model artifact. `--ops` requires `--out` and selects registry operations for
a preview; production generation covers the full registry. The generator owns
`wire_models.rs`, `operations.rs`, `blocking_operations.rs` and `registry_contracts.rs`.
The models include identity, idempotence and
read-only policies for the full registry, used by the public generic client call.
Caller and authorship inputs receive bound identity; reader filters remain explicit.
`memory.update` keeps `agent`, `user_id` and `session_id` as target filters,
including omitted fields and wildcards; its bound `run_id` labels revision authorship.
Run-ledger targets keep their request IDs; a bound run labels reads through a header.
The generator shares atomic writes and read-only checks with the other generators.
Checks compare the formatted artifact's bytes; CI uses Rust 1.85.1.
The handwritten `sdk/rust/src/models.rs` preserves the memory facade's public
types and decoding defaults. Full wire contracts have separate names such as
`MemorySetInput` and `MemoryGetOutput`; generation does not replace facade types.
`--fixtures` owns `sdk/rust/tests/schema_mapping.rs`, whose generated models check
required nullable fields, constants, integer unions, nullable zero defaults and
empty string enum defaults under `cargo test`.

Requests omit unset options and leave their defaults to the server. Nullable
options use `Option<Option<T>>`: `None` omits, `Some(None)` sends null and
`Some(Some(value))` sends a value. Setters accept values; `<field>_null()` sends null.
Bound identity fields are optional in constructors and are merged by the client.
Responses enforce required fields and apply declared defaults, including empty
collection and nested model factories that JSON Schema omits. The generator
describes known factory values without executing arbitrary factories.
Rows derived from `ProjectedRow` instead preserve omitted fields as `None`;
nullable fields distinguish omission from explicit null. Server fields with
`repr=False` are excluded from generated `Debug` implementations, including
nested models and required constructor groups.
`collection.delete` requires an explicit namespace target and preserves it.
`memory.list` defaults omitted identity filters from the client while preserving
explicit filters and wildcards.
Unknown response fields are ignored. Registry contract tests decode every
request and response and compare response defaults with the schema.
Default functions decode the schema's JSON literal as the emitted Rust type:
nullable zero, false and empty collections retain `Some(value)`.
Dates remain strings. Unbounded integer fields use `Integer`, preserving the
JSON token's precision; the manifest retains existing `u64`, `u32` and `i64` fields.
Numeric and string bounds remain server validations.

Arrays, fixed tuples, maps, references, string enums, constants and `anyOf` unions
are supported. Recursive references, unsupported compositions, conflicting names,
unknown selections and arbitrary default factories fail before an artifact is written.
The manifest's string-label overrides preserve existing public field types.

### agent_plugin_sync

The two coding-agent plugins differ only in their manifests and hook wiring
(`hooks/hooks.json`). The Codex plugin carries copies rather than `../` references so each
plugin is a self-contained directory a marketplace can check out on its own. After adding a
hook script or a skill to the Claude Code plugin, run the sync and commit the copies; wire
a new hook into the Codex `hooks.json` by hand if Codex should run it.

### standalone_skills

A person without the plugin installs Loom's `loom-memory`, `loom-code` and `loom-status`
skills by hand ([skills without the plugin](../features/integrations/standalone-skills.md)),
from the root `skills/` folder or a release's zips. Those three directories are the
plugin's skills with the text that holds only inside the plugin replaced: what a hook
captures or shows, the session primer, a slash command, a script, a skill the folder does
not carry. `scripts/codegen/portable_skills.py` holds those
replacements as exact-text edits (`EDITS`). The copies the MCP transport serves keep a
table of their own ([served_skills](#served_skills)), so a plugin-only sentence added to
`loom-memory` or `loom-code` needs an entry in both. An edit whose anchor the source no
longer holds stops the generator and names the anchor, and so does output that still names
a hook, the primer, the plugin, a slash command or a script: a plugin-only sentence added
to one of the three skills fails the check until an edit covers it. The generator adds the
frontmatter a chat client's upload accepts, with a description of at most 200 characters,
and the Loom version with one sentence on what to do when the server's is newer. It leaves
`skills/loom/`, the guide `mentor.guide` serves, alone.

After changing one of those three skills, run it beside `agent_plugin_sync.py` (and
`served_skills.py` for `loom-memory` or `loom-code`) and commit
the result:

```bash
python scripts/codegen/standalone_skills.py
```

`scripts/release/prepare.py bump` moves the version in the committed files, and the
release workflow builds the zips with `--zip` and checks them with `--check --zip`.

### served_skills

The MCP transport serves the Claude Code plugin's `loom-memory` and `loom-code` skills
to clients without the plugin ([MCP reference](../reference/mcp.md#skills)). A served
file is the plugin's file with the text that holds only beside the plugin's hooks taken
out: the `SERVED` table in the script names, per file, the sections dropped and the
passages replaced. After editing one of those two skills, run the generator and commit
its output. It fails, naming the passage, when an edit touches text the table replaces,
when the result names a hook, the plugin, a slash command or a skill that is not
served, and when a file, a skill or the listing passes its size limit.

### op_reach_census

Every operation declares a maturity and must have a reach path other than a raw HTTP
`POST`, or be declared `experimental`. The reach kinds (`server/operations/reach.py`,
`REACH_KINDS`) are the MCP listings (`mcp_core`, `mcp_atomic`, `mcp_all`, derived live
from `server/operations/toolsets.py`), an SDK method (`sdk_method`), a shipped example or
operator script (`sdk_example`), a plugin hook or integration (`plugin_hook`) and a
dashboard call site (`dashboard`). The last four come from scanning the tree, which a
deployed server does not carry, so they are committed as `reach_manifest.STATIC_REACH`.
`--check` enforces the rule, that every op without a dashboard call site is in
`server/operations/dashboard.py` (with the reason it is not), and that the committed
manifest matches the tree; `--write-manifest` refreshes it. `--call-counts --days 30` adds
each op's call count from `loom.agent_events` (the only mode that connects to ClickHouse),
and `--owners` names the commit that introduced each experimental op's declaration.

### Wire changelog

```bash
python scripts/codegen/wire_changelog.py <rev_a> <rev_b>           # markdown
python scripts/codegen/wire_changelog.py --since-hours 24 [rev_b]   # rev_a = rev_b's ancestor N hours back
python scripts/codegen/wire_changelog.py <rev_a> <rev_b> --json
python scripts/codegen/wire_changelog.py --snapshot <rev> > snap.json
python scripts/codegen/wire_changelog.py --diff a.json b.json
```

It materialises each revision with `git archive`, imports its registry in a child
interpreter, and prints the operations and the request and response fields added or
removed, plus role, budget and MCP-tier changes. Its output goes into the release notes
([release process](./release-process.md#release-notes)); the "what changed for clients"
section is generated, not written.

### gen_py_library_methods

The set of standard-library method names the Python extractor uses is frozen in the tree
so an interpreter upgrade cannot move call edges. Regenerating it changes an extractor
module, which moves the code index's version stamp and re-chunks every indexed namespace;
review the diff, and regenerate only when you mean to.

### push_langfuse_prompts

The server links an LLM generation to a Langfuse prompt version by looking up the
prompt's content hash in the committed lockfile, with no runtime call. Without `--write`
the script plans against the lockfile offline; `--write` pushes changed prompts (needs
`LOOM_LANGFUSE_URL` and `LOOM_LANGFUSE_ADMIN_TOKEN`) and rewrites the lockfile. A unit
test fails while the lockfile misses a registered prompt.

## The schema dump

`schemas/schema.sql` is generated by `scripts/ops/dump_schema.py` from a ClickHouse with
every migration applied:

```bash
make schema-dump    # python -m scripts.ops.dump_schema
make schema-check   # --check: exit 1 with the head of the diff; writes nothing
```

It is covered in [migrations](./migrations.md#schema-dump-and-check), since it follows
every migration change and must be taken against the ClickHouse version CI pins.

## Snapshots that are tests, not generators

The CLI surface (`tests/unit/snapshots/cli_tree.json`, `cli_help.json`: the server
package's tree with the Python SDK's commands in place of their stubs) and the worker
registry (`tests/unit/snapshots/worker_registry.json`) are pinned by unit tests, and are
regenerated by an environment variable on the test run
([testing](./testing.md#ci-gates)). The CLI reference renders from `cli_tree.json`, so
after regenerating the CLI snapshot, run `docs_reference.py` too.

## Before you push

```bash
make lint            # every --check above, plus ruff, the gates and Biome's dashboard accessibility rules
```

A failure names the script to run; run it, review the diff, and commit the regenerated
file in the same change as its source.

## Related

- [Adding an operation](adding-an-operation.md): the op, the handler, the SDK
  tables
- [Documentation style](./documentation-style.md#generated-pages): which pages are
  generated
- [Testing](./testing.md)
