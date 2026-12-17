"""Generate Go wire types and client methods from the operation registry.

python scripts/codegen/sdk_go_gen.py
python scripts/codegen/sdk_go_gen.py --check
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

from pydantic import BaseModel
from pydantic.json_schema import (
    GenerateJsonSchema,
    JsonSchemaMode,
    JsonSchemaValue,
    models_json_schema,
)
from pydantic_core import core_schema

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:  # run as a file
    sys.path.insert(0, str(ROOT))

from scripts.codegen.common import (  # noqa: E402
    GeneratedFile,
    every_agent_ops,
    past_time_ops,
    session_content_ops,
)
from server.operations.read_projection import ProjectedRow  # noqa: E402

COMMAND = "python scripts/codegen/sdk_go_gen.py"
TARGET = GeneratedFile(ROOT / "sdk/go/wire/models.gen.go", COMMAND)
CLIENT_TARGET = GeneratedFile(ROOT / "sdk/go/client.gen.go", COMMAND)

_WORDS = re.compile(r"[A-Z]+(?=[A-Z][a-z])|[A-Za-z][a-z0-9]*|[0-9]+")
_PARAM_RESERVED = frozenset(
    (
        "break case chan const continue default defer else fallthrough for func go goto if "
        "import interface map package range return select struct switch type var "
        "ctx in len nil opts s"
    ).split()
)
_INITIALISMS = frozenset(
    (
        "ACL AI API ASCII CPU CSV DAG DNS GPU HTML HTTP HTTPS ID IP JSON JWT LLM MCP "
        "RPM RPC SDK SHA SHA1 SHA256 SLA SQL SSH TLS TTL UI URI URL UUID UTC UTF8 XML YAML"
    ).split()
)
_SCALARS = {"string": "string", "integer": "int64", "number": "float64", "boolean": "bool"}
_GO_SCALARS = {*_SCALARS.values(), "uint64"}
_RAW = "json.RawMessage"
_REF_PREFIX = "#/$defs/"
_HTTP_SUFFIX = "-HTTPResponse"
_HTTP_FIELDS = {
    "ignored_args": {"type": "array", "items": {"type": "string"}},
    "did_you_mean": {"type": "object", "additionalProperties": {"type": "string"}},
    "mirrored": {"type": "boolean"},
    "degraded": {"type": "array", "items": {"type": "string"}},
}
_IDENTITY_FIELDS = {"org", "namespace", "agent"}
# These namespaces name the object being managed, not the caller's scope.
_EXPLICIT_NAMESPACE_OPS = {
    "collection.budget_set",
    "collection.delete",
    "collection.move",
    "namespace.cancel_request",
    "namespace.delete",
    "namespace.join",
    "namespace.leave",
    "namespace.mark_seen",
    "namespace.register",
}
_POLICY_NAMESPACE_OPS = {
    "extraction_policy.clear",
    "extraction_policy.get",
    "extraction_policy.set",
}
_NO_IDENTITY_DEFAULTS = {
    **dict.fromkeys(
        _EXPLICIT_NAMESPACE_OPS | _POLICY_NAMESPACE_OPS | {"collection.create"}, {"namespace"}
    ),
    "memory.clear": {"agent"},  # A clear selector must come from the caller.
    # Omission keeps the namespace-wide ambiguity check.
    "memory.update": {"agent"},
    "memory.amend": {"agent"},
}
_SNAPSHOT_KEY = "NamespaceSnapshotOutput"
# conflicts.list compares the memory row's ClickHouse UInt64 version, a report's
# target_version is a UInt64 column, and a hit of a report's search takes a version over
# the same range; each overflows int64.
_UINT64_FIELDS = {
    ("server.memory.api.models_conflicts", "ConflictsListInput"): "before_version",
    ("server.memory.api.models_conflicts", "ConflictsListOutput"): "next_before_version",
    ("server.memory.api.models_conflicts", "_ConflictRow"): "version",
    ("server.knowledge.api.models_reports", "KnowledgeReportsSubmitInput"): "target_version",
    ("server.knowledge.api.models_reports", "KnowledgeReport"): "target_version",
    ("server.knowledge.api.models_reports", "KnowledgeReportDetail"): "target_version",
    ("server.knowledge.api.models_reports", "KnowledgeReportSearchHit"): "version",
    ("server.knowledge.api.models_reports", "KnowledgeReportSearchHitServed"): "version",
}
# Keep the existing Client.Search method and SearchHit result type.
_GROUP_NAMES = {"search": "LoomSearch"}
_ROOT_NAMES = {"SearchHit": "WireSearchHit"}
# These fields have server defaults but are the usual reason to make the call.
# WithInput still allows callers to omit them (for example, pack by situation).
_POSITIONAL_DEFAULTS = {"context.pack": "query", "working_memory.set": "content"}
_OPTION_FIELDS = {
    "context.pack": {
        "token_budget": "WithPackTokenBudget",
        "include_knowledge": "WithPackKnowledge",
    },
    "knowledge.search": {"top_k": "WithKnowledgeSearchTopK"},
    "working_memory.get": {"block_key": "WithWorkingMemoryGetBlockKey"},
    "working_memory.set": {"block_key": "WithWorkingMemorySetBlockKey"},
}


def _name(wire_name: str) -> str:
    words = _WORDS.findall(wire_name)
    name = "".join(
        "ETag" if w.upper() == "ETAG" else w.upper() if w.upper() in _INITIALISMS else w.title()
        for w in words
    )
    return name if name[:1].isalpha() else f"Field{name}"


def _ref_key(ref: str) -> str:
    if not ref.startswith(_REF_PREFIX) or "/" in ref[len(_REF_PREFIX) :]:
        raise ValueError(f"unsupported Go schema reference: {ref}")
    return ref[len(_REF_PREFIX) :].replace("~1", "/").replace("~0", "~")


def _parameter_name(field: str) -> str:
    first, *rest = _WORDS.findall(field) or ["value"]
    name = first.lower() + (_name("_".join(rest)) if rest else "")
    return name if name.isidentifier() and name not in _PARAM_RESERVED else "value"


class WireSchema(GenerateJsonSchema):
    def generate_inner(self, schema: Any) -> JsonSchemaValue:
        if self.mode == "serialization" and schema["type"] == "model":
            serializer = schema.get("serialization", {})
            returns = serializer.get("return_schema", {})
            if (
                serializer.get("type") == "function-wrap"
                and returns.get("type") == "dict"
                and returns.get("keys_schema", {}).get("type") == "str"
                and returns.get("values_schema", {}).get("type") == "any"
            ):
                # These wrappers filter the dumped fields. Their dict annotation
                # would hide the types of every declared field from the SDK.
                schema = {key: value for key, value in schema.items() if key != "serialization"}
        return super().generate_inner(schema)

    def model_schema(self, schema: core_schema.ModelSchema) -> JsonSchemaValue:
        model = schema["cls"]
        by_alias = self.by_alias
        if self.mode == "serialization":
            # HTTP calls model_dump(mode="json") without an alias override.
            self.by_alias = model.model_config.get("serialize_by_alias", False)
        else:
            self.by_alias = model.model_config.get("validate_by_alias", True)
        try:
            result = super().model_schema(schema)
        finally:
            self.by_alias = by_alias
        if self.mode == "serialization" and issubclass(model, ProjectedRow):
            result.pop("required", None)
        if field := _UINT64_FIELDS.get((model.__module__, model.__name__)):
            result["properties"][field]["x-loom-go-uint64"] = True
        return result


def _nested_refs(schema: Any) -> set[str]:
    if isinstance(schema, dict):
        if "$ref" in schema:
            return {_ref_key(schema["$ref"])}
        children = schema.values()
    elif isinstance(schema, list):
        children = schema
    else:
        return set()
    return set().union(*map(_nested_refs, children))


def _http_responses(
    definitions: dict[str, Any], output_keys: set[str], input_keys: set[str]
) -> dict[str, str]:
    """Add transport fields to top-level response objects only."""
    shared = input_keys | _nested_refs(definitions)
    keys = {}
    for key in sorted(output_keys):
        schema = definitions[key]
        props = schema.get("properties")
        if props is None:
            keys[key] = key  # Open maps already retain the metadata.
            continue
        target = key
        if key in shared:
            target = key + _HTTP_SUFFIX
            if target in definitions:
                raise ValueError(f"duplicate Go response schema {target}")
        if key == _SNAPSHOT_KEY:
            if target == key or props.keys() & _HTTP_FIELDS.keys():
                raise ValueError("Go snapshot payload must be shared and exclude HTTP feedback")
            definitions[target] = {
                "type": "object",
                "properties": _HTTP_FIELDS,
                "x-loom-go-embedded-payload": key,
            }
            keys[key] = target
            continue
        definitions[target] = {**schema, "properties": {**_HTTP_FIELDS, **props}}
        keys[key] = target
    return keys


class Emitter:
    """Render one shared set of Pydantic definitions and bind each op to its models."""

    def __init__(self, defs: dict[str, Any], public: dict[str, str]) -> None:
        self.names: dict[str, str] = {}
        used = {*public, "Optional", "Null", "Some"}
        for key in sorted(defs):
            name = "NamespaceSnapshotPayload" if key == _SNAPSHOT_KEY else _name(key)
            if key.endswith(_HTTP_SUFFIX):
                op_name = _name(key.removesuffix(_HTTP_SUFFIX))
                if public.get(op_name) == key:
                    name = op_name
            if public.get(name) == key:
                self.names[key] = name
                continue
            if name in used:
                name = f"Model{name}"
            if name in used:
                raise ValueError(f"duplicate Go model name {name} for {key}")
            used.add(name)
            self.names[key] = name

    def render(self, schema: dict[str, Any], *, unsigned: bool = False) -> str:
        unsigned = unsigned or schema.get("x-loom-go-uint64", False)
        if "$ref" in schema:
            return self.names[_ref_key(schema["$ref"])]
        if "anyOf" in schema:
            branches = [item for item in schema["anyOf"] if item.get("type") != "null"]
            # A UInt64 that also takes a decimal string for JavaScript: Go's uint64 is exact.
            if unsigned and {item.get("type") for item in branches} == {"integer", "string"}:
                return "*uint64" if len(branches) < len(schema["anyOf"]) else "uint64"
            if len(branches) == 1 and len(branches) < len(schema["anyOf"]):
                inner = self.render(branches[0], unsigned=unsigned)
                return inner if inner == _RAW else f"*{inner}"
            return _RAW
        if schema.get("type") == "object":
            return self._object(schema)
        if schema.get("type") == "array":
            return self._array(schema)
        if scalar := _SCALARS.get(schema.get("type")):
            return "uint64" if unsigned and scalar == "int64" else scalar
        if schema.get("type") == "null" or not schema.keys() - {
            "default",
            "description",
            "examples",
            "title",
        }:
            return _RAW
        raise ValueError(f"unsupported Go wire schema: {schema}")

    def _array(self, schema: dict[str, Any]) -> str:
        if "prefixItems" not in schema:
            return f"[]{self.render(schema.get('items', {}))}"
        items = schema["prefixItems"]
        types = {self.render(item) for item in items}
        if len(types) == 1 and len(items) == schema.get("minItems") == schema.get("maxItems"):
            return f"[{len(items)}]{types.pop()}"
        return _RAW

    def _object(self, schema: dict[str, Any]) -> str:
        props = schema.get("properties", {})
        extra = schema.get("additionalProperties", True)
        if props and extra == {}:
            # typed fields on an open object: a map keeps every key and map indexing
            return f"map[string]{_RAW}"
        if "patternProperties" in schema or (props and isinstance(extra, dict)):
            raise ValueError(f"unsupported Go object schema: {schema}")
        if not props:
            if extra is False or ("properties" in schema and "additionalProperties" not in schema):
                return "struct{}"
            return f"map[string]{self.render(extra if isinstance(extra, dict) else {})}"

        required = set(schema.get("required", ()))
        fields = []
        if payload := schema.get("x-loom-go-embedded-payload"):
            fields.append(self.names[payload])
        used = set()
        for key, field in props.items():
            name = _name(key)
            if name in used:
                raise ValueError(f"duplicate Go field name {name} for {key}")
            if not re.fullmatch(r"[A-Za-z0-9_.:-]+", key) or key == "-":
                raise ValueError(f"unsupported Go JSON field name: {key!r}")
            used.add(name)
            go_type = self.render(field)
            tag = key
            if key not in required:
                tag += ",omitempty"
                if go_type.startswith("*"):
                    go_type = f"Optional[{go_type[1:]}]"
                elif go_type != _RAW:
                    go_type = f"*{go_type}"
            elif field.get("x-loom-go-omit-blank"):
                tag += ",omitempty"
            fields.append(f'{name} {go_type} `json:"{tag}"`')
        return "struct {\n" + "\n".join(fields) + "\n}"

    def declaration(self, key: str, schema: dict[str, Any]) -> str:
        name = self.names[key]
        body = self.render(schema)
        alias = "" if body.startswith("struct") else "= "
        return f"type {name} {alias}{body}"


def _format(source: str) -> str:
    gofmt = shutil.which("gofmt")
    if not gofmt:
        raise SystemExit("Go SDK generation needs gofmt on PATH (install Go)")
    return subprocess.run(
        [gofmt], input=source, text=True, stdout=subprocess.PIPE, check=True
    ).stdout


def build_sources() -> tuple[str, str]:
    from server.operations.registry import ALL_OPERATIONS

    bindings: list[tuple[str, str, type[BaseModel], JsonSchemaMode]] = []
    for op in sorted(ALL_OPERATIONS, key=lambda item: item.name):
        bindings.extend(
            (
                (op.name, "Input", op.input_model, "validation"),
                (op.name, "Output", op.output_model, "serialization"),
            )
        )
    models = sorted(
        {(model, mode) for _, _, model, mode in bindings},
        key=lambda pair: (pair[0].__module__, pair[0].__name__, pair[1]),
    )
    roots, schema = models_json_schema(models, schema_generator=WireSchema)
    definitions = schema["$defs"]
    input_keys = {_ref_key(roots[m, mode]["$ref"]) for m, mode in models if mode == "validation"}
    responses = _http_responses(
        definitions,
        {_ref_key(roots[m, mode]["$ref"]) for m, mode in models if mode == "serialization"},
        input_keys,
    )
    public = {}
    op_types = []
    for op, suffix, model, mode in bindings:
        name = f"{_name(op)}{suffix}"
        key = _ref_key(roots[model, mode]["$ref"])
        if mode == "serialization":
            key = responses[key]
        elif op == "memory.history":
            # Scoped history has no server agent default. Omit a blank agent so
            # validation refuses the missing identity instead of reading empty-agent rows.
            definition = definitions[key]
            props = definition["properties"]
            definitions[key] = {
                **definition,
                "properties": {**props, "agent": {**props["agent"], "x-loom-go-omit-blank": True}},
            }
        if name in public:
            raise ValueError(f"duplicate Go op type {name} for {op}")
        public[name] = key
        op_types.append((name, key, op, suffix))

    for definition in definitions.values():
        lessons = definition.get("properties", {}).get("lessons", {})
        if lessons.get("items", {}).get("$ref") == "#/$defs/CodeLesson":
            # keep map access to code lesson entries
            lessons["items"] = {"type": "object", "additionalProperties": True}
    emitter = Emitter(definitions, public)
    descriptions = {
        name: f"{name} is the {'request to' if suffix == 'Input' else 'response from'} {op}."
        for name, _, op, suffix in op_types
    }
    decls = {
        emitter.names[key]: emitter.declaration(key, value) for key, value in definitions.items()
    }
    for name, key, _, _ in op_types:
        if name != emitter.names[key]:
            decls[name] = f"type {name} = {emitter.names[key]}"

    # The header holds no digest or count of the registry: such a line changes with
    # every model, so two changes to different ops would always conflict on it.
    parts = [
        "// Code generated by scripts/codegen/sdk_go_gen.py; DO NOT EDIT.\n\n"
        "// Package wire contains the Go requests and responses for Loom operations.\n"
        "package wire"
    ]
    if any(_RAW in declaration for declaration in decls.values()):
        parts.append('import "encoding/json"')
    for name, declaration in sorted(decls.items()):
        desc = descriptions.get(name, f"{name} is a model used by Loom operations.")
        parts.append(f"// {desc}\n{declaration}")
    client = _client_source(
        emitter,
        decls,
        descriptions,
        {op: definitions[key] for _, key, op, suffix in op_types if suffix == "Input"},
    )
    policies = "\n".join(
        f'"{op.name}": {{idempotent: {str(op.idempotent).lower()}, '
        f"readOnly: {str(op.read_only).lower()}}},"
        for op in sorted(ALL_OPERATIONS, key=lambda item: item.name)
    )
    client += (
        "\n// Read-only operations bypass the server replay cache.\n"
        "var operationPolicies = map[string]operationPolicy{\n" + policies + "\n}\n"
    )
    session_content = "\n".join(f"{json.dumps(name)}: true," for name in session_content_ops())
    client += (
        "\n// Session-content operations: the client refuses to send one on its own once the\n"
        "// session protection store reads anything but clean.\n"
        "var sessionContentOperations = map[string]bool{\n" + session_content + "\n}\n"
    )
    asked = "\n".join(
        f'"{name}": {{fields: []string{{{", ".join(json.dumps(f) for f in fields)}}}, '
        f"block: {json.dumps(block)}}},"
        for name, (fields, block) in past_time_ops().items()
    )
    client += (
        "\n// Operations whose answer carries the coverage block: the request fields that ask\n"
        "// for another time, and the answer field that holds the block.\n"
        "var pastTimeOperations = map[string]pastTimeOperation{\n" + asked + "\n}\n"
    )
    return "\n\n".join(parts) + "\n", client


def build_source() -> str:
    return build_sources()[0]


def _client_source(
    emitter: Emitter,
    decls: dict[str, str],
    descriptions: dict[str, str],
    inputs: dict[str, dict[str, Any]],
) -> str:
    parts = [
        "// Code generated by scripts/codegen/sdk_go_gen.py; DO NOT EDIT.\n\npackage loom",
        'import (\n"context"\n\n"github.com/ClickHouse/loom/sdk/go/wire"\n)',
    ]
    for name in sorted(decls):
        alias = _ROOT_NAMES.get(name, name)
        doc = descriptions.get(name, f"{alias} is a model used by Loom operations.")
        parts.append(f"// {doc}\ntype {alias} = wire.{name}")

    def group_name(group: str) -> str:
        return _GROUP_NAMES.get(group, _name(group))

    groups = sorted({group_name(op.split(".", 1)[0]) for op in inputs})
    fields = "\n".join(f"{group} {group}Service" for group in groups)
    parts.append(
        "// Client calls Loom operations as one org, namespace and agent.\n"
        "// Construct it with New. It is safe for concurrent use.\n"
        f"type Client struct {{\n{fields}\n\n*clientTransport\n}}"
    )
    initializers = "\n".join(
        f"c.{group} = {group}Service{{client: c.clientTransport}}" for group in groups
    )
    parts.append(f"func (c *Client) initServices() {{\n{initializers}\n}}")
    for group in groups:
        parts.append(
            f"// {group}Service provides the operations on Client.{group}.\n"
            f"type {group}Service struct {{ client *clientTransport }}"
        )

    methods = set()
    # The reads whose agent defaults to every agent's rows: their methods send "*" there.
    every_agent = frozenset(every_agent_ops())
    for op, schema in inputs.items():
        group, rest = op.split(".", 1)
        service, method = group_name(group), _name(rest)
        if (service, method) in methods:
            raise ValueError(f"duplicate Go method {service}.{method} for {op}")
        methods.add((service, method))
        parts.extend(_client_methods(emitter, op, service, method, schema, op in every_agent))
    return "\n\n".join(parts) + "\n"


def _client_methods(
    emitter: Emitter,
    op: str,
    service: str,
    method: str,
    schema: dict[str, Any],
    every_agent: bool,
) -> list[str]:
    input_type, output_type = f"{_name(op)}Input", f"{_name(op)}Output"
    properties = schema.get("properties", {})
    required = set(schema.get("required", ()))
    defaults = _IDENTITY_FIELDS - _NO_IDENTITY_DEFAULTS.get(op, set())
    business = required - defaults
    positional = _POSITIONAL_DEFAULTS.get(op)
    if positional is None and len(business) == 1:
        (candidate,) = business
        if emitter.render(properties[candidate]) in _GO_SCALARS:
            positional = candidate

    def assign(field: str, value: str) -> str:
        model = properties[field]
        typ = emitter.render(model)
        if typ not in _GO_SCALARS:
            raise ValueError(f"{op}.{field} must be a non-nullable Go scalar")
        return f"in.{_name(field)} = {'Ptr(' + value + ')' if field not in required else value}"

    methods = []
    body: list[str] = []
    doc = f"// {method} calls {op}."
    if (positional is not None or not business) and properties:
        option = "CodeReposOption" if op == "code.repos" else f"Option[{input_type}]"
        params = f"opts ...{option}"
        body.append("in := applyOptions(opts)")
        doc += "\n// Use WithInput to supply additional request fields."
        if positional is not None:
            param = _parameter_name(positional)
            params = f"{param} {emitter.render(properties[positional])}, {params}"
            if op in _POSITIONAL_DEFAULTS:
                # An empty argument leaves the option value or server default in place.
                if emitter.render(properties[positional]) != "string":
                    raise ValueError(f"{op}.{positional} must be a string")
                doc += f"\n// If {param} is empty, options or the server supply the value."
                body.append(f'if {param} != "" {{ {assign(positional, param)} }}')
            else:
                body.append(assign(positional, param))
    elif not business and emitter.render(schema) == "struct{}":
        params = ""
        body.append(f"var in {input_type}")
    else:
        params = f"in {input_type}"

    if op in _EXPLICIT_NAMESPACE_OPS:
        doc += "\n// The namespace must be named explicitly."
        body.append(
            f'if err := requireNamedNamespace("{op}", in.Namespace); err != nil {{\n'
            "responseCapture(ctx).store(nil)\nreturn nil, err\n}"
        )
    elif op in _POLICY_NAMESPACE_OPS:
        doc += '\n// Scope "namespace" requires the target namespace in the input.'
        body.append(
            f'if err := requirePolicyNamespace("{op}", in.Scope, in.Namespace); err != nil {{\n'
            "responseCapture(ctx).store(nil)\nreturn nil, err\n}"
        )
    elif op == "namespace.rollback":
        doc += "\n// Applying a rollback requires an explicit namespace."
        body.append(
            "if in.DryRun != nil && !*in.DryRun {\n"
            f'if err := requireNamedNamespace("{op}", in.Namespace); err != nil {{\n'
            "responseCapture(ctx).store(nil)\nreturn nil, err\n}\n}"
        )

    for field in sorted(defaults & properties.keys()):
        name = _name(field)
        typ = emitter.render(properties[field])
        default = f"s.client.identity.{name}"
        if field == "agent" and every_agent:
            # The bound agent would narrow a read of every agent's rows to its own.
            body.append(f'if in.{name} == nil {{ in.{name} = Ptr("*") }}')
        elif typ == "string":
            if field in required:
                body.append(f'if in.{name} == "" {{ in.{name} = {default} }}')
            else:
                body.append(
                    f'if in.{name} == nil && {default} != "" {{ in.{name} = Ptr({default}) }}'
                )
        elif typ == "*string" and field not in required:
            body.append(
                f'if len(in.{name}) == 0 && {default} != "" {{ in.{name} = Some({default}) }}'
            )
        # Some operations use one of these keys for a non-identity value.

    body.append(f'return callOperation[{output_type}](s.client, ctx, "{op}", in)')
    signature = f"func (s {service}Service) {method}(ctx context.Context"
    signature += f", {params}" if params else ""
    methods.append(f"{doc}\n{signature}) (*{output_type}, error) {{\n" + "\n".join(body) + "\n}")
    for field, helper in _OPTION_FIELDS.get(op, {}).items():
        typ = emitter.render(properties[field])
        methods.append(
            f"// {helper} sets {field} on {op}.\n"
            f"func {helper}(value {typ}) Option[{input_type}] {{\n"
            f"return func(in *{input_type}) {{ {assign(field, 'value')} }}\n}}"
        )
    return methods


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="exit 1 when an artifact is stale")
    parser.add_argument("--out", type=Path, help="write or check only the wire types at this path")
    args = parser.parse_args(argv)
    wire, client = build_sources()
    if args.out is not None:
        return GeneratedFile(args.out, COMMAND).sync(_format(wire), check=args.check)
    artifacts = [(TARGET, _format(wire)), (CLIENT_TARGET, _format(client))]
    return max(target.sync(text, check=args.check) for target, text in artifacts)


if __name__ == "__main__":
    sys.exit(main())
