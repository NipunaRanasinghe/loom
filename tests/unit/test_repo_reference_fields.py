"""Where a repository reference is read by the one rule (`without_user_info`): every op
input field that takes one declares the wire type, so what the op stores, matches,
answers and quotes holds no user info of a URL; a bound the field declares is checked
on the value as sent; a reference over the type's cap is refused unread; one that is
not read as a URL and may hold user info is refused with a text that holds no part of
it; and every option of a command the server package adds to the `loom` program that
takes one declares how it is read."""

from __future__ import annotations

import dataclasses
import time
from collections.abc import Iterator
from pathlib import Path
from types import NoneType, UnionType
from typing import Annotated, Any, Union, get_args, get_origin

import annotated_types
import pytest
from loom import _checkout
from loom import cli as sdk_cli
from pydantic import BaseModel, TypeAdapter, ValidationError
from pydantic.fields import FieldInfo

import server.transport.mcp_call as mcp_call
from server.cli import decisions as cli_decisions
from server.code.api.models_history import CodeWhyOutput
from server.code.api.models_repos import CodeReposInput
from server.code.domain.index import remote
from server.code.domain.index.remote import REFERENCE_CHARS_MAX, without_user_info
from server.identity.api.models_skills import SkillSaveInput
from server.operations.registry import ALL_OPERATIONS, OPERATIONS_BY_NAME
from tests.unit.code_fixtures import assert_linear
from tests.unit.nesting_transports import IDENT, wire
from tests.unit.test_checkout import TYPED, _repository_options
from tests.unit.test_cli_surface_snapshot import _build_parser

PLAIN = "https://ci:made-up@git.example/acme/api.git"
READ = "https://git.example/acme/api.git"
# What the type answers for a value that is not read as a URL and may hold user info.
REFUSAL = (
    "a repository reference that may hold user info is written as a URL that starts with its "
    "scheme, such as ssh://login@host/path"
)
# Values the type refuses: none starts with a URL scheme, each holds an `@`, and after
# any remote-helper prefix each holds `://`, or a `:` followed by an `@` with no `/`, `\`
# or `:` between them.
REFUSED = [
    '"https://ci:made-up@git.example/acme/api"',
    "'https://ci:made-up@git.example/acme/api'",
    "<https://ci:made-up@git.example/acme/api>",
    "git clone https://ci:made-up@git.example/acme/api",
    "url=https://ci:made-up@git.example/acme/api",
    # A user and no password: a `/` stands between the only `:` and the `@`, so `://` alone
    # refuses these.
    '"https://made-up@git.example/acme/api"',
    "git clone https://made-up@git.example/acme/api",
    "https:/ci:made-up@git.example/acme/api",
    "//ci:made-up@git.example/acme/api",
    "https:\\\\ci:made-up@git.example/acme/api",
    "ci:made-up@git.example/acme/api",
    "ci:made-up@git.example:acme/api.git",
    "helper::ci:made-up@git.example/acme/api",
    # An `@` in the first part of a path after a `:`: written as a URL, it is read.
    "git.example:api@v2",
    "git@git.example:api@v2",
    "C:ci@work",
]
# Values with an `@`, or without a scheme, that the type reads as the rule does.
KEPT = [
    "git@git.example:acme/api.git",
    "git@git.example:2222/acme/api.git",
    "first.last@corp.example@git.example:acme/api.git",
    # A `/` stands between the `:` and the `@`: the `@` is in a later part of the path.
    "git@git.example:acme/api@v2",
    "git.example:2222/acme/api@v2",
    "C:/Users/ci@work/repo",
    "ext::ssh git@git.example %S /acme/api.git",
    "helper::git@git.example:acme/api.git",
    # Two remote-helper prefixes: the value after both is searched.
    "a::b::git@git.example:acme/api.git",
    "/srv/git/team@corp/api.git",
    "C:\\Users\\ci@work\\repo",
    "acme/api",
    '"https://git.example/acme/api"',
    "ssh://git@git.example/api@v2",
    PLAIN,
]
# The names a field that takes a repository reference goes by; one ending in `_repo` too.
_NAMES = {"repo", "repos", "repo_name", "document_repo", "repository", "remote", "git_remote"}

# The fields read by the rule. A new op field that takes a repository reference is
# declared with the wire type (`RepoReference` and its spellings) and added here.
TYPED_FIELDS = {
    "CheckTextIn.repo",
    "CodeCatchUpInput.repo",
    "CodeDraftDocInput.repo",
    "CodeDraftTargetsInput.repo",
    "CodeReposInput.repo",
    "CodeReposInput.repos",
    "CodeWhyInput.repo",
    "CollectionDocumentRulesSetInput.document_repo",
    "DecisionPrBlockInput.repo",
    "InstructionsPlanInput.repo",
    "InstructionsSyncInput.repo",
    "InstructionsSyncInput.repo_name",
    "KnowledgeCoveringInput.repo",
    "KnowledgeListInput.repo",
    "KnowledgeSourceAddInput.repo",
    "KnowledgeSourceUpdateInput.repo",
    "NamespaceRegisterInput.document_repo",
    "RunActiveInput.repos",
    "RunBeginInput.repo",
    "RunIntentInput.repo",
    "RunProgressInput.repo",
    "SessionBriefListInput.repo",
    "SessionBriefSaveInput.repo",
    "SkillSource.repo",
}
# The two that declare no bound of their own: the type's cap is the one they meet.
UNBOUNDED = {"CodeReposInput.repos", "SkillSource.repo"}
# A field with one of these names that is not read by the rule, and why.
_REGISTERS = "registers a remote: `parse_remote` refuses a URL with credentials and quotes none"
_ALLOWLISTED = "an allowlisted Org/repo, refused by pattern with its position"
EXCEPTIONS = {
    "CodeRepoAddInput.repo": _REGISTERS,
    "CodeRepoRemoteBranchesInput.repo": _REGISTERS,
    "TrackerSourceNamespaceSpec.repos": _ALLOWLISTED,
    "TrackerSourceInspectInput.repos": _ALLOWLISTED,
    "ConversationSearchInput.repo": (
        "a repository id, compared with the id a turn was stamped with: neither stored nor answered"
    ),
}
# An option of a command the server package adds that is not read by the rule, and why.
_TRACKER = "an allowlisted owner/name, refused without its value"
UNTYPED_OPTIONS = {
    "tracker-feed configure": _TRACKER,
    "tracker-feed sync": _TRACKER,
    "tracker-feed documents": _TRACKER,
}


def _models(annotation: Any) -> Iterator[type[BaseModel]]:
    """The models an annotation holds, through `Annotated`, unions and collections."""
    origin = get_origin(annotation)
    if origin is Annotated:
        yield from _models(get_args(annotation)[0])
    elif origin in (Union, UnionType, list, tuple, set, frozenset, dict):
        for arg in get_args(annotation):
            if arg is not NoneType and arg is not Ellipsis:
                yield from _models(arg)
    elif isinstance(annotation, type) and issubclass(annotation, BaseModel):
        yield annotation


def _reference_fields() -> dict[str, Any]:
    """`Model.field` to its annotation with its metadata, for every field of an op's
    input (nested models and list items included) whose name says it takes a
    repository reference: one of `_NAMES`, or one ending in `_repo`. A field that takes
    one under another name is not seen here. The metadata carries a scalar field's
    validator, which the bare annotation has lost."""
    seen: set[type[BaseModel]] = set()
    found: dict[str, Any] = {}

    def walk(model: type[BaseModel]) -> None:
        if model in seen:
            return
        seen.add(model)
        for name, info in model.model_fields.items():
            if name in _NAMES or name.endswith("_repo"):
                found[f"{model.__name__}.{name}"] = (
                    Annotated[info.annotation, *info.metadata] if info.metadata else info.annotation
                )
            for nested in _models(info.annotation):
                walk(nested)

    for op in ALL_OPERATIONS:
        walk(op.input_model)
    return found


FIELDS = _reference_fields()


def _item(annotation: Any) -> Any:
    """The annotation of one reference: a list field's item, else the field's own."""
    bare = get_args(annotation)[0] if get_origin(annotation) is Annotated else annotation
    return get_args(bare)[0] if get_origin(bare) is list else annotation


def _bounds(annotation: Any) -> tuple[int, int | None]:
    """(min_length, max_length) one reference of the field declares; None for no maximum."""
    item = _item(annotation)
    declared = list(get_args(item)[1:]) if get_origin(item) is Annotated else []
    declared += [m for d in declared if isinstance(d, FieldInfo) for m in d.metadata]
    low = [m.min_length for m in declared if isinstance(m, annotated_types.MinLen)]
    high = [m.max_length for m in declared if isinstance(m, annotated_types.MaxLen)]
    return (low[0] if low else 0), (high[0] if high else None)


def _validate(annotation: Any, value: str) -> Any:
    """`value` as the field reads it; a list field takes it as its one item."""
    is_list = _item(annotation) is not annotation
    read = TypeAdapter(annotation).validate_python([value] if is_list else value)
    return read[0] if is_list else read


def test_every_op_field_that_takes_a_repository_reference_reads_it_by_the_one_rule() -> None:
    """Fails when an op input field named `repo`, `repos`, `repo_name`, `document_repo`,
    `repository`, `remote`, `git_remote` or `*_repo` reads a URL with its user info and
    is not listed in EXCEPTIONS with its reason, when the fields read by the rule are
    not the ones listed in TYPED_FIELDS, or when a listed exception no longer exists."""
    read = {name: _validate(annotation, PLAIN) for name, annotation in FIELDS.items()}
    unread = sorted(name for name, value in read.items() if value != READ)
    assert unread == sorted(EXCEPTIONS)
    assert set(FIELDS) - set(EXCEPTIONS) == TYPED_FIELDS


@pytest.mark.parametrize("name", sorted(TYPED_FIELDS))
def test_a_field_reads_every_form_of_the_table(name: str) -> None:
    """Fails when a typed field reads a form of the table otherwise than the rule does.
    A row the field's own bound refuses (the empty value where one character is the
    minimum) is left out."""
    annotation = FIELDS[name]
    low, high = _bounds(annotation)
    rows = [(typed, read) for typed, read in TYPED if low <= len(typed) <= (high or len(typed))]
    assert len(rows) >= len(TYPED) - 1
    assert [_validate(annotation, typed) for typed, _ in rows] == [read for _, read in rows]


@pytest.mark.parametrize("name", sorted(TYPED_FIELDS))
def test_every_typed_field_refuses_a_value_that_is_not_a_url_and_may_hold_user_info(
    name: str,
) -> None:
    """Fails when a typed field takes a value that does not start with a URL scheme and
    holds an `@` with `://`, or after a `:` with no `/`, `\\` or `:` between them, when
    the refusal is not the one text, or when the refusal as the transport writes it holds
    a part of the value."""
    annotation = FIELDS[name]
    for value in REFUSED:
        with pytest.raises(ValidationError) as refused:
            _validate(annotation, value)
        (error,) = refused.value.errors(include_input=False)
        assert (error["type"], error["msg"]) == ("value_error", f"Value error, {REFUSAL}")
        written = str(refused.value.errors(include_input=False))
        written += refused.value.json(include_input=False)
        assert "made-up" not in written and "git.example" not in written


@pytest.mark.parametrize("name", sorted(TYPED_FIELDS))
def test_every_typed_field_keeps_a_value_the_rule_reads(name: str) -> None:
    """Fails when a typed field refuses a `login@host:path`, a path after a `:` whose
    `@` stands after a `/`, an address after one remote-helper prefix or two, a local
    path with an `@`, a value without an `@` or a URL that starts with its scheme, or
    reads one otherwise than the rule does."""
    annotation = FIELDS[name]
    assert [_validate(annotation, value) for value in KEPT] == [
        without_user_info(value) for value in KEPT
    ]
    assert _validate(annotation, PLAIN) == READ


@pytest.mark.parametrize("name", sorted(TYPED_FIELDS - UNBOUNDED))
def test_a_declared_bound_is_checked_on_the_value_as_sent(name: str) -> None:
    """Fails when a URL one character over the bound its field declares is accepted
    because the value read is within it, when the refusal is of another type than a
    string over its bound, or when the refusal as the transport writes it holds a part
    of the value."""
    annotation = FIELDS[name]
    _, high = _bounds(annotation)
    assert high is not None
    head, tail = "https://ci:", "@git.example/acme/api.git"
    url = head + "made-up" * high
    url = url[: high + 1 - len(tail)] + tail
    assert len(url) == high + 1 and len(without_user_info(url)) <= high
    with pytest.raises(ValidationError) as refused:
        _validate(annotation, url)
    assert [e["type"] for e in refused.value.errors()] == ["string_too_long"]
    written = refused.value.json(include_input=False)
    assert f"at most {high} characters" in written
    assert "made-up" not in written and "git.example" not in written


def test_the_two_fields_without_a_bound_are_the_ones_that_declare_none() -> None:
    """Fails when a field listed as declaring no bound declares one, which the bound
    case above would then not hold."""
    assert {name for name in TYPED_FIELDS if _bounds(FIELDS[name])[1] is None} == UNBOUNDED


def test_a_reference_over_the_cap_is_refused_before_it_is_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a `source.repo` of `skill.save` or a `repos` entry of `code.repos`
    over the cap reaches the rule, is accepted, or is refused with a text that holds a
    part of the value; a reference of exactly the cap is read."""
    calls: list[int] = []

    def counted(value: str) -> str:
        calls.append(len(value))
        return without_user_info(value)

    monkeypatch.setattr(remote, "without_user_info", counted)
    over = "https://ci:" + "made-up" * REFERENCE_CHARS_MAX
    over = over[: REFERENCE_CHARS_MAX + 1 - len("@git.example/a/b")] + "@git.example/a/b"
    assert len(over) == REFERENCE_CHARS_MAX + 1
    sends = [
        (SkillSaveInput, {"org": "o", "namespace": "n", "files": [], "source": {"repo": over}}),
        (CodeReposInput, {"repos": [over]}),
    ]
    for model, body in sends:
        with pytest.raises(ValidationError) as refused:
            model.model_validate(body)
        (error,) = refused.value.errors()
        assert error["type"] == "value_error"
        written = refused.value.json(include_input=False)
        assert f"a repository reference is at most {REFERENCE_CHARS_MAX} characters" in written
        assert "made-up" not in written and "git.example" not in written
    assert calls == []
    at_cap = over.replace("made-up", "made-u", 1)
    assert len(at_cap) == REFERENCE_CHARS_MAX
    assert CodeReposInput.model_validate({"repos": [at_cap]}).repos == ["https://git.example/a/b"]
    assert calls == [REFERENCE_CHARS_MAX]


def test_a_refused_value_is_read_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a value the type refuses is read by the rule more than once, or when a
    value over the cap that the type would also refuse reaches the rule or is refused
    with another text than the cap's."""
    calls: list[int] = []

    def counted(value: str) -> str:
        calls.append(len(value))
        return without_user_info(value)

    monkeypatch.setattr(remote, "without_user_info", counted)
    value = "ci:made-up@git.example/acme/api"
    sends = [
        (SkillSaveInput, {"org": "o", "namespace": "n", "files": [], "source": {"repo": value}}),
        (CodeReposInput, {"repos": [value]}),
    ]
    for model, body in sends:
        with pytest.raises(ValidationError) as refused:
            model.model_validate(body)
        assert [e["msg"] for e in refused.value.errors()] == [f"Value error, {REFUSAL}"]
    assert calls == [len(value)] * len(sends)
    over = "ci:" + "made-up" * REFERENCE_CHARS_MAX
    over = over[: REFERENCE_CHARS_MAX + 1 - len("@git.example/a/b")] + "@git.example/a/b"
    assert len(over) == REFERENCE_CHARS_MAX + 1
    with pytest.raises(ValidationError) as refused:
        CodeReposInput.model_validate({"repos": [over]})
    written = refused.value.json(include_input=False)
    assert f"a repository reference is at most {REFERENCE_CHARS_MAX} characters" in written
    assert REFUSAL not in written and "made-up" not in written
    assert calls == [len(value)] * len(sends)


def test_the_refusal_is_decided_in_one_pass() -> None:
    """Fails when deciding the refusal costs more than one pass over the value read: a
    search that reads on past a `:` to the end of the value costs its length once for
    each `:`. The larger value is long enough that such a search costs several times
    the floor."""

    def cost(size: int) -> float:
        value = "@" + ":b" * (size // 2) + ":"
        started = time.process_time()
        assert remote._may_hold_user_info(value) is False
        return time.process_time() - started

    assert_linear(cost, 100_000, 400_000, floor=0.1)


@pytest.mark.parametrize("loom_op", [False, True], ids=["listed-tool", "wrapper-tool"])
def test_a_refused_reference_over_http_and_mcp_holds_no_part_of_the_value(
    monkeypatch: pytest.MonkeyPatch, loom_op: bool
) -> None:
    """Fails when `code.why` with a `repo` the type refuses reaches its handler over
    HTTP or MCP, when the HTTP 422 is not the one `value_error` of the field, when the
    MCP answer of a whole call, of a call that leaves out a required argument or of a
    call with a misspelled key lacks the field's line or holds an `example`, or when a
    request ledger row of any of those calls holds a part of the value."""
    ran: list[str] = []

    async def _handler(inp: Any) -> CodeWhyOutput:
        ran.append(inp.repo)
        return CodeWhyOutput()

    async def _defaults(auth: Any, client_name: str | None = None) -> dict[str, str]:
        return dict(IDENT)

    rows: list[Any] = []
    op = dataclasses.replace(OPERATIONS_BY_NAME["code.why"], handler=_handler)
    transports = wire(monkeypatch, [op], rows)
    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    value = "ci:made-up@git.example/acme/api"
    whole = {"repo": value, "path": "src/a.py", "start_line": 1, "end_line": 2}

    response = transports.post(op, {**IDENT, **whole})
    assert response.status_code == 422
    detail = response.json()["detail"]
    assert detail["code"] == "VALIDATION_FAILED"
    assert detail["errors"] == [
        {
            "type": "value_error",
            "loc": ["repo"],
            "msg": f"Value error, {REFUSAL}",
            "ctx": {"error": REFUSAL},
        }
    ]
    assert "made-up" not in response.text and "git.example" not in response.text

    without_end = {k: v for k, v in whole.items() if k != "end_line"}
    misspelled = {**without_end, "end_lines": 2}
    for arguments in (whole, without_end, misspelled):
        answered = transports.frames(op, arguments, batch=False, loom_op=loom_op)
        assert answered.status_code == 200
        result = answered.json()["result"]
        assert result["isError"] is True
        text = result["content"][0]["text"]
        assert f"repo: {REFUSAL} [value_error]" in text.splitlines()
        assert "example" not in result.get("structuredContent", {})
        assert "example:" not in text
        assert "made-up" not in answered.text and "git.example" not in answered.text
    assert ran == []
    assert len(rows) == 4
    assert "made-up" not in repr(rows) and "git.example" not in repr(rows)


def test_every_server_command_option_that_takes_a_repository_reference_declares_how_it_is_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when an option named `--repo`, or whose name ends in `-repo`, of a command
    the server package adds to the `loom` program is neither declared with the function
    of server/cli/decisions.py that reads a reference as an op does and refuses what the
    wire type refuses as its `type` nor listed in UNTYPED_OPTIONS with its reason, or
    when an option of a command the SDK package serves is not read by the SDK's rule.
    The SDK's own commands are held by tests/unit/test_checkout.py."""
    sdk = {command for command, _ in _repository_options(sdk_cli.build_parser())}
    options = list(_repository_options(_build_parser(monkeypatch, tmp_path)))
    assert sdk <= {command for command, _ in options}
    read = _checkout.without_user_info
    assert [c for c, o in options if c in sdk and o.type is not read] == []
    added = sorted(((c, o.type) for c, o in options if c not in sdk), key=lambda pair: pair[0])
    expected = [
        ("decisions extract", cli_decisions._repo_reference),
        *((c, None) for c in UNTYPED_OPTIONS),
    ]
    assert added == sorted(expected, key=lambda pair: pair[0])
