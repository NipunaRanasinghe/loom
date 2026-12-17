"""`loom lookup` (the Python SDK's command): what each lookup sends, the one line a place
it prints, and its exit code.

The server is an `httpx.MockTransport` that records each body and answers what the
server's own builders make of an index row (`unit_from_symbol`, `outline_entry`, the
output models), so a field the server names otherwise fails here. These fail when a
line loses a definition's name, when a lookup asks for a block it does not print, when
an ambiguous name or an empty answer exits 0, and when a refusal exits 0.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_lookup

from server.cli.login import SDK_COMMANDS
from server.code.api.models_navigation import CodeOutlineOutput
from server.code.api.models_symbol import CodeCallersOutput, CodeEdgeWire, CodeSymbolOutput
from server.code.app.symbol.outline import outline_entry
from server.code.app.symbol.resolve import _parse_location
from server.code.domain.units import unit_from_symbol
from tests.unit.test_cli_curator import _wired

NS = "code-api"
# Index rows as the parser tier stores them: the signature is the parameter text alone.
PARSE = {
    "path": "src/parser.py",
    "qualified_name": "Parser::parse",
    "kind": "method",
    "start_line": 40,
    "end_line": 60,
    "tier": "treesitter",
    "signature": "(self, text)",
}
LEX = {**PARSE, "path": "src/lexer.py", "qualified_name": "Lexer::parse", "start_line": 7}
PARSER = {**PARSE, "qualified_name": "Parser", "kind": "class", "start_line": 10, "signature": ""}


def _symbols(*rows: dict[str, Any], **fields: Any) -> dict[str, Any]:
    units = [unit_from_symbol(r) for r in rows]
    return CodeSymbolOutput(definitions=units, **fields).model_dump(mode="json")


def _edge(path: str, line: int, caller: str, callee: str = "Parser::parse") -> CodeEdgeWire:
    return CodeEdgeWire(
        edge_kind="calls",
        from_symbol=caller,
        to_symbol=callee,
        from_symbol_id="a",
        to_symbol_id="b",
        path=path,
        line=line,
        tier="treesitter",
        confidence=1.0,
    )


def _edges(edges: list[CodeEdgeWire], seeds: list[str], **fields: Any) -> dict[str, Any]:
    return CodeCallersOutput(edges=edges, seed_symbols=seeds, **fields).model_dump(mode="json")


def _outline(path: str, rows: list[dict[str, Any]], **fields: Any) -> dict[str, Any]:
    entries = [outline_entry(r) for r in rows]
    counts = {"total": len(entries), "returned": len(entries), "elided": 0}
    return CodeOutlineOutput(path=path, entries=entries, **counts, **fields).model_dump(mode="json")


class _Server:
    """Answers every call with `reply` (a body, or a `(status, body)` pair) and records
    the op and body of each."""

    def __init__(self, reply: Any) -> None:
        self.reply = reply
        self.sent: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.sent.append((request.url.path.removeprefix("/v1/"), json.loads(request.content)))
        status, answer = self.reply if isinstance(self.reply, tuple) else (200, self.reply)
        return httpx.Response(status, json=answer)


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Callable[[Any], _Server]:
    def wire(reply: Any) -> _Server:
        return _wired(monkeypatch, tmp_path, _Server(reply))

    return wire


def _run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = cli.main(["lookup", *argv, "--org", "acme", "--namespace", NS])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def test_the_command_is_registered() -> None:
    assert ("lookup", cli_lookup) in cli.FAMILIES and "lookup" in cli.COMMANDS
    assert len(SDK_COMMANDS["lookup"]) <= 200


def test_def_prints_one_definition_a_line_and_asks_for_no_source(wired, capsys) -> None:
    server = wired(_symbols(PARSE))
    assert _run(capsys, "def", "parse") == (0, "src/parser.py:40  Parser::parse(self, text)\n", "")
    ((op, body),) = server.sent
    assert (op, body["org"], body["namespace"], body["name"]) == (
        "code.symbol",
        "acme",
        NS,
        "parse",
    )
    assert not any(body[k] for k in cli_lookup._PLACES_ONLY)


def test_def_of_an_ambiguous_name_prints_each_and_exits_3(wired, capsys) -> None:
    wired(_symbols(PARSE, LEX, ambiguous=True))
    code, out, _ = _run(capsys, "def", "parse")
    assert code == cli_lookup.AMBIGUOUS
    assert out.splitlines() == [
        "src/parser.py:40  Parser::parse(self, text)",
        "src/lexer.py:7  Lexer::parse(self, text)",
    ]


def test_def_of_a_name_the_index_lacks_exits_4(wired, capsys) -> None:
    wired(_symbols(candidates=[{"path": "README.md"}]))
    assert _run(capsys, "def", "nope") == (4, "", "no definition of that name in the index\n")
    assert _run(capsys, "def", "a.py:9") == (4, "", "no definition at that line in the index\n")


def test_def_of_a_name_a_dependency_defines_names_the_namespace(wired, capsys) -> None:
    # The server's text reaches the terminal with its control characters escaped.
    wired(_symbols(summary={"present": ["code-lib\x1b[2J", "code-core"]}, resolved_by="dependency"))
    lines = "no definition of that name in the index\ndefined in: code-lib\\x1b[2J, code-core\n"
    assert _run(capsys, "def", "nope") == (4, "", lines)


def test_callers_prints_one_call_site_a_line_and_asks_for_bound_calls(wired, capsys) -> None:
    edges = [_edge("src/main.py", 12, "main"), _edge("tests/test_parser.py", 30, "test_parse")]
    server = wired(_edges(edges, ["Parser::parse"], truncated=True))
    code, out, err = _run(capsys, "callers", "Parser::parse")
    assert code == 0
    assert out.splitlines() == ["src/main.py:12  main", "tests/test_parser.py:30  test_parse"]
    assert err == "the list was cut short: more callers are recorded\n"
    ((op, body),) = server.sent
    assert (op, body["name"]) == ("code.callers", "Parser::parse")
    assert (body["edge_kinds"], body["include_ambiguous"]) == (["calls"], False)


def test_callers_of_a_few_definitions_names_the_one_each_line_calls_and_exits_3(
    wired, capsys
) -> None:
    edges = [_edge("src/main.py", 12, "main"), _edge("src/repl.py", 3, "loop", "Lexer::parse")]
    wired(_edges(edges, ["Parser::parse", "Lexer::parse"]))
    code, out, err = _run(capsys, "callers", "parse")
    assert code == cli_lookup.AMBIGUOUS
    assert out.splitlines() == [
        "src/main.py:12  main  -> Parser::parse",
        "src/repl.py:3  loop  -> Lexer::parse",
    ]
    assert err.splitlines() == ["ambiguous: the callers of", "  Parser::parse", "  Lexer::parse"]


def test_callers_of_a_registered_name_is_one_answer(wired, capsys) -> None:
    seeds = ["AggSum::add", "AggSum::merge"]
    wired(_edges([_edge("src/run.cpp", 5, "run", seeds[0])], seeds, resolved_by="registration"))
    assert _run(capsys, "callers", "sum") == (0, "src/run.cpp:5  run  -> AggSum::add\n", "")


def test_callers_of_a_name_too_many_hold_names_the_choices_and_exits_3(wired, capsys) -> None:
    wired(_edges([], [], ambiguous=True, candidates=["A::parse", "B::parse"], note="pass id"))
    code, out, err = _run(capsys, "callers", "parse")
    assert (code, out) == (3, "")
    # The refusal's note names a field the command has no flag for, and is left out.
    assert err.splitlines() == [
        "ambiguous: name one of (at most 20 are listed)",
        "  A::parse",
        "  B::parse",
    ]


def test_callers_of_a_path_and_line_is_one_answer(wired, capsys) -> None:
    # A line inside a nested function seeds the inner definition and the one around it.
    seeds = ["Parser::parse::inner", "Parser::parse"]
    wired(_edges([_edge("src/main.py", 12, "main")], seeds))
    line = "src/main.py:12  main  -> Parser::parse\n"
    assert _run(capsys, "callers", "src/parser.py:44") == (0, line, "")


def test_a_name_with_a_colon_and_digits_is_no_path_and_line(wired, capsys) -> None:
    wired(_edges([_edge("src/main.py", 12, "main")], ["Parser::parse", "Lexer::parse"]))
    assert _run(capsys, "callers", "parse:12")[0] == cli_lookup.AMBIGUOUS


def test_a_signature_that_is_no_parameter_text_follows_the_name_after_a_space(
    wired, capsys
) -> None:
    query = {**PARSE, "qualified_name": "q1", "kind": "statement", "signature": "SELECT 1"}
    wired(_outline("schema.sql", [query]))
    assert _run(capsys, "outline", "schema.sql")[1] == "schema.sql:40  statement  q1 SELECT 1\n"


def test_an_outline_leaves_out_a_signature_that_restates_kind_and_name(wired, capsys) -> None:
    # A SQL object's signature is its kind and its name as written: quoted, or under a
    # database the file names with a macro.
    named = {
        "mod::db.events": "table db.events",
        "mod::Users": 'table "Users"',
        "mod::t": "table {CLICKHOUSE_DATABASE:Identifier}.t",
    }
    rows = [
        {**PARSE, "qualified_name": name, "kind": "table", "signature": signature}
        for name, signature in named.items()
    ]
    wired(_outline("schema.sql", rows))
    out = _run(capsys, "outline", "schema.sql")[1]
    assert out.splitlines() == [f"schema.sql:40  table  {name}" for name in named]


def test_callers_names_a_definition_that_is_not_the_one_asked_for(wired, capsys) -> None:
    # A base declaration an override stands for, then a member of a class. The walk's
    # note names wire fields and is left out: the line's `-> definition` says the same.
    edges = [_edge("src/main.py", 12, "main", "Base::run"), _edge("src/b.py", 3, "go", "Sub::run")]
    server = wired(_edges(edges, ["Sub::run"], note="callers of the base are included"))
    lines = "src/main.py:12  main  -> Base::run\nsrc/b.py:3  go\n"
    assert _run(capsys, "callers", "Sub::run") == (0, lines, "")
    member = _edge("src/main.py", 7, "main", "Sub::run")
    server.reply = _edges([member], ["Sub"], note="tagged via: member")
    assert _run(capsys, "callers", "Sub") == (0, "src/main.py:7  main  -> Sub::run\n", "")


def test_a_class_and_its_own_constructor_are_one_name(wired, capsys) -> None:
    seeds = ["DB::Widget", "DB::Widget::Widget"]
    server = wired(_edges([_edge("src/w.cpp", 11, "DB::use", seeds[1])], seeds))
    line = "src/w.cpp:11  DB::use  -> DB::Widget::Widget\n"
    assert _run(capsys, "callers", "Widget") == (0, line, "")
    rows = [{**PARSER, "qualified_name": name} for name in seeds]
    server.reply = _symbols(*rows, ambiguous=True)
    assert _run(capsys, "def", "Widget")[0] == 0
    # A name joined with a dot is a second name: a table under a database of its name.
    dotted = ["mod::test", "mod::test.test"]
    server.reply = _edges([_edge("a.sql", 11, "mod::v", dotted[1])], dotted)
    assert _run(capsys, "callers", "test")[0] == cli_lookup.AMBIGUOUS
    server.reply = _symbols(*({**PARSER, "qualified_name": n} for n in dotted), ambiguous=True)
    assert _run(capsys, "def", "test")[0] == cli_lookup.AMBIGUOUS
    # A class beside another class's constructor is still two names.
    other = ["DB::Gadget", "DB::Widget::Widget"]
    server.reply = _edges([_edge("src/w.cpp", 11, "DB::use", other[1])], other)
    code, _, err = _run(capsys, "callers", "x")
    assert code == cli_lookup.AMBIGUOUS
    assert err.splitlines() == ["ambiguous: the callers of", *(f"  {name}" for name in other)]
    # Two classes with their constructors are named once each.
    both = ["A::W", "A::W::W", "B::W", "B::W::W"]
    server.reply = _edges([_edge("src/w.cpp", 11, "DB::use", both[1])], both)
    assert _run(capsys, "callers", "W")[2].splitlines()[1:] == ["  A::W", "  B::W"]


def test_def_of_a_registered_name_is_one_answer(wired, capsys) -> None:
    rows = [{**PARSE, "qualified_name": f"DB::SumMap::{m}"} for m in ("create", "execute")]
    wired(_symbols(*rows, ambiguous=True, resolved_by="registration"))
    assert _run(capsys, "def", "sumMap")[0] == 0


def test_def_of_two_names_the_server_calls_one_answer_exits_0(wired, capsys) -> None:
    # A `path:line` inside a nested function answers that function and the one around it.
    wired(_symbols(PARSE, {**PARSE, "qualified_name": "Parser::parse::inner"}))
    assert _run(capsys, "def", "src/parser.py:44")[0] == 0


def test_def_of_overloads_of_one_name_is_one_answer(wired, capsys) -> None:
    wired(_symbols(PARSE, {**PARSE, "start_line": 70, "signature": "(self)"}, ambiguous=True))
    code, out, _ = _run(capsys, "def", "Parser::parse")
    assert code == 0
    assert out.splitlines() == [
        "src/parser.py:40  Parser::parse(self, text)",
        "src/parser.py:70  Parser::parse(self)",
    ]


def test_callers_says_why_the_lines_are_a_floor(wired, capsys) -> None:
    # The walk's note is not printed; its caveats are worded from the answer's fields.
    floor = {"unresolved_calls": 2, "ambiguous_calls": 1, "note": "3 call site(s) were declined"}
    causes = ["unresolved_calls", "scip_stale_files", "ctor_edges_absent"]
    server = wired(_edges([_edge("src/main.py", 12, "main")], ["Parser::parse"], **floor))
    code, out, err = _run(capsys, "callers", "Parser::parse")
    assert (code, out) == (0, "src/main.py:12  main\n")
    assert err == "call sites that name it and were left unbound: 3. Search the name too\n"
    server.reply = _edges([], ["DB::Widget", "DB::Widget::Widget"], causes=causes)
    code, out, err = _run(capsys, "callers", "Widget")
    assert (code, out) == (4, "")
    assert err.splitlines() == [
        "files changed since their calls were read: a caller in them may be missing or stale "
        "(see --json)",
        "calls of a constructor through a factory may be missing: search the class name too",
        "no caller recorded in the index",
    ]


def test_several_definitions_with_no_recorded_caller_exit_4(wired, capsys) -> None:
    wired(_edges([], ["Parser::parse", "Lexer::parse"]))
    code, out, err = _run(capsys, "callers", "parse")
    assert (code, out) == (4, "") and err.endswith("no caller recorded in the index\n")


@pytest.mark.parametrize(
    "target",
    [
        "src/a.py:3",
        "Foo:12",
        "a/b.c:x",
        "pages/[id]/index.ts:9",
        "@scope/x.js:1",
        "x.py:1:2",
        "",
        " src\\a.py:3 ",
        "././src/a.py:3",
        "/src/a.py:3",
        "./.py:3",
        "ns::f",
    ],
)
def test_a_path_and_line_is_what_the_server_reads_as_one(target: str) -> None:
    assert cli_lookup._at_line(target) == bool(_parse_location(target))


def test_a_path_with_backslashes_is_a_path_and_line(wired, capsys) -> None:
    wired(_edges([_edge("src/main.py", 12, "main")], ["Parser::parse::inner", "Parser::parse"]))
    assert _run(capsys, "callers", " src\\parser.py:44")[0] == 0


def test_callers_with_none_recorded_exits_4(wired, capsys) -> None:
    wired(_edges([], ["Parser::parse"]))
    assert _run(capsys, "callers", "Parser::parse") == (4, "", "no caller recorded in the index\n")


def test_callers_of_a_name_the_index_lacks_exits_4_with_the_refusal(wired, capsys) -> None:
    refusal = {"code": "RESOURCE_NOT_FOUND", "message": "symbol not found: nope"}
    wired((404, {"detail": refusal}))
    code, out, err = _run(capsys, "callers", "nope")
    assert (code, out) == (4, "")
    assert err == "loom lookup: [RESOURCE_NOT_FOUND] symbol not found: nope\n"
    # With --json too: the refusal is no answer to print.
    assert _run(capsys, "callers", "nope", "--json") == (4, "", err)


@pytest.mark.parametrize(
    ("lookup", "answer"),
    [
        ("callers", {"detail": {"code": "UNKNOWN_BRANCH", "message": "no such branch"}}),
        ("callers", {"detail": "Not Found"}),
        ("def", {"detail": {"code": "RESOURCE_NOT_FOUND", "message": "no such thing"}}),
        ("outline", {"detail": {"code": "UNKNOWN_BRANCH", "message": "no such branch"}}),
    ],
)
def test_any_other_404_is_a_refusal_and_exits_1(wired, capsys, lookup, answer) -> None:
    wired((404, answer))
    code, out, err = _run(capsys, lookup, "parse")
    assert (code, out) == (1, "") and err.startswith("loom lookup: ")


def test_outline_prints_one_declaration_a_line_with_its_name(wired, capsys) -> None:
    server = wired(_outline("src/parser.py", [PARSER, PARSE]))
    code, out, err = _run(capsys, "outline", "./src/parser.py")
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "src/parser.py:10  class  Parser",
        "src/parser.py:40  method  Parser::parse(self, text)",
    ]
    ((op, body),) = server.sent
    assert (op, body["path"]) == ("code.outline", "./src/parser.py")


def test_an_empty_outline_says_why_and_exits_4(wired, capsys) -> None:
    server = wired(_outline("x.py", [], indexed=False, verdict="not_covered"))
    assert _run(capsys, "outline", "x.py") == (4, "", "the index does not hold that file\n")
    server.reply = _outline("x.md", [], verdict="no_indexed_paths")
    line = "the index lists none of those declarations for that path\n"
    assert _run(capsys, "outline", "x.md") == (4, "", line)
    server.reply = _outline("x.py", [], verdict="no_match")
    line = "the index could not read that file's declarations\n"
    assert _run(capsys, "outline", "x.py") == (4, "", line)
    # A reference fixture answers its head and no verdict.
    server.reply = _outline("x.json", [], head="1\n")
    assert _run(capsys, "outline", "x.json") == (4, "", "the outline is empty\n")


def test_json_prints_the_answer_and_keeps_the_exit_code(wired, capsys) -> None:
    answer = _symbols(PARSE, LEX, ambiguous=True)
    wired(answer)
    code, out, err = _run(capsys, "def", "parse", "--json")
    assert (code, json.loads(out), err) == (3, answer, "")


def test_a_refusal_exits_1(wired, capsys) -> None:
    wired((403, {"detail": {"code": "AUTH_INSUFFICIENT", "message": "no role on the namespace"}}))
    code, out, err = _run(capsys, "def", "parse")
    assert (code, out) == (1, "") and err.startswith("loom lookup: ")


def test_no_session_and_no_org_exits_2(monkeypatch, tmp_path, capsys) -> None:
    _wired(monkeypatch, tmp_path, _Server({}))
    monkeypatch.delenv("LOOM_API_KEY")
    code = cli.main(["lookup", "def", "parse"])
    printed = capsys.readouterr()
    assert (code, printed.out) == (2, "") and "not signed in" in printed.err
