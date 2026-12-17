"""`loom lookup`: where a name is defined, what calls it and what a file declares, read
from the code index and printed one `path:line` a line.

  loom lookup def parse_args --namespace code-api
  loom lookup callers Parser.parse_args --namespace code-api
  loom lookup outline src/cli/parser.py --namespace code-api

`def NAME` asks `code.symbol` for the definitions of NAME, at most 10 and without their
source, and prints each as `path:line  name(parameters)`. `callers NAME` asks
`code.callers` for the calls one hop away and prints each call site as
`path:line  caller`, followed by `-> definition` where the call binds to another
definition than the one named (the base declaration an override stands for, a member of
a class) and where the walk started from more than one definition. NAME is a bare or
qualified name, or the `path:line` of a line inside the definition. `outline PATH` asks
`code.outline` for the declarations of a file that the operation lists by default
(functions, methods, classes and structs among them), by its path in the repository, and
prints each as `path:line  kind  name(parameters)`.

`--namespace` names the repository's code namespace; without it the server reads its
default one, and refuses the request when it has none. `--json` prints the server's
answer in place of the lines. Without it, what the server did not apply or could not read
is printed on standard error, after the lines.

Exit 0 for an answer. Exit 3 for an ambiguous name. `def` prints each definition and
exits 3 when they hold more than one qualified name; overloads of one name exit 0.
`callers` exits 3 when definitions of more than one qualified name hold the name: it
prints the call sites of all of them, each followed by the definition it calls, or, for
a name too many hold to walk, only the qualified names to choose from on standard error.
For both, a class and its own constructor (`DB::Widget::Widget`) count as one name, and
so do the methods of the one class a registered name is bound to. A constructor joined
to its class with a dot (`mod::Widget.Widget`) is a second name: a table under a
database of its own name is spelled the same way. A `path:line` is never ambiguous: for
a line inside a nested function the walk starts from that function and the one around
it, and each line names the one it calls. Exit 4 when the
index holds nothing to print, whatever the name: no definition of it, no recorded
caller, or none of those declarations in the file. For a name no definition holds,
`callers` prints the server's refusal on standard error, with `--json` too, and `def`
names the namespaces the repository depends on that define it. Recorded callers are a
floor: a call bound at run time is in no index, and `callers` says on standard error
when call sites that name the definition were left unbound, when files changed since
their calls were read, and when calls of a constructor through a factory may be missing.
Exit 1 when the server refuses the request, an unknown branch included, and 2 for a
usage error and for no stored session and no `--org`.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
from collections.abc import Callable, Mapping
from typing import Any

from loom import cli_output
from loom.cli_curator import _line, _session_options
from loom.cli_repo_groups import _agent, _mappings
from loom.errors import NotFound

AMBIGUOUS, NOTHING = 3, 4
# A `path:line` target, as the server reads one (`resolve._parse_location`; a test holds
# `_at_line` to it): the path ends in a file extension.
_AT_LINE = re.compile(r"[\w./+@()\[\]-]+\.[A-Za-z0-9]+:\d+")
_NAME_HELP = "a bare or qualified name, or the path:line of a line inside the definition"
# Why the callers printed are a floor, by the answer's cause.
_FLOOR = {
    "scip_stale_files": "files changed since their calls were read: a caller in them may be "
    "missing or stale (see --json)",
    "ctor_edges_absent": "calls of a constructor through a factory may be missing: search the "
    "class name too",
}
# Why an outline lists nothing, by the operation's verdict.
_NO_OUTLINE = {
    "no_indexed_paths": "the index lists none of those declarations for that path",
    "not_covered": "the index does not hold that file",
    "no_match": "the index could not read that file's declarations",
}
# `def` prints places: the source, the examples, the history, the linked memories and
# the lead block are not asked for.
_PLACES_ONLY = {
    "include_body": False,
    "include_history": False,
    "include_examples": False,
    "include_lessons": False,
    "lead": False,
}
# `callers` prints the calls of the definition named: no other edge kind, and no walk
# widened to the overrides of a base declaration.
_CALLS_ONLY = {"edge_kinds": ["calls"], "include_ambiguous": False, "include_lessons": False}


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "lookup",
        help="print where a name is defined, what calls it, or what a file declares",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    kinds = p.add_subparsers(dest="lookup", required=True)
    for name, target, what, text in (
        ("def", "NAME", _NAME_HELP, "print where NAME is defined"),
        ("callers", "NAME", _NAME_HELP, "print the call sites of NAME"),
        ("outline", "PATH", "the file's path in the repository", "print the file's declarations"),
    ):
        k = kinds.add_parser(name, help=text, description=text)
        k.add_argument("target", metavar=target, help=what)
        k.add_argument(
            "--namespace", default="", metavar="NS", help="the repository's code namespace"
        )
        k.add_argument("--json", action="store_true", help="print the server's answer")
        _session_options(k)


def _named(kind: object, name: object, signature: object) -> str:
    """`name(parameters)`. A signature that is not parameter text follows the name after
    a space. In an outline, where `kind` is the declaration's, one that only restates the
    kind and the name (a SQL object's `table db.events`) is left out."""
    name, text = str(name or "-"), " ".join(str(signature or "").split())
    restated, _, tail = text.partition(" ")
    # The signature spells the object as written: quoted, or under a `{macro}` database.
    last = name.rpartition("::")[2].rpartition(".")[2]
    if kind and restated == kind and tail and tail.rpartition(".")[2].strip('"`') == last:
        return name
    return f"{name}{'' if text[:1] in ('', '(', '[', '<') else ' '}{text}"


def _distinct(names: list[str]) -> list[str]:
    """`names`, each once, without a constructor whose class is among them
    (`DB::Widget::Widget` beside `DB::Widget`): the two are one thing to look up."""
    held = dict.fromkeys(names)
    return [n for n in held if n.rpartition("::")[0] not in held or not _constructor(n)]


def _constructor(name: str) -> bool:
    # ponytail: the `::` spelling only. `mod::Widget.Widget` is a constructor in a language
    # that joins a member with a dot and a table under its database in SQL, and the names
    # of a callers answer come without their paths. A path per name would lift this.
    parts = name.split("::")
    return len(parts) >= 2 and parts[-1] == parts[-2]


def _definitions(answer: Mapping[str, Any], target: str) -> tuple[list[str], list[str], int]:
    found = _mappings(answer.get("definitions"))
    lines = [
        f"{d.get('path')}:{d.get('start_line') or 1}  "
        f"{_named('', d.get('symbol'), d.get('signature'))}"
        for d in found
    ]
    if lines:
        # As for `callers`, a name bound through a registration is one class's methods.
        one = answer.get("resolved_by") == "registration"
        several = len(_distinct([str(d.get("symbol")) for d in found])) > 1 and not one
        return lines, [], AMBIGUOUS if answer.get("ambiguous") and several else 0
    where = "at that line" if _at_line(target) else "of that name"
    notes = [f"no definition {where} in the index"]
    summary = answer.get("summary")
    present = summary.get("present") if isinstance(summary, Mapping) else None
    if isinstance(present, list) and present:
        notes.append(f"defined in: {', '.join(str(ns) for ns in present)}")
    return [], notes, NOTHING


def _at_line(target: str) -> bool:
    """Whether the server reads `target` as a `path:line`, which it does after it trims
    the target and turns each backslash into a slash."""
    path = target.strip().replace("\\", "/")
    while path.startswith("./"):
        path = path[2:]
    return bool(_AT_LINE.fullmatch(path.lstrip("/")))


def _callers(answer: Mapping[str, Any], target: str) -> tuple[list[str], list[str], int]:
    if answer.get("ambiguous"):
        names = [str(c) for c in answer.get("candidates") or []]
        head = "ambiguous: name one of (at most 20 are listed)"
        return [], [head, *(f"  {n}" for n in names)], AMBIGUOUS
    seeds = list(dict.fromkeys(str(s) for s in answer.get("seed_symbols") or []))
    # A name bound through a registration seeds the methods of the one class behind it,
    # and a `path:line` seeds the innermost definition and the one around it.
    one = answer.get("resolved_by") == "registration" or _at_line(target)
    several = len(_distinct(seeds)) > 1 and not one
    lines = [
        f"{e.get('path')}:{e.get('line')}  {e.get('from_symbol') or '-'}"
        + (f"  -> {e.get('to_symbol') or '-'}" if seeds != [e.get("to_symbol")] else "")
        for e in _mappings(answer.get("edges"))
    ]
    # The walk's own note names wire fields. What it says of an override or a member, the
    # `-> definition` of a line says; the rest is worded here from the answer's fields.
    notes = ["the list was cut short: more callers are recorded"] if answer.get("truncated") else []
    declined = int(answer.get("unresolved_calls") or 0) + int(answer.get("ambiguous_calls") or 0)
    if declined:
        notes.append(
            f"call sites that name it and were left unbound: {declined}. Search the name too"
        )
    causes = answer.get("causes")
    notes += [text for cause, text in _FLOOR.items() if cause in (causes or [])]
    if several:
        notes += ["ambiguous: the callers of", *(f"  {s}" for s in _distinct(seeds))]
    if not lines:
        return [], [*notes, "no caller recorded in the index"], NOTHING
    return lines, notes, AMBIGUOUS if several else 0


def _outline(answer: Mapping[str, Any], _target: str) -> tuple[list[str], list[str], int]:
    lines = [
        f"{answer.get('path')}:{e.get('start_line') or 1}  {e.get('kind') or '-'}  "
        f"{_named(e.get('kind'), e.get('qualified_name'), e.get('signature'))}"
        for e in _mappings(answer.get("entries"))
    ]
    if lines:
        return lines, [], 0
    verdict = str(answer.get("verdict") or "")
    return (
        [],
        [_NO_OUTLINE.get(verdict) or f"the outline is empty: {verdict}".removesuffix(": ")],
        NOTHING,
    )


_Render = Callable[[Mapping[str, Any], str], tuple[list[str], list[str], int]]
# For each lookup: its op, the request it sends for a target, and how its answer prints.
_LOOKUPS: dict[str, tuple[str, Callable[[str], dict[str, Any]], _Render]] = {
    "def": ("code.symbol", lambda t: {"name": t, **_PLACES_ONLY}, _definitions),
    "callers": ("code.callers", lambda t: {"name": t, **_CALLS_ONLY}, _callers),
    "outline": ("code.outline", lambda t: {"path": t, "include_lessons": False}, _outline),
}


async def _run(args: argparse.Namespace, base_url: str | None) -> int:
    op, request, render = _LOOKUPS[args.lookup]
    async with _agent(args, base_url) as agent:
        if not args.org and not agent.transport.has_credential:
            login = cli_output.printed_command(["loom", "login"], cli_output.login_words(args))
            print(f"loom lookup: not signed in; run `{login}`, or pass --org", file=sys.stderr)
            return 2
        try:
            answer = await agent.call(op, {"namespace": args.namespace, **request(args.target)})
        except NotFound as e:
            # code.callers refuses a name no definition holds, where code.symbol answers
            # an empty list: both are nothing to print. Any other 404 (an unknown branch,
            # an address that serves no op) is a refusal.
            if args.lookup != "callers" or e.detail.get("code") != "RESOURCE_NOT_FOUND":
                raise
            cli_output.report("lookup", e)
            return NOTHING
    lines, notes, code = render(answer, args.target)
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
        return code
    for text in lines:
        print(_line(text))
    cli_output.print_note_lines(_line(n) for n in notes)
    cli_output.print_notes(answer)
    return code


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom lookup`; a request the server refuses raises, as every command's does,
    and exits 1, but for the `code.callers` refusal of a name no definition holds."""
    return asyncio.run(_run(args, base_url))
