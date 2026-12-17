"""`loom worklist`: what waits for a person's decision in a namespace, by kind.

  loom worklist
  loom worklist --namespace team -v
  loom worklist --namespace team --kind conflict --limit 20
  loom worklist --namespace team --kind proposal --window-days 7
  loom worklist --namespace team --kind upstream_changed
  loom worklist --namespace team --upstream runbooks/deploy
  loom worklist --namespace team --json

`--namespace` defaults to the token's first namespace, as `loom call` reads it.

Without `--kind` the command prints each kind `namespace.worklist` read for you that has
something waiting, in the server's fixed order, on three lines: its name, how many things
of it wait (`at least N` when the read stopped at a scan cap) and, for `upstream_changed`,
on how many changed upstream keys, and the role and the operation that settle it; why its
rows wait; and the command to run next. That is the command that reads one row of the
kind, or `loom call <operation>` on its settling operation where no command reads one, to
which `--help` adds the operation's fields. Nothing is listed. The kinds with nothing
waiting follow on one line, `nothing waiting:` and their names; `-v` prints them as the
others, and `--kind` prints the kind it names either way.

In a printed command `REF` stands for the first cell of a row as `--kind` lists it,
`KIND` and `AGENT` for the row's target kind and the agent in its brackets, and `N` for
its revision.

A kind that was not read is printed under `not listed` with its cause and never with a
number: `not shown to your role` names the role that lists it, and `could not be read`
names the error code. Nothing there says whether anything of the kind waits, and no
command is named for it.

`--kind K` also lists that kind: at most `--limit` rows (1 to 100; default: the
operation's), with how many of the kind's total they are. A memory row prints its key,
its writer, how often its key was served to agents in the window and how long ago it was
written; then, each when there is one, who verified it, the runs its key was served to in
the window with their grades, and its steward with what keeps the steward from acting
and who acts instead. It never prints a value or an id. A row of `evidence_changed`
prints after its key whether the document it cites changed (`source_changed`) or is gone
(`source_gone`). Anything else that waits prints its reference first, which is what the
kind's command takes; then its label when that says more, its state, what it names with
the agent of a memory, for how long it has waited, and its steward.

`--kind upstream_changed` lists the memories resting on an upstream key that changed
after they were written or confirmed, under one header per upstream key: the key, how it
changed, when and by whom, how many memories rest on it and the key that replaced it.
Each memory prints its key, the relation of its link, its writer and how many rows of
other writers at its key the same settle covers. Under it a `settle:` line is the
`call memory.link` the server sent as the entry's `keep_call`, which keeps the memory
resting on the upstream, moved to the key that replaced it when one did. Under a memory
whose upstream was retired or expired, a `remove:` line is the `call memory.link` that
removes the link, for when the memory no longer rests on that upstream. Both are
printed as the kind's command is. `--upstream KEY` lists the memories resting on that
one key.

`--window-days` sets the UTC days, today included, the served reads and the runs are
counted over (1 to 90; default: the operation's).

Above the rows one line says when no run number could be printed: `runs are not
recorded` on a deployment that keeps no read receipts, `the runs could not be read`
when their read failed. A run number is printed only when the server read it. Under rows
that print grades, `grades:` says what a grade covers. `fallback steward:` names the
account that acts for a steward who cannot, under rows of memories or documents.

`--json` prints the operation's answer. Without it, what the answer says about itself is
printed on standard error after the text: the fields the server did not apply and each
part of the answer that is missing. With `--json` they are inside the answer.

Exit 0 when the worklist was printed, also when nothing waits. Exit 1 when the server
does not know the kind `--kind` names (`upstream_changed` with `--upstream`), and when
the server refuses the call. Exit 2, before any request, for a `--limit` or a
`--window-days` outside its bounds.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from loom import cli_output
from loom.cli_curator import _line, _plural, _session, _session_options
from loom.cli_output import notes
from loom.cli_proposals import _age

OP = "namespace.worklist"
UPSTREAM = "upstream_changed"
# An upstream that left, or whose claim ended, may no longer hold what rests on it.
_REMOVABLE = ("retired", "expired")

# The command that reads one row of a kind: its words after the program, with `{ns}` for
# the namespace, and what its header says about the placeholders besides REF. A kind
# with no entry here names `loom call` on its settling op.
READ_COMMANDS: Mapping[str, tuple[str, str]] = {
    "report": ("reports show REF --namespace {ns}", ""),
    "definition_dispute": ("definitions disputes --term REF --namespace {ns}", ""),
    # Among the curator's drafts, not the newest candidates of every producer.
    "curator_draft": ("learnings show REF --source-kind curator_draft --namespace {ns}", ""),
    "review": (
        "stewardship show --kind KIND REF --namespace {ns}",
        "; KIND: its target's kind, memory or document; a memory also takes `--agent AGENT`,"
        " the agent in its brackets",
    ),
    "proposal": ("proposals show REF --namespace {ns}", ""),
    "correction": ("corrections show REF --namespace {ns}", ""),
    "skill_draft": ("skill show {ns}/REF --revision N", "; N: its revision"),
    "suite_draft": ("suites show REF --namespace {ns}", ""),
}


def _between(low: int, high: int) -> Callable[[str], int]:
    """An argparse type: a whole number from `low` to `high`, the operation's bounds."""

    def whole(text: str) -> int:
        try:
            number = int(text)
        except ValueError:
            number = low - 1
        if not low <= number <= high:
            raise argparse.ArgumentTypeError(f"takes a whole number from {low} to {high}")
        return number

    return whole


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "worklist",
        help="what waits for a person's decision in a namespace, by kind",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--namespace", help="the namespace to read (default: the token's first)")
    p.add_argument(
        "-v", "--verbose", action="store_true", help="also print the kinds with nothing waiting"
    )
    p.add_argument("--kind", metavar="K", help="also list this kind's rows")
    p.add_argument(
        "--upstream", metavar="KEY", help=f"list the {UPSTREAM} rows resting on this key"
    )
    p.add_argument(
        "--limit",
        type=_between(1, 100),
        metavar="N",
        help="list at most N rows of the kind, 1 to 100 (default: the operation's)",
    )
    p.add_argument(
        "--window-days",
        dest="window_days",
        type=_between(1, 90),
        metavar="N",
        help=(
            "count served reads and runs over the last N UTC days, today included, "
            "1 to 90 (default: the operation's)"
        ),
    )
    p.add_argument("--json", action="store_true", help="print the operation's answer")
    _session_options(p)
    # The command as it was run (`loom worklist`, `python -m loom worklist`), for the
    # commands each kind's header prints.
    p.set_defaults(command=p.prog)


def _mappings(value: object) -> list[Mapping[str, Any]]:
    return [v for v in value if isinstance(v, Mapping)] if isinstance(value, list) else []


def _command_line(
    program: Sequence[str],
    namespace: str,
    session: Sequence[str],
    words: Sequence[str],
    after: Sequence[str] = (),
) -> str:
    """One command as a shell takes it: the program as this command was run, `words`
    with the namespace in place of `{ns}`, the session flags this run was given, then
    the words in `after`."""
    placed = [word.replace("{ns}", namespace) for word in words]
    return cli_output.printed_command([*program, *placed], session, after)


def _upstreams(count: object) -> str:
    """`count` changed upstream keys, in words."""
    return f"{_line(count)} changed upstream{'' if count == 1 else 's'}"


def _kind_lines(
    kind: Mapping[str, Any], program: Sequence[str], namespace: str, session: Sequence[str]
) -> list[str]:
    """One kind: its name, its total and, under `upstream_changed`, on how many changed
    upstream keys, who settles it with which operation, why its rows wait, then the
    command that reads one of them or, with none, settles one."""
    name, settle_op = _line(kind.get("kind")), str(kind.get("settle_op") or "")
    floor = "at least " if kind.get("capped") else ""
    total = f"{floor}{_line(kind.get('total', 0))} waiting"
    if kind.get("groups_total") is not None:
        total += f" on {floor}{_upstreams(kind['groups_total'])}"
    lines = [
        f"{name}: {total},"
        f" settled by {_line(kind.get('settle_role') or '-')} ({_line(settle_op or '-')})",
        f"  {_line(kind.get('reason') or '-')}",
    ]
    if read := READ_COMMANDS.get(str(kind.get("kind"))):
        words, more = read[0].split(), read[1]
        lines.append(
            f"  read one with `{_command_line(program, namespace, session, words)}`"
            f" (REF: a row's first cell, listed with `--kind {name}`{more})"
        )
    elif settle_op:
        words = ["call", settle_op, "--namespace", "{ns}"]
        lines.append(
            f"  settle one with `{_command_line(program, namespace, session, words)}`"
            " (add `--help` for its fields; this command's `--json` prints each row's ids)"
        )
    return lines


def _not_listed_line(kind: Mapping[str, Any]) -> str:
    """A kind that was not read, with its cause and no number."""
    name = _line(kind.get("kind"))
    if kind.get("cause") == "role":
        return f"  {name}: not shown to your role (listed for {_line(kind.get('listing_role'))})"
    return f"  {name}: could not be read ({_line(kind.get('code') or kind.get('cause'))})"


def _steward_cell(row: Mapping[str, Any]) -> str:
    """Who acts on a row: its steward, what keeps the steward from acting, and who acts
    instead. "" for a row that names nobody, and for an answer that holds no steward."""
    if "steward" not in row:
        return ""
    steward, responsible, problem = (
        row.get(name) for name in ("steward", "responsible", "steward_problem")
    )
    # The stewards could not be read, or the rows of one key have different stewards.
    if steward is None:
        return "steward unknown"
    if not (steward or responsible or problem):
        return ""
    cell = f"steward {_line(steward or 'nobody')}"
    if problem:
        cell += f", {_line(problem)}"
    if responsible == "":
        cell += ", nobody can act"
    elif responsible and responsible != steward:
        cell += f", falls to {_line(responsible)}"
    return cell


def _runs_cell(item: Mapping[str, Any], answer: Mapping[str, Any]) -> str:
    """The runs a row's key was served to in the window, with their grades when the row
    has them. "" unless the server read the runs: a number it did not read is not 0."""
    runs = item.get("runs")
    if answer.get("runs_evidence") != "recorded" or not isinstance(runs, int):
        return ""
    if runs == 0:
        return "no run"
    cell = _plural(runs, "run")
    grades, readable = item.get("grades"), item.get("runs_readable")
    if isinstance(grades, Mapping) and isinstance(readable, int):
        passed, failed, ungraded = (_line(grades.get(g, 0)) for g in ("pass", "fail", "ungraded"))
        cell += f": {passed} passed, {failed} failed, {ungraded} ungraded of {readable} stored here"
    if item.get("runs_sampled") is True:
        cell += f" (newest {_line(item.get('runs_examined'))} examined)"
    return cell


def _writer(row: Mapping[str, Any]) -> str:
    """A row's writer: its agent, then its user and its session where it has one."""
    writer = _line(row.get("agent") or "-")
    for name, label in (("user_id", "user"), ("session_id", "session")):
        if row.get(name) not in (None, "", "-"):
            writer += f", {label} {_line(row[name])}"
    return writer


def _item_line(item: Mapping[str, Any], answer: Mapping[str, Any]) -> str:
    """One memory row: its key, the state its kind gives it, its writer, its key's
    served reads and its age; then who verified it, its key's runs and its steward, each
    when there is one."""
    cells = [_line(item.get("memory_key"))]
    # Only a row of changed evidence carries one: what happened to the document it cites.
    if item.get("state"):
        cells.append(_line(item["state"]))
    cells.append(f"by {_writer(item)}")
    # With no served read recorded in the window, a count of 0 is not the row's own.
    if answer.get("served_recorded") is not False:
        cells.append(
            f"served {_line(item.get('served_count', 0))} times to"
            f" {_line(item.get('served_agents', 0))} agents"
        )
    cells.append(f"written {_age(item.get('updated_at'))} ago")
    if item.get("verified_by"):
        at = item.get("verified_at")
        cells.append(
            f"verified by {_line(item['verified_by'])}" + (f" {_age(at)} ago" if at else "")
        )
    cells += filter(None, (_runs_cell(item, answer), _steward_cell(item)))
    return "  " + "  ".join(cells)


def _reference(entry: Mapping[str, Any]) -> str:
    """What the kind's command takes for an entry: its `ref`, or its target's key when
    the key is the address and the server sends no `ref`; `-` for an entry with neither."""
    return _line(entry.get("ref") or entry.get("target_key") or "-")


def _entry_line(entry: Mapping[str, Any]) -> str:
    """One waiting thing that is not a memory row: its reference, its label when that
    says more, its state, what it names, for how long it has waited and its steward."""
    target = f"{_line(entry.get('target_kind') or '-')} {_line(entry.get('target_key') or '-')}"
    if entry.get("agent") not in (None, "", "-"):
        target += f" (agent {_line(entry['agent'])})"
    if entry.get("revision") is not None:
        target += f" revision {_line(entry['revision'])}"
    label = entry.get("label")
    cells = [
        _reference(entry),
        # A label that repeats the reference or the target's key says nothing more.
        _line(label) if label not in (None, "", entry.get("ref"), entry.get("target_key")) else "",
        _line(entry.get("state") or "-"),
        target,
        f"waiting {_age(entry.get('waiting_since'))}",
        _steward_cell(entry),
    ]
    return "  " + "  ".join(filter(None, cells))


def _listed_lines(answer: Mapping[str, Any], kind: str, total: object) -> list[str]:
    """The rows of the kind `--kind` named: how many of its total they are, what the
    answer could not count, the memory rows, the entries, then what a grade covers and
    who acts for a steward that cannot."""
    items = [i for i in _mappings(answer.get("items")) if i.get("kind") == kind]
    entries = [e for e in _mappings(answer.get("entries")) if e.get("kind") == kind]
    lines = [f"{_line(kind)}: {len(items) + len(entries)} of {_line(total)} listed"]
    if items and answer.get("served_recorded") is False:
        window = _line(answer.get("window_days", "-"))
        lines.append(
            f"  no served read is recorded in the last {window} days; the order is by last write"
        )
    # Why the rows print no run number, said once and never as a count of 0.
    if items and answer.get("runs_evidence") == "not_recorded":
        lines.append("  runs are not recorded: this deployment keeps no read receipts")
    if items and answer.get("runs_evidence") == "unavailable":
        lines.append("  the runs could not be read")
    lines += [_item_line(i, answer) for i in items]
    lines += [_entry_line(e) for e in entries]
    # A grade alone reads as the key's fault: what it covers follows the rows that print
    # one, which are the runs cells that say how many runs are stored here.
    covers = answer.get("graded_covers")
    if covers and any(" stored here" in _runs_cell(i, answer) for i in items):
        lines.append(f"  grades: {_line(covers)}")
    # Stewardship addresses memories and documents: the fallback steward acts on those.
    fallback = answer.get("fallback_steward")
    stewarded = items or any(e.get("target_kind") in ("memory", "document") for e in entries)
    if isinstance(fallback, str) and fallback and stewarded:
        problem = answer.get("fallback_problem")
        lines.append(
            f"  fallback steward: {_line(fallback)}" + (f" ({_line(problem)})" if problem else "")
        )
    return lines


def _link_command(
    fields: Mapping[str, Any], program: Sequence[str], namespace: str, session: Sequence[str]
) -> str:
    """A `call memory.link` in `namespace` that sends `fields`, printed as the kind's
    command is; a field that is None is left out. The fields follow the session flags,
    out of the reach of `{ns}`, so a key is sent as it is. `true` is sent as JSON, and so
    is a text that starts with `@`, which `loom call` would read as a file to send, and
    one that holds a control character, which a terminal line shows escaped (`_line`)."""
    words = [
        f"{name}:={json.dumps(value)}"
        if value is True or str(value).startswith("@") or not str(value).isprintable()
        else f"{name}={value}"
        for name, value in fields.items()
        if value is not None
    ]
    link = ["call", "memory.link", "--namespace", "{ns}"]
    return _command_line(program, namespace, session, link, words)


def _member_lines(
    entry: Mapping[str, Any], program: Sequence[str], namespace: str, session: Sequence[str]
) -> list[str]:
    """One memory under its upstream: its key, its link's relation and its writer, then
    the `settle:` command its entry's `keep_call` holds and, when its upstream left or
    expired, a `remove:` command."""
    change = entry["upstream"]
    line = f"    {_line(entry.get('target_key'))}  {_line(change.get('relation'))}"
    # Two copies at one key are two entries, told apart by the user and the session.
    line += f"  by {_writer(entry)}"
    if others := change.get("also_settles_other_writers"):
        line += f"  (+{_line(others)} rows of other writers at this key)"
    lines = [line]
    if isinstance(call := change.get("keep_call"), Mapping):
        keep = dict(call.get("arguments") or {})
        # The call names the namespace the row lives in.
        home = str(keep.pop("namespace", namespace))
        lines.append(f"      settle: {_link_command(keep, program, home, session)}")
    if change.get("change") in _REMOVABLE:
        remove = {
            "from_key": entry.get("target_key"),
            "to_key": change.get("key"),
            "relation": change.get("relation"),
            "tombstone": True,
        }
        lines.append(f"      remove: {_link_command(remove, program, namespace, session)}")
    return lines


def _change_words(value: object) -> str:
    """A change kind as words, underscores as spaces (`set_aside` is `set aside`), a kind this
    build does not know included, never an identifier."""
    return _line(value).replace("_", " ")


def _upstream_lines(
    answer: Mapping[str, Any],
    read: Mapping[str, Any],
    program: Sequence[str],
    namespace: str,
    session: Sequence[str],
) -> list[str]:
    """The `upstream_changed` entries under one header per upstream key, in the
    server's order, each memory under it (`_member_lines`)."""
    groups: dict[str, list[Mapping[str, Any]]] = {}
    for e in _mappings(answer.get("entries")):
        if e.get("kind") == UPSTREAM:
            groups.setdefault(str(e["upstream"]["key"]), []).append(e)
    # A capped read's counts are floors.
    floor = "at least " if read.get("capped") else ""
    lines = [f"{UPSTREAM}: {len(groups)} of {floor}{_upstreams(read.get('groups_total') or 0)}"]
    for key, members in groups.items():
        up = max((e["upstream"] for e in members), key=lambda u: str(u.get("changed_at")))
        head = f"  {_line(key)} {_change_words(up.get('change'))} {str(up.get('changed_at'))[:10]}"
        # A retired or expired upstream names no writer.
        if up.get("changed_by"):
            head += f" by {_line(up['changed_by'])}"
        resting = members[0].get("upstream_dependents_flagged")
        rest = "memory rests" if resting == 1 else "memories rest"
        head += f": {floor}{_line(resting)} {rest} on it"
        if successor := up.get("successor"):
            head += f"; replaced by {_line(successor.get('key'))}"
        lines.append(head)
        for e in members:
            lines += _member_lines(e, program, namespace, session)
    return lines


def render(
    answer: Mapping[str, Any],
    kind: str | None,
    program: Sequence[str],
    namespace: str,
    session: Sequence[str],
    verbose: bool = False,
) -> str:
    """The worklist as lines: every kind that was read with something waiting, `kind`
    and with `verbose` the others too, then the names of the rest, the kinds that were not
    read, then the rows of `kind` when one was named. `program`, `namespace` and `session`
    are the words the printed commands start with, name and end with."""
    kinds = _mappings(answer.get("kinds"))
    shown = [k for k in kinds if verbose or k.get("total") or (kind and k.get("kind") == kind)]
    lines = [line for k in shown for line in _kind_lines(k, program, namespace, session)]
    if idle := [_line(k.get("kind")) for k in kinds if k not in shown]:
        lines.append(f"nothing waiting: {', '.join(idle)} (-v prints each)")
    not_listed = _mappings(answer.get("not_listed"))
    if not_listed:
        lines += ["not listed", *(_not_listed_line(k) for k in not_listed)]
    # A kind that was not read, or that the server does not know, has no rows to print.
    read = next((k for k in kinds if kind and k.get("kind") == kind), None)
    if kind == UPSTREAM and read is not None:
        lines += _upstream_lines(answer, read, program, namespace, session)
    elif kind and read is not None:
        lines += _listed_lines(answer, kind, read.get("total", 0))
    return "\n".join(lines)


async def _call(
    args: argparse.Namespace, base_url: str | None, body: dict[str, Any]
) -> tuple[dict[str, Any], str]:
    """The answer and the namespace it is of: `--namespace`, else the token's first."""
    async with _session(args, base_url) as agent:
        if not args.namespace:
            # As `loom call` reads it.
            claims = agent.transport.token_claims()
            agent.namespace = claims.namespaces[0] if claims and claims.namespaces else "local"
        answer: dict[str, Any] = await agent.call(OP, body)
        return answer, agent.namespace


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom worklist`; a request that fails raises, as every command's does."""
    # An upstream key names its kind; with another `--kind` the server refuses the call.
    kind = args.kind or (UPSTREAM if args.upstream else None)
    # An empty list counts every kind and lists none.
    body: dict[str, Any] = {"kinds": [kind] if kind else []}
    if args.upstream:
        body["upstream_key"] = args.upstream
    if args.limit is not None:
        body["limit"] = args.limit
    if args.window_days is not None:
        body["window_days"] = args.window_days
    answer, namespace = asyncio.run(_call(args, base_url, body))
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
    else:
        program = args.command.split()[:-1]
        session = cli_output.session_words(args)
        print(render(answer, kind, program, namespace, session, args.verbose))
        # Standard output holds the worklist alone: what the answer says about itself
        # follows it on standard error. With `--json` the answer holds it.
        sys.stdout.flush()
        for note in notes(answer):
            print(note, file=sys.stderr)
    if kind and kind in (answer.get("unknown_kinds") or []):
        print(f"loom worklist: the server does not know the kind {kind!r}", file=sys.stderr)
        return 1
    return 0
