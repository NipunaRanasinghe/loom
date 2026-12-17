"""`loom corrections`: list a namespace's corrections, read one, cancel an open one,
and accept or reject a change plan.

  loom corrections list --namespace team
  loom corrections list --namespace team --state open --interrupted
  loom corrections list --namespace team --report <report_id> --json
  loom corrections show <correction_id> --namespace team
  loom corrections cancel <correction_id> --namespace team --reason "The host stopped." --apply
  loom corrections accept <correction_id> --namespace team --sha256 <plan hash> --apply

A correction is the record of one investigation of doubtful shared knowledge. An admin
of the namespace lists and reads every correction of the namespace; anyone else their
own.

`list` prints one line per correction, newest change first, as
`knowledge.corrections.list` lists them: its id, its state (`open, interrupted` for an
open one with no write for longer than its idle bound: its host stopped), its result,
the state of its change plan with the applied and planned counts (`-` with no plan), who
opened it and how long ago it last changed. `--state` and `--plan-state` repeat;
`--interrupted` lists only the stopped ones. When more match than one page holds, the
last line names the `--cursor` that lists the next page.

`show` prints one correction as `knowledge.corrections.get` reads it: its state, result
and reason, who opened it and which attempt it is, its cost (the sum of its stages'),
its limits, each input with its kind, reference and the revision read (an input you
cannot read prints as its kind and "not readable by you"), one line a stage, who
cancelled it, for a rejected plan who rejected it and the reason, and each review call
with whether you may make it now or the reason you may not. A stage's line holds its
position and name, its outcome, how many references it read and how many are gaps
(missing or not readable), how many external sources it names, its cost with who
measured it (`$0.42 reported`), and its reason.

For a correction that ends in a change plan, `show` then prints each change: its name,
its action, the key and version it changes and who reads that row; a unified diff of the
row's content now and the proposed content (a string as it is, any other value as JSON
with sorted keys); one line a citation, `<key>@<revision>  <verdict>` with the reason in
brackets, as your token checks it now ("a document not named to you" where the
document is withheld); the citations by verdict; the supporting and conflicting
references and the reports the change resolves. After the changes, under `outcomes`,
one line an item an accept reached, as `accept --apply` prints it: `applied` with what
it published, `refused` with the write's code, or `stale` with the reason. Then one line
a report an accept reached: `report <id>: resolved on revision <n>`, `report <id>:
dismissed` or `report <id>: open (<reason>)`, with the item the reason names (`open
(item_refused, item <name>)`). A change to a definition also prints
"served to every reader of the namespace after promotion". A change to a procedure
prints its key, the digest of the graph it was written against and a unified diff of
the steps the procedure serves now and the steps of the proposed graph. The plan's state
and `Plan hash:` follow: the hash is what a reviewer approves. The text around a quote
is printed only with `--json`.

`cancel` ends an open correction with `--reason`, which is stored with it; on a
correction whose plan awaits review or is applied in part it rejects the plan and prints
`rejected`. Without `--apply` nothing is sent: the command prints what it would send, or
with `--json` the operation's arguments. A cancelled correction and one whose plan was
rejected are not resumed: the next open of the same inputs is a new attempt. A host's
own steps take a JSON body: `loom call knowledge.corrections.open`, `loom call
knowledge.corrections.checkpoint` and `loom call knowledge.corrections.close` (a plan is
the body's `plan`), each with `--namespace` and `--data @file.json`.

`accept` publishes a change plan: each change becomes a memory write of your own, under
the row's identity, with the correction as its trace and the cited documents as its
evidence; a definition is then promoted, and a procedure is revised and serves the
new graph under test. `--sha256` is the `Plan hash:` that `show` printed: you approve the text you
read. You administer the namespace, did not prepare the plan and filed no report a
change rests on alone. Without `--apply` nothing is sent: the command reads the
correction and prints each change it would publish, whether `--sha256` is the plan's
hash, and the reason when you may not accept. With `--apply` it prints one line a change,
`applied` with the key and the version (`v<version> (promoted)` for a definition,
`revision <n> (under test)` for a procedure) or `refused` with the write's code, one
line a report the plan resolves as `show` prints it, and the plan's state. A report is
resolved on the revision its change published; one that stays open holds the plan
`partly_applied` and is tried again by the same command, or is closed by resolving or
dismissing the report itself. A plan whose target or cited document changed since it was
written is refused as stale; a refused change is tried again by the same command.

`--json` prints the operation's answer. Without it, what the answer says the server did
not apply or could not read is printed on standard error, after the text; `show` and
`accept` print it before they say that no correction has the id.

Exit 0 when a listing ends, also an empty one, when `show` printed a correction, when a
run without `--apply` printed what it would send, when a correction was cancelled and
when `accept --apply` left the plan `applied`. Exit 1 when no correction you can read
has the id, when the server refuses the call and when `accept --apply` left a change
unpublished or a report open.
"""

from __future__ import annotations

import argparse
import asyncio
import difflib
import json
import sys
from collections.abc import Mapping
from typing import Any

from loom.cli_apply import APPLY_HINT, add_apply_flags
from loom.cli_curator import _line, _session, _session_options
from loom.cli_output import print_notes
from loom.cli_proposals import _age

LIST_OP = "knowledge.corrections.list"
GET_OP = "knowledge.corrections.get"
CANCEL_OP = "knowledge.corrections.cancel"
APPLY_OP = "knowledge.corrections.apply"

STATES = ("open", "closed", "cancelled")
PLAN_STATES = ("awaiting_review", "partly_applied", "applied", "rejected", "stale")


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "corrections",
        help="list a namespace's corrections, read one, cancel one, accept or reject a plan",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    actions = p.add_subparsers(dest="action", required=True)

    def action(name: str, help: str) -> Any:
        a = actions.add_parser(
            name,
            help=help,
            description=__doc__,
            formatter_class=argparse.RawDescriptionHelpFormatter,
        )
        a.add_argument("--namespace", required=True, help="the namespace of the corrections")
        return a

    listing = action("list", "the corrections, one line each, newest change first")
    listing.add_argument(
        "--state",
        action="append",
        choices=STATES,
        help="list only the corrections in this state (repeatable)",
    )
    listing.add_argument(
        "--plan-state",
        action="append",
        choices=PLAN_STATES,
        help="list only the corrections whose change plan is in this state (repeatable)",
    )
    listing.add_argument(
        "--interrupted",
        action="store_true",
        help="list only the open corrections whose host stopped",
    )
    listing.add_argument(
        "--report", metavar="ID", help="list only the corrections opened on this report"
    )
    listing.add_argument(
        "--limit", type=int, metavar="N", help="list at most N (default: the operation's)"
    )
    listing.add_argument(
        "--cursor", metavar="CURSOR", help="list the page after the one that printed CURSOR"
    )
    listing.add_argument("--json", action="store_true", help="print the operation's answer")
    _session_options(listing)
    show = action(
        "show", "one correction with its inputs, its change plan and the review calls you may make"
    )
    show.add_argument("correction_id", metavar="CORRECTION_ID", help="the correction's id")
    show.add_argument("--json", action="store_true", help="print the operation's answer")
    _session_options(show)
    cancel = action(
        "cancel",
        "end an open correction, or reject a change plan, with a reason; a dry run without --apply",
    )
    cancel.add_argument("correction_id", metavar="CORRECTION_ID", help="the correction's id")
    cancel.add_argument(
        "--reason", required=True, metavar="TEXT", help="why, stored with the correction"
    )
    add_apply_flags(cancel, sends="cancel the correction")
    cancel.add_argument(
        "--json",
        action="store_true",
        help="print the operation's answer, or without --apply its arguments",
    )
    _session_options(cancel)
    accept = action(
        "accept",
        "publish a change plan's items as your own memory writes; a dry run without --apply",
    )
    accept.add_argument("correction_id", metavar="CORRECTION_ID", help="the correction's id")
    accept.add_argument(
        "--sha256",
        required=True,
        metavar="PLAN_SHA256",
        help="the plan hash `show` printed: the plan you read and approve",
    )
    add_apply_flags(accept, sends="accept the plan and publish its items")
    accept.add_argument(
        "--json",
        action="store_true",
        help="print the operation's answer, or without --apply the correction as read",
    )
    _session_options(accept)


def _state(row: Mapping[str, Any]) -> str:
    """The state, with `interrupted` beside an open one whose host stopped."""
    state = _line(row.get("state") or "-")
    return f"{state}, interrupted" if row.get("interrupted") else state


def _plan(row: Mapping[str, Any]) -> str:
    """The plan's state with its applied and planned counts; `-` with no plan."""
    if not row.get("plan_state"):
        return "-"
    counts = f"{_line(row.get('applied_items', 0))}/{_line(row.get('plan_items', 0))}"
    return f"{_line(row['plan_state'])} {counts}"


def render_list(answer: Mapping[str, Any]) -> str:
    """The listing as lines: id, state, result, plan, opener and the age of the last
    write, then the cursor of the next page when there is one."""
    rows = [r for r in answer.get("items") or [] if isinstance(r, Mapping)]
    more = answer.get("next_cursor")
    if not rows:
        # A page the server's scan cap cut short can hold no row and still go on.
        where = "on this page" if more else "in this namespace"
        lines = [f"No correction {where} matches the filters."]
    else:
        cells = [
            (
                _line(r.get("correction_id")),
                _state(r),
                _line(r.get("result") or "-"),
                _plan(r),
                _line(r.get("opened_by") or "-"),
                _age(r.get("updated_at")),
            )
            for r in rows
        ]
        widths = [max(len(row[column]) for row in cells) for column in range(6)]
        lines = [
            "  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip()
            for row in cells
        ]
    if more:
        lines.append(f"more: --cursor {_line(more)}")
    return "\n".join(lines)


def _input_line(entry: Mapping[str, Any]) -> str:
    kind = _line(entry.get("kind") or "-")
    if not entry.get("ref"):
        return f"    {kind:<10}  not readable by you"
    revision = entry.get("revision_text") or entry.get("revision") or 0
    return f"    {kind:<10}  {_line(entry['ref'])}  revision {_line(revision)}"


def _usd(amount: Any) -> str:
    """An amount in dollars with two decimals: `$0.00` for none, `$?` for a value that
    is not a number."""
    try:
        return f"${float(amount or 0):.2f}"
    except (TypeError, ValueError):
        return "$?"


def _stage_line(position: int, stage: Mapping[str, Any]) -> str:
    """One stage: its position and name, its outcome, the references it read and the
    gaps among them, its external sources, its cost with who measured it, its reason."""
    inspected = [i for i in stage.get("inspected") or [] if isinstance(i, Mapping)]
    read = sum(1 for i in inspected if i.get("state") == "read")
    stated = stage.get("cost")
    cost: Mapping[str, Any] = stated if isinstance(stated, Mapping) else {}
    cells = [
        f"{position}. {_line(stage.get('stage') or '-')}",
        _line(stage.get("outcome") or "-"),
        f"{read} read, {len(inspected) - read} gaps",
        f"{len(stage.get('external') or [])} external",
        f"{_usd(cost.get('usd'))} {_line(cost.get('source') or '-')}",
    ]
    if stage.get("reason"):
        cells.append(_line(stage["reason"]))
    return "    " + "  ".join(cells)


def _content(value: Any) -> list[str]:
    """Content as the diff shows it: a string as it is, any other value as JSON with
    sorted keys."""
    text = value if isinstance(value, str) else json.dumps(value, indent=2, sort_keys=True)
    return text.splitlines()


def _citation_line(citation: Mapping[str, Any]) -> str:
    """`<key>@<revision>  <verdict>`, the reason in brackets; no key where the document
    is withheld."""
    where = "a document not named to you"
    if citation.get("key"):
        where = f"{_line(citation['key'])}@{_line(citation.get('version', '-'))}"
    reason = f" [{_line(citation['reason'])}]" if citation.get("reason") else ""
    return f"        {where}  {_line(citation.get('verdict') or '-')}{reason}"


def _references(entries: Any) -> str:
    """References on one line; one the reader cannot read prints as its kind."""
    named = [
        _line(r["ref"]) if r.get("ref") else f"a {_line(r.get('kind') or 'record')} you cannot read"
        for r in entries or []
        if isinstance(r, Mapping)
    ]
    return ", ".join(named) or "-"


def _procedure_lines(item: Mapping[str, Any], target: Mapping[str, Any]) -> list[str]:
    """The head of a change to a procedure: its name, key, the digest of the graph it
    was written against and its readers, then the diff of the steps the procedure
    serves now and the steps of the proposed graph."""
    lines = [
        f"    {_line(item.get('item') or '-')}  procedure"
        f"  {_line(target.get('memory_key') or '-')}"
        f"  digest {_line(target.get('graph_digest') or '-')}"
        f"  readers: {_line(item.get('readers') or '-')}"
    ]
    existing = item.get("existing")
    if not isinstance(existing, Mapping):
        lines.append("      the procedure is not readable by you")
    elif item.get("target_changed"):
        lines.append("      the procedure has changed since the plan was written")
    before = [str(step) for step in _mapping(existing).get("steps") or []]
    after = [str(step) for step in item.get("proposed_steps") or []]
    diff = difflib.unified_diff(before, after, "serving steps", "proposed steps", lineterm="")
    return lines + [f"      {_line(row)}" for row in diff]


def _row_lines(item: Mapping[str, Any], target: Mapping[str, Any]) -> list[str]:
    """The head of a change to a memory row: its name, action, target and readers, then
    the diff of the row's content now and the proposed content."""
    revises = item.get("action") == "revise"
    at = f"version {_line(target.get('version_text') or '-')}" if revises else "a new key"
    lines = [
        f"    {_line(item.get('item') or '-')}  {_line(item.get('action') or '-')}"
        f"  {_line(target.get('memory_key') or '-')}  {at}"
        f"  readers: {_line(item.get('readers') or '-')}"
    ]
    if target.get("memory_type") == "definition":
        lines.append("      served to every reader of the namespace after promotion")
    existing = item.get("existing")
    if revises and not isinstance(existing, Mapping):
        lines.append("      the row is not readable by you")
    elif item.get("target_changed"):
        lines.append("      the row has changed since the plan was written")
    before = _content(existing.get("value")) if isinstance(existing, Mapping) else []
    diff = difflib.unified_diff(
        before, _content(item.get("proposed")), "existing", "proposed", lineterm=""
    )
    return lines + [f"      {_line(row)}" for row in diff]


def _item_lines(item: Mapping[str, Any]) -> list[str]:
    """One change of a plan: its head and diff, as a memory row or as a procedure, its
    citations and their counts, its references and the reports it resolves."""
    target = _mapping(item.get("target"))
    procedure = item.get("action") == "procedure"
    lines = _procedure_lines(item, target) if procedure else _row_lines(item, target)
    cited = [c for c in item.get("citations") or [] if isinstance(c, Mapping)]
    if cited:
        counts = item.get("verdict_counts") or {}
        lines.append(
            "      citations     "
            + ", ".join(f"{_line(counts[verdict])} {_line(verdict)}" for verdict in counts)
        )
        lines += [_citation_line(c) for c in cited]
    lines.append(f"      supports      {_references(item.get('supports'))}")
    lines.append(f"      conflicting   {_references(item.get('conflicting'))}")
    resolves = ", ".join(_line(r) for r in item.get("resolves") or []) or "-"
    lines.append(f"      resolves      {resolves}")
    return lines


def _report_lines(lines: Any) -> list[str]:
    """One line a report a plan resolves, as the last accept left it: resolved with its
    revision, dismissed, or open with the code that holds it and the item that names."""
    out = []
    for line in lines or []:
        if not isinstance(line, Mapping):
            continue
        state = line.get("state")
        if state == "resolved":
            detail = f"resolved on revision {_line(line.get('resolution_revision') or '-')}"
        elif state == "open":
            item = f", item {_line(line['item'])}" if line.get("item") else ""
            detail = f"open ({_line(line.get('reason') or '-')}{item})"
        else:
            detail = _line(state)
        out.append(f"report {_line(line.get('report_id'))}: {detail}")
    return out


def render_show(correction: Mapping[str, Any]) -> str:
    """One correction: its state, result and reason, its opener and attempt, its cost
    and limits, each input, each stage, each change of its plan, what an accept did with
    each item and each report it reached, with the plan's state and hash, who
    cancelled it, accepted or rejected its plan, the reason a plan was rejected with, and
    each review call with whether it is offered."""
    limits = correction.get("limits") or {}
    lines = [
        _line(correction.get("correction_id")),
        f"  state           {_state(correction)}",
        f"  result          {_line(correction.get('result') or '-')}",
        f"  reason          {_line(correction.get('reason') or '-')}",
        f"  opened by       {_line(correction.get('opened_by') or '-')}"
        f" (attempt {_line(correction.get('attempt', '-'))})",
        f"  last write      {_line(correction.get('updated_at'))}"
        f" ({_age(correction.get('updated_at'))} ago)",
        f"  cost            {_usd(correction.get('cost_usd'))}",
        f"  limits          {_line(limits.get('max_stages', '-'))} stages,"
        f" {_line(limits.get('max_refs', '-'))} references,"
        f" {_line(limits.get('max_usd', '-'))} USD,"
        f" idle after {_line(limits.get('max_idle_s', '-'))} s",
        "  inputs",
        *(_input_line(i) for i in correction.get("inputs") or [] if isinstance(i, Mapping)),
    ]
    stages = [s for s in correction.get("stages") or [] if isinstance(s, Mapping)]
    if stages:
        lines.append("  stages")
        lines += [_stage_line(n, stage) for n, stage in enumerate(stages, start=1)]
    changes = [i for i in correction.get("plan") or [] if isinstance(i, Mapping)]
    if changes:
        lines.append("  plan")
        for item in changes:
            lines += _item_lines(item)
        outcomes = _outcome_lines(correction, correction.get("outcomes"))
        if outcomes:
            lines.append("  outcomes")
            lines += [f"    {line}" for line in outcomes]
        lines += [f"    {line}" for line in _report_lines(correction.get("reports"))]
        lines.append(f"  plan state      {_plan(correction)}")
        lines.append(f"  Plan hash: {_line(correction.get('plan_sha256') or '-')}")
    if correction.get("state") == "cancelled":
        lines.append(f"  cancelled by    {_line(correction.get('decided_by') or '-')}")
    if correction.get("plan_state") == "rejected":
        lines.append(f"  rejected by     {_line(correction.get('decided_by') or '-')}")
        lines.append(f"  reject reason   {_line(correction.get('decision_reason') or '-')}")
    if correction.get("plan_state") in ("applied", "partly_applied"):
        lines.append(f"  accepted by     {_line(correction.get('decided_by') or '-')}")
    lines.append("  review calls")
    lines += [f"    {_line(name):<10}  offered" for name in correction.get("actions") or []]
    lines += [
        f"    {_line(name):<10}  not offered: {_line(why)}"
        for name, why in (correction.get("action_reasons") or {}).items()
    ]
    return "\n".join(lines)


async def _call(
    args: argparse.Namespace, base_url: str | None, op: str, body: dict[str, Any]
) -> dict[str, Any]:
    async with _session(args, base_url) as agent:
        answer: dict[str, Any] = await agent.call(op, body)
        return answer


def _list(args: argparse.Namespace, base_url: str | None) -> int:
    fields = {
        "states": args.state,
        "plan_states": args.plan_state,
        # The flag lists the stopped ones; without it the listing holds both.
        "interrupted": True if args.interrupted else None,
        "report_id": args.report,
        "limit": args.limit,
        "cursor": args.cursor,
    }
    body = {name: value for name, value in fields.items() if value is not None}
    answer = asyncio.run(_call(args, base_url, LIST_OP, body))
    print(json.dumps(answer, indent=2, default=str) if args.json else render_list(answer))
    if not args.json:
        print_notes(answer)
    return 0


def _show(args: argparse.Namespace, base_url: str | None) -> int:
    answer = asyncio.run(_call(args, base_url, GET_OP, {"correction_id": args.correction_id}))
    correction = answer.get("correction")
    if not answer.get("found") or not isinstance(correction, Mapping):
        print_notes(answer)
        print("loom corrections show: no correction you can read has this id", file=sys.stderr)
        return 1
    print(json.dumps(answer, indent=2, default=str) if args.json else render_show(correction))
    if not args.json:
        print_notes(answer)
    return 0


def _cancel(args: argparse.Namespace, base_url: str | None) -> int:
    """What would be sent, or with `--apply` the cancel."""
    body = {"correction_id": args.correction_id, "reason": args.reason}
    if args.dry_run:
        if args.json:
            # The hint goes to stderr, so stdout holds the JSON alone.
            print(json.dumps(body, indent=2))
            print(APPLY_HINT, file=sys.stderr)
        else:
            would = f"would cancel {_line(args.correction_id)}: {_line(args.reason)}"
            print("\n".join([would, APPLY_HINT]))
        return 0
    answer = asyncio.run(_call(args, base_url, CANCEL_OP, body))
    correction = answer.get("correction") or {}
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
        return 0
    if correction.get("plan_state") == "rejected":
        print(f"rejected: {_line(correction.get('correction_id'))}")
    else:
        print(
            f"{_line(correction.get('state'))}: {_line(correction.get('correction_id'))}"
            f" ({_line(correction.get('reason') or '-')})"
        )
    print_notes(answer)
    return 0


def _mapping(value: Any) -> Mapping[str, Any]:
    """`value` when it is an object of the answer, else an empty one."""
    return value if isinstance(value, Mapping) else {}


def render_would_accept(correction: Mapping[str, Any], sha256: str) -> str:
    """What `accept --apply` would publish: one line a change with its name, action and
    target key, then whether `sha256` is the plan's hash and why the caller may not
    accept when `apply` is not offered."""
    lines = [f"would accept {_line(correction.get('correction_id'))}"]
    for item in correction.get("plan") or []:
        if not isinstance(item, Mapping):
            continue
        target = _mapping(item.get("target"))
        lines.append(
            f"  {_line(item.get('item'))}  {_line(item.get('action'))}"
            f"  {_line(target.get('memory_key') or '-')}"
        )
    if sha256 != correction.get("plan_sha256"):
        lines.append(
            f"--sha256 is not the plan's hash ({_line(correction.get('plan_sha256') or '-')});"
            " read the plan again"
        )
    if "apply" not in (correction.get("actions") or []):
        why = (correction.get("action_reasons") or {}).get("apply") or "-"
        lines.append(f"you may not accept this plan: {_line(why)}")
    return "\n".join([*lines, APPLY_HINT])


def _applied(key: Any, outcome: Mapping[str, Any]) -> str:
    """What an applied item published: a procedure's key with its revision and whether
    it is under test, a definition's with its version and `(promoted)`, any other row's
    with its version."""
    if outcome.get("memory_key"):
        under_test = " (under test)" if outcome.get("under_test") else ""
        return (
            f"{_line(outcome['memory_key'])} revision {_line(outcome.get('revision'))}{under_test}"
        )
    if outcome.get("promoted"):
        return f"{_line(key or '-')} v{_line(outcome.get('version_text'))} (promoted)"
    return f"{_line(key or '-')} at version {_line(outcome.get('version_text'))}"


def _outcome_lines(correction: Mapping[str, Any], outcomes: Any) -> list[str]:
    """One line an item an accept reached, in the order served: its name, its state and
    what it published for an applied one, else the write's code with the reason in
    brackets. The key of an applied row is its plan item's."""
    keys = {
        item.get("item"): _mapping(item.get("target")).get("memory_key")
        for item in correction.get("plan") or []
        if isinstance(item, Mapping)
    }
    lines = []
    for outcome in outcomes or []:
        if not isinstance(outcome, Mapping):
            continue
        name = outcome.get("item")
        if outcome.get("state") == "applied":
            detail = _applied(keys.get(name), outcome)
        else:
            reason = f" ({_line(outcome.get('reason'))})" if outcome.get("reason") else ""
            detail = f"{_line(outcome.get('code') or '-')}{reason}"
        lines.append(f"{_line(name)}  {_line(outcome.get('state'))}  {detail}")
    return lines


def render_accepted(answer: Mapping[str, Any]) -> str:
    """One line an item the accept reached, `applied` with what it published or
    `refused` with the write's code, one line a report the plan resolves, then the
    plan's state with its counts."""
    correction = _mapping(answer.get("correction"))
    lines = _outcome_lines(correction, answer.get("outcomes"))
    lines += _report_lines(answer.get("reports"))
    lines.append(f"plan state: {_plan(correction)}")
    return "\n".join(lines)


def _accept(args: argparse.Namespace, base_url: str | None) -> int:
    """What would be published, read from the correction, or with `--apply` the accept."""
    if args.dry_run:
        answer = asyncio.run(_call(args, base_url, GET_OP, {"correction_id": args.correction_id}))
        correction = answer.get("correction")
        if not answer.get("found") or not isinstance(correction, Mapping):
            print_notes(answer)
            print(
                "loom corrections accept: no correction you can read has this id", file=sys.stderr
            )
            return 1
        if args.json:
            # The hint goes to stderr, so stdout holds the JSON alone.
            print(json.dumps(answer, indent=2, default=str))
            print(APPLY_HINT, file=sys.stderr)
        else:
            print(render_would_accept(correction, args.sha256))
            print_notes(answer)
        return 0
    body = {"correction_id": args.correction_id, "approved_sha256": args.sha256}
    answer = asyncio.run(_call(args, base_url, APPLY_OP, body))
    print(json.dumps(answer, indent=2, default=str) if args.json else render_accepted(answer))
    if not args.json:
        print_notes(answer)
    correction = answer.get("correction") or {}
    return 0 if correction.get("plan_state") == "applied" else 1


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom corrections <action>`; a request that fails raises, as every command's does."""
    if args.action == "list":
        return _list(args, base_url)
    if args.action == "show":
        return _show(args, base_url)
    if args.action == "accept":
        return _accept(args, base_url)
    return _cancel(args, base_url)
