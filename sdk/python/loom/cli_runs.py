"""`loom runs`: your active runs in the namespaces you read with their state and
worktree, the runs of a pull request, one run whole, a namespace's runs, a grade on a
closed run, and a run's memory credit taken back.

  loom runs
  loom runs --all --state waiting
  loom runs --watch
  loom runs --pr 812 --repo github.com/acme/api
  loom runs show cc-1a2b3c4d
  loom runs show .
  loom runs show <run_id> --namespace team --served
  loom runs list --namespace team
  loom runs list --namespace team --status failed --agent support -q deploy
  loom runs list --namespace team grade=ungraded
  loom runs list --namespace team --served-key docs/runbook.md --served-kind document
  loom runs grade <run_id> pass --namespace team --reason "The fix held." \\
      --ref https://ci.example.com/builds/4821
  loom runs retract-credit <run_id> --namespace team
  loom runs retract-credit <run_id> --namespace team --apply
  loom runs retract-credit --namespace team --since 2030-01-01T00:00:00Z

A run is one agent execution: its goal, what it relied on and wrote, its cost and, after
it closed, a grade that says whether its result held up. While it is active, a run whose
client reports live state, as the coding-agent plugins and the SDK's run scope do, has a
state: working, waiting on a person, stuck, or no live status.

`loom runs` alone lists your active runs in the namespaces you read: every namespace you
can read that can hold runs, at most 20, your token's first namespace, then the rest by
name. `--namespace`, which repeats, names them instead; one you cannot read is left out
and named on standard error. The runs are grouped by repository, one row a run: the
start of its id that `show` takes, its worktree, its state with the time it names, its
client, its branch and its checks. On a terminal the rows are cut to its width, and
CLIENT is left out below 100 columns. Under them, a line a repository says how many runs
of others it holds; `--all` lists them too, each with its person, and a run of another
namespace whose presence alone you see says "Details hidden". `--state` keeps the runs
in the states named: `waiting`, `stuck`, `working`, `unknown`, or `closed` for the runs
closed in the last hour. `--repo` keeps the runs in one repository.

`--pr N` lists every run linked to that pull request, open or merged, closed in the last
30 days included, in the repository `--repo` names or, in a checkout, its origin's.

`--watch` lists again every `--interval` seconds (default 10, at least 5) until Ctrl-C:
on a terminal drawn in place under the time of the poll; piped, each list after a `---`
line with its time; with `--json`, one answer a line. A poll that cannot reach Loom, times
out or is answered 429 or 5xx keeps the last list, says so with the error on standard
error and tries again, waiting twice as long after each failure in a row, up to a minute
or `--interval`. After the first list, a poll answered by a server that does not serve
`run.active` or a field the list sends, as an older one can during an upgrade, is such a
failure too.

`show` prints one run as `run.get` reads it. RUN is its id; the start of its id, 4
characters or more, as `loom runs` prints it, matched against the runs the namespaces
read hold, active or closed in the last day; or `.` or a directory, for your active run
whose worktree holds it. A start of a longer id names the run it opened on standard
error. An id no run there starts with is read in `--namespace`, else in your token's
first namespace, then in the other namespaces read. It prints the run's goal, its state,
whose run it is, its client, branch and worktree, and on your own run who sees it; its
status, agent, session, user, start and close, environment, model and consumer; its
summary, checks, requirements, commits and pull requests, the files and symbols it
changed, the decisions recorded under it and the questions it asked; then its grade, the
memories it relied on and wrote, its turns, cost and budget, its metadata, and its
request, expected outcome and response. A part the server does not answer is left out.
With `--served` it also prints what the run was served, by kind, as `run.reliance` lists
it: each item's key and state. `loom history run` prints the revisions and the text a
run was served and what one request served, and with `--fail-incomplete` exits 3 on an
incomplete answer.

The options of the listing (`--repo`, `--state`, `--all`, `--pr`, `--watch` and
`--interval`) go with `loom runs` alone. `list`, `grade` and `retract-credit` act in the
`--namespace` they name. `list` and `show` need the viewer role. `grade` and
`retract-credit` need the writer role and are audited.

`list` prints one line a run, as `run.list` lists them: its id, its status, its agent,
when it started, its grade (`-` for none) and its goal. It reads every agent's runs
unless `--agent` names one. `--status`, `--session` and `-q` (text in the goal, the run
id or the agent) filter it, and `--served-key` lists only the runs that were served one
item: a memory key, or with `--served-kind` a document's address or a skill's name. The
last line then says what the read receipts cover. Every other field of `run.list` is
given as `name=value` after the flags, as `loom call` writes them (`grade=ungraded`,
`order_by=duration_desc`, `offset=50`); `loom call run.list --help` lists them. A field
a flag set is not given again as `name=value`. When more runs match than the page holds,
a line names the `offset=` of the next page.

A status of `completed (idle-closed)` is a run Loom closed when it went quiet: the agent
reported no outcome. `--status completed` lists such runs too.

`grade` records `pass` or `fail` on a closed run. It writes at once and replaces an
earlier grade. `--source` says who graded (default: the subject of your token),
`--reason` why and `--ref` what the grade rests on. Every closed run of a session is
graded by `loom call run.grade session_id=<id> grade=pass`.

`retract-credit` cancels the usage credit a run gave the memories it relied on: your own
labels on the run, or every principal's when you administer the namespace. With `--since`
(and `--until`) in place of a run it cancels your own labels credited in that window, at
most 30 days long. It is a dry run until `--apply`: without it the command prints the
counts `--apply` would cancel and writes nothing.

`--json` prints the operation's answer; `show --served` prints the run's answer with what
it was served under the key `served`.

`loom runs` alone exits 0 when it printed a list, an empty one included, and 2 when it
could not run: a usage error, a refusal of the server, a server out of reach, or a server
that does not serve `run.active` or a field the list sends. Under `--watch`, Ctrl-C exits
0, and only a refusal a retry cannot fix ends it, a refused token included, with exit 2.

The actions exit 0 when a listing was printed, also an empty one, when a run was printed,
when a grade was written or was already held, and when a dry run or a retraction was
printed. Exit 1 when no run you can read has the id, when no active run of yours is in
the directory `show` names, when the run is still active, when the server did not read
`--served-key`, and when the server refused the call or the call failed. Exit 2 for a
usage error, before any request, for a start of an id that several runs share, and for
`show .` against a server that does not serve `run.active`.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from loom import cli_fields, cli_output, cli_run_ref, cli_runs_active
from loom.cli_apply import add_apply_flags
from loom.cli_curator import _line, _session, _session_options
from loom.cli_docs import Stop
from loom.cli_person import (
    LINK_SOURCE_WORDS,
    PENDING_CAUSE_WORDS,
    SECTION_EMPTY,
    UNREAD_QUESTION,
    ago,
    answered_via_words,
    day_text,
    person_name,
    person_session,
)
from loom.cli_reports import _given, _scope, _table
from loom.cli_run_words import (
    check_phrase,
    person,
    short_home,
    state_text,
    summary_empty,
    visible_to_line,
)
from loom.questions import OPEN_STATUSES
from loom.run import _require_coverage

LIST_OP = "run.list"
GET_OP = "run.get"
RELIANCE_OP = "run.reliance"
GRADE_OP = "run.grade"
RETRACT_OP = "run.retract_credit"

STATUSES = ("active", "completed", "failed", "cancelled")
SERVED_KINDS = ("memory", "document", "skill")
GRADES = ("pass", "fail")
# The cells a text listing prints, with the metadata that tells an idle close. A name
# joins them only when the last release serves it: the op refuses a field it lacks.
LIST_FIELDS = ("run_id", "status", "agent", "started_at", "grade", "goal", "metadata")
# The most characters of a goal a list line holds.
GOAL_CHARS = 60
# The most memory keys `show` names on one line.
KEYS_SHOWN = 20
# The most characters of a metadata value `show` prints.
VALUE_CHARS = 120
# The longest source `run.grade` takes.
SOURCE_CHARS = 64
DRY_RUN_HINT = "dry run: nothing was retracted; re-run with --apply to retract it"
# Where `show` keeps its `--namespace`s: argparse sets an action's values over the
# command's, so the two lists are kept apart and joined in `run`.
_NAMESPACES_AFTER = "namespace_after_action"


def _options(p: argparse.ArgumentParser, *, on_action: bool) -> None:
    """`--json` and the session's options. An action repeats them with no default, so a
    value given before the action (`loom runs --org acme list`) stands."""
    keywords: dict[str, Any] = {"default": argparse.SUPPRESS} if on_action else {}
    p.add_argument("--json", action="store_true", help="print the operation's answer", **keywords)
    _session_options(p, **keywords)


def _fleet_namespaces(p: argparse.ArgumentParser, *, on_action: bool) -> None:
    """`--namespace` where it names the namespaces read: `loom runs` alone and `show`."""
    keywords: dict[str, Any] = {"default": argparse.SUPPRESS} if on_action else {}
    p.add_argument(
        "--namespace",
        action="append",
        dest=_NAMESPACES_AFTER if on_action else "namespace",
        metavar="NS",
        help="read this namespace's runs (repeatable; default: every namespace you read that "
        "can hold runs, at most 20)",
        **keywords,
    )


def _action(actions: Any, name: str, help: str) -> argparse.ArgumentParser:
    p: argparse.ArgumentParser = actions.add_parser(
        name,
        help=help,
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    _options(p, on_action=True)
    return p


def _subcommand(actions: Any, name: str, help: str) -> argparse.ArgumentParser:
    """An action of one namespace, with the options every one takes."""
    p = _action(actions, name, help)
    p.add_argument("--namespace", required=True, metavar="NS", help="the namespace of the runs")
    return p


def _list_parser(actions: Any) -> None:
    p = _subcommand(actions, "list", "the runs, one line each")
    p.set_defaults(tokens_op=LIST_OP)
    p.add_argument("--status", choices=STATUSES, help="list only the runs in this status")
    p.add_argument(
        "--agent", metavar="A", help="list only this agent's runs (default: every agent's)"
    )
    p.add_argument(
        "--session", dest="session_id", metavar="ID", help="list only this session's runs"
    )
    p.add_argument(
        "-q",
        metavar="TEXT",
        help="list only the runs whose goal, run id or agent holds this text, in any case",
    )
    p.add_argument(
        "--served-key", metavar="KEY", help="list only the runs that were served this item"
    )
    p.add_argument(
        "--served-kind", choices=SERVED_KINDS, help="what --served-key names (default: memory)"
    )
    p.add_argument(
        "--limit", type=int, metavar="N", help="list at most N (default: the operation's)"
    )


def _show_parser(actions: Any) -> None:
    p = _action(actions, "show", "one run: its state, code, checks, decisions, grade and figures")
    _fleet_namespaces(p, on_action=True)
    p.add_argument(
        "run_id",
        metavar="RUN",
        help="the run's id, the start of it that `loom runs` prints, or . or a directory for "
        "your active run there",
    )
    p.add_argument(
        "--served", action="store_true", help="also print what the run was served, by kind"
    )


def _grade_parser(actions: Any) -> None:
    p = _subcommand(actions, "grade", "record whether a closed run's result held up")
    p.add_argument("run_id", metavar="RUN_ID", help="the run's id")
    p.add_argument("grade", choices=GRADES, help="the verdict")
    p.add_argument(
        "--source", metavar="TEXT", help="who graded (default: the subject of your token)"
    )
    p.add_argument("--reason", metavar="TEXT", help="why, stored with the run")
    p.add_argument("--ref", metavar="URL", help="what the grade rests on, stored with the run")


def _retract_parser(actions: Any) -> None:
    p = _subcommand(
        actions,
        "retract-credit",
        "cancel the usage credit of a run or of a window; a dry run without --apply",
    )
    p.add_argument("run_id", nargs="?", metavar="RUN_ID", help="the run whose credit to cancel")
    p.add_argument(
        "--since",
        metavar="T",
        help="in place of a run: cancel your own labels credited at or after this time",
    )
    p.add_argument(
        "--until", metavar="T", help="with --since: the end of the window (default: now)"
    )
    add_apply_flags(
        p, sends="retract the credit", dry_run="count what --apply would retract, write nothing"
    )


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "runs",
        help="show your active runs, the runs of a PR or one run; list a namespace's runs, "
        "grade a closed run and retract a run's credit",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    # `loom runs` alone lists the active runs, so the listing's options are the command's.
    _fleet_namespaces(p, on_action=False)
    cli_runs_active.add_options(p)
    _options(p, on_action=False)
    actions = p.add_subparsers(dest="action", metavar="{list,show,grade,retract-credit}")
    _list_parser(actions)
    _show_parser(actions)
    _grade_parser(actions)
    _retract_parser(actions)


def status_text(run: Mapping[str, Any]) -> str:
    """A run's status on one line, `-` for none, with ` (idle-closed)` after a
    `completed` Loom wrote itself: a session's own run (`metadata.implicit`) or a run no
    request named for the idle window (`metadata.closed_by`). The agent reported no
    outcome for either."""
    status = _line(run.get("status") or "-")
    metadata = run.get("metadata")
    if run.get("status") != "completed" or not isinstance(metadata, Mapping):
        return status
    idle = metadata.get("implicit") is True or metadata.get("closed_by") == "idle"
    return f"{status} (idle-closed)" if idle else status


def _cut(text: str, chars: int) -> str:
    """`text`, or its first `chars` characters and `…` when it is longer."""
    return text if len(text) <= chars else f"{text[:chars]}…"


def _number(value: object) -> float:
    """`value` when it is a number, else 0: an answer may lack the field."""
    return value if isinstance(value, (int, float)) and not isinstance(value, bool) else 0


def _summary(answer: Mapping[str, Any]) -> list[str]:
    """The sentence of the answer's coverage, when it carries one."""
    coverage = answer.get("coverage")
    if not isinstance(coverage, Mapping) or not coverage.get("summary"):
        return []
    return [_line(coverage["summary"])]


def _cells(run: Mapping[str, Any]) -> tuple[str, ...]:
    return (
        _line(run.get("run_id") or "-"),
        status_text(run),
        _line(run.get("agent") or "-"),
        _line(run.get("started_at") or "-"),
        _line(run.get("grade") or "-"),
        _line(_cut(str(run.get("goal") or "-"), GOAL_CHARS)),
    )


def render_list(answer: Mapping[str, Any], *, offset: int = 0) -> list[str]:
    """The listing as lines: one a run, then the offset of the next page when more match
    than the `offset` runs skipped and the ones listed, then the coverage sentence of a
    list by a served item."""
    runs = [r for r in answer.get("runs") or [] if isinstance(r, Mapping)]
    lines = _table([_cells(r) for r in runs]) if runs else []
    shown = offset + len(runs)
    more = _number(answer.get("total")) - shown
    if not runs:
        lines.append("No run in this namespace matches the filters.")
    elif answer.get("total") is None:
        # A full page after the first carries no count.
        lines.append(f"more may match: add offset={shown} for the next page")
    if more > 0:
        lines.append(f"{more} more match: add offset={shown} for the next page")
    return [*lines, *_summary(answer)]


def _fact(label: str, value: object) -> str:
    """One labelled line of `show`, its value on one terminal line."""
    return f"  {label:<16}{_line(value)}"


def _facts(row: Mapping[str, Any], labelled: Sequence[tuple[str, str]]) -> list[str]:
    """One line for each `(label, field)` the row holds a value for."""
    return [_fact(label, row[name]) for label, name in labelled if row.get(name)]


def _text_lines(label: str, text: object) -> list[str]:
    """A label with the lines of a text under it; nothing for no text."""
    if not text:
        return []
    return [f"  {label}", *(f"    {_line(row)}" for row in str(text).splitlines())]


def _keys(keys: object) -> str:
    """How many keys, then the first `KEYS_SHOWN` of them and how many it leaves out."""
    held = [str(key) for key in keys] if isinstance(keys, list) else []
    if not held:
        return "0"
    more = f" and {len(held) - KEYS_SHOWN} more" if len(held) > KEYS_SHOWN else ""
    return f"{len(held)}: {', '.join(held[:KEYS_SHOWN])}{more}"


def _names_one(value: object) -> bool:
    """Whether a run's session or user id names one: `-` is the wire's "none"."""
    return value not in (None, "", "-")


def _head_lines(answer: Mapping[str, Any], run: Mapping[str, Any], now: float) -> list[str]:
    """Who runs what, where and when: the goal, the live state with whose run it is and
    where it runs, then status, agent, session, user, the two times and the client."""
    lines = _facts(run, [("goal", "goal")]) + _state_lines(answer, run, now)
    lines += [_fact("status", status_text(run)), _fact("agent", run.get("agent") or "-")]
    scoped = (("session", "session_id"), ("user", "user_id"))
    lines += [_fact(label, run[name]) for label, name in scoped if _names_one(run.get(name))]
    lines.append(_fact("started", run.get("started_at") or "-"))
    if run.get("completed_at"):
        timed = _number(run.get("duration_ms")) > 0
        took = f", took {run['duration_ms']} ms" if timed else ""
        lines.append(_fact("completed", f"{run['completed_at']}{took}"))
    return lines + _facts(
        run, [("environment", "environment"), ("model", "model"), ("consumer", "consumer")]
    )


def _state_lines(answer: Mapping[str, Any], run: Mapping[str, Any], now: float) -> list[str]:
    """The run's state in words with the time it names, whose run it is, its client,
    branch and worktree and, on your own run, who sees it. Nothing for a run with no live
    state: an MCP session's, a curator's, or one a server without it read."""
    state = _state(answer)
    if not state:
        return []
    own = answer.get("own") is True
    facts = {**state, "started_at": run.get("started_at"), "checks": _rows(answer, "checks")}
    lines = [_fact("state", state_text(facts, own=own, now=now))]
    if whose := person(str(state.get("actor") or ""), own=own):
        lines.append(_fact("person", whose))
    lines += _facts(state, [("client", "client"), ("branch", "branch")])
    if answer.get("cwd"):
        lines.append(_fact("worktree", short_home(str(answer["cwd"]))))
    if seen := visible_to_line(_rows(answer, "visible_to")):
        lines.append(_fact("visible to", seen))
    return lines


def _state(answer: Mapping[str, Any]) -> Mapping[str, Any]:
    """The run's live state; empty for a run with none."""
    state = answer.get("state")
    return state if isinstance(state, Mapping) else {}


def _rows(answer: Mapping[str, Any], name: str) -> list[Mapping[str, Any]]:
    """The objects of the answer's list `name`; none when the answer lacks it."""
    held = answer.get(name)
    return [row for row in held if isinstance(row, Mapping)] if isinstance(held, list) else []


def _section(label: str, lines: Sequence[str], empty: str) -> list[str]:
    """A section of `show`: its label, then its lines, or `empty` when it has none."""
    return [f"  {label}", *(lines or [f"    {empty}"])]


def _summary_lines(answer: Mapping[str, Any], run: Mapping[str, Any]) -> list[str]:
    """What the run did and dropped; a run with no summary says why it has none."""
    if "summary" not in answer:
        return []
    summary = answer["summary"] if isinstance(answer["summary"], Mapping) else {}
    lines = [f"    {_line(text)}" for text in str(summary.get("done") or "").splitlines()]
    lines += [f"    dropped: {_line(item)}" for item in summary.get("dropped") or []]
    client = str(_state(answer).get("client") or run.get("environment") or "")
    return _section("summary", lines, summary_empty(str(run.get("status") or ""), client))


def _check_lines(answer: Mapping[str, Any], now: float) -> list[str]:
    """Each check name's newest result, its streak and when it last ran."""
    if "checks" not in answer:
        return []
    lines = [
        f"    {_line(check_phrase(c))}, last ran {ago(c.get('last_ran_at'), now=now)}"
        for c in _rows(answer, "checks")
    ]
    return _section("checks", lines, SECTION_EMPTY["checks"])


def _requirement_lines(answer: Mapping[str, Any]) -> list[str]:
    """Each requirement the run was given, covered or not by a passing check."""
    if "requirements" not in answer:
        return []
    lines = []
    for req in _rows(answer, "requirements"):
        covered = "covered" if req.get("covered") else "no passing check"
        text = f": {req['text']}" if req.get("text") else ""
        lines.append(f"    {_line(req.get('id'))} {covered}{_line(text)}")
    return _section("requirements", lines, SECTION_EMPTY["requirements"])


def _code_lines(answer: Mapping[str, Any]) -> list[str]:
    """The run's pull requests, merged or open, and its commits, each with its pull
    request and how it was linked, or why it is not linked yet."""
    code = answer.get("code")
    if not isinstance(code, Mapping):
        return []
    lines = []
    for pr in _rows(code, "prs"):
        merged = day_text(pr.get("merged_at")) if pr.get("merged") else ""
        how = LINK_SOURCE_WORDS.get(str(pr.get("source") or ""), "")
        said = [f"merged {merged}" if merged else "merged" if pr.get("merged") else "open", how]
        lines.append(f"    PR #{pr.get('pr_number')} " + ", ".join(w for w in said if w))
    pending = {(p.get("repo_id"), p.get("sha")): p.get("cause") for p in _rows(code, "pending")}
    for c in _rows(code, "commits"):
        cause = pending.get((c.get("repo_id"), c.get("sha")))
        said = [
            str(c.get("sha") or "")[:7],
            _line(c.get("subject") or ""),
            _line(c.get("branch") or ""),
        ]
        lines.append("    " + "  ".join(w for w in [*said, _linked(c, cause)] if w))
    return _section("commits and PRs", lines, SECTION_EMPTY["code"])


def _linked(commit: Mapping[str, Any], cause: object) -> str:
    """How a commit reached its pull request ("PR #812 by branch"), "pushed to trunk", or
    why it is pending."""
    if commit.get("state") == "linked":
        how = LINK_SOURCE_WORDS.get(str(commit.get("source") or ""), "")
        return f"PR #{commit.get('pr_number')} {how}".rstrip()
    if commit.get("state") == "direct":
        return LINK_SOURCE_WORDS["direct"]
    return PENDING_CAUSE_WORDS.get(str(cause or ""), "")


def _intent_lines(answer: Mapping[str, Any], now: float) -> list[str]:
    """The files and symbols the run edited or declared, with when it last reported each.
    A radius row is another file, one that calls a symbol the run changes: not the run's."""
    if "intents" not in answer:
        return []
    lines = [
        f"    {_line(i.get('symbol') or i.get('path'))}  {_line(i.get('source'))}, last "
        f"{ago(i.get('last_seen'), now=now)}"
        for i in _rows(answer, "intents")
        if i.get("kind") != "radius"
    ]
    expired = answer.get("intents_expired") is True
    return _section("intents", lines, SECTION_EMPTY["intents_expired" if expired else "intents"])


def _decision_lines(answer: Mapping[str, Any]) -> list[str]:
    """Each decision recorded under the run, its alternatives and how it was answered."""
    if "decisions" not in answer:
        return []
    lines = []
    for d in _rows(answer, "decisions"):
        lines.append(f"    {_line(d.get('outcome') or d.get('scenario') or d.get('memory_key'))}")
        if alternatives := d.get("alternatives"):
            lines.append(f"      alternatives: {_line('; '.join(map(str, alternatives)))}")
        maker = person(str(d.get("decision_maker") or ""), own=False)
        if maker and d.get("run_id"):
            maker = f"{maker}, run {d['run_id']}"
        if via := answered_via_words(str(d.get("answered_via") or ""), maker):
            lines.append(f"      {_line(via)}")
    return _section("decisions", lines, SECTION_EMPTY["decisions"])


def _question_lines(answer: Mapping[str, Any], now: float) -> list[str]:
    """Each question the run asked: its status, when it was asked, whom it is for and its
    answer. A run waiting on questions none of which you read says so."""
    if "questions" not in answer:
        return []
    asked = _rows(answer, "questions")
    lines = []
    waiting = any(q.get("status") in OPEN_STATUSES for q in asked)
    if _state(answer).get("reason") == "question" and not waiting:
        lines.append(f"    {UNREAD_QUESTION}")
    for q in asked:
        addressed = str(q.get("addressed_to") or "")
        whom = f"for {person_name(addressed)}" if addressed else "for anyone"
        status = str(q.get("status") or "").replace("_", " ")
        lines.append(f"    {_line(q.get('title'))}")
        lines.append(
            f"      {_line(status)}, asked {ago(q.get('asked_at'), now=now)}, {_line(whom)}"
        )
        # An answered question carries its answer, and a settled one the decision's.
        if isinstance(given := q.get("answer"), Mapping):
            how = answered_via_words(str(given.get("answered_via") or ""))
            said = ", ".join(
                _line(w) for w in (given.get("label") or given.get("choice"), how) if w
            )
            if said:
                lines.append(f"      answer: {said}")
    return _section("questions", lines, SECTION_EMPTY["questions"])


def _grade_lines(run: Mapping[str, Any]) -> list[str]:
    """The grade with who gave it and when, its reason and what it rests on."""
    if not run.get("grade"):
        return [_fact("grade", "not graded")]
    by = f" by {run['grade_source']}" if run.get("grade_source") else ""
    at = f" at {run['graded_at']}" if run.get("graded_at") else ""
    stated = [("grade reason", "grade_reason"), ("grade ref", "grade_ref")]
    return [_fact("grade", f"{run['grade']}{by}{at}"), *_facts(run, stated)]


def _figure_lines(answer: Mapping[str, Any], run: Mapping[str, Any]) -> list[str]:
    """What the run relied on, wrote, recalled and observed, then its turns, cost, time
    and budget. Turns and cost are a session's: a run that names none has neither."""
    recalled = _number(answer.get("recalled", -1))
    lines = [
        _fact("relied on", _keys(run.get("memories_used"))),
        _fact("wrote", _keys(run.get("memories_written"))),
        _fact("recalled", "not recorded" if recalled < 0 else recalled),
        _fact("observations", _number(answer.get("observations"))),
    ]
    if _names_one(run.get("session_id")):
        unpriced = _number(answer.get("unpriced_turns"))
        noted = f" ({unpriced} unpriced)" if unpriced > 0 else ""
        lines.append(_fact("turns", f"{_number(answer.get('turns'))}{noted}"))
        lines.append(_fact("cost", f"${_number(answer.get('cost_usd')):.4f}"))
    else:
        lines.append(_fact("turns", "no session"))
    lines.append(_fact("elapsed", f"{_number(answer.get('elapsed_seconds'))} s"))
    usd, seconds = _number(run.get("budget_usd")), _number(run.get("budget_seconds"))
    if usd > 0 or seconds > 0:
        lines.append(_fact("budget", f"${usd:.4f}, {seconds} s"))
    over = answer.get("over_budget")
    if isinstance(over, list) and over:
        lines.append(_fact("over budget", ", ".join(map(str, over))))
    return lines


def _metadata_lines(run: Mapping[str, Any]) -> list[str]:
    """The run's metadata, one line a key in sorted order, each value as JSON."""
    metadata = run.get("metadata")
    if not isinstance(metadata, Mapping) or not metadata:
        return []
    values = {str(key): json.dumps(value, default=str) for key, value in metadata.items()}
    shown = (f"    {_line(key)}  {_line(_cut(values[key], VALUE_CHARS))}" for key in sorted(values))
    return ["  metadata", *shown]


def render_run(answer: Mapping[str, Any], *, now: float | None = None) -> list[str]:
    """One run as lines: its id, then who runs what, where and when; its summary, checks,
    requirements, commits and pull requests, intents, decisions and questions, each as
    far as the answer carries it; its grade, its figures, its metadata, and its request,
    expected outcome and response. Times are told against `now` (the clock for None)."""
    run: Mapping[str, Any] = answer["run"]
    at = cli_runs_active.clock().timestamp() if now is None else now
    return [
        _line(run.get("run_id") or "-"),
        *_head_lines(answer, run, at),
        *_summary_lines(answer, run),
        *_check_lines(answer, at),
        *_requirement_lines(answer),
        *_code_lines(answer),
        *_intent_lines(answer, at),
        *_decision_lines(answer),
        *_question_lines(answer, at),
        *_grade_lines(run),
        *_figure_lines(answer, run),
        *_metadata_lines(run),
        *_text_lines("request", run.get("user_request")),
        *_text_lines("expected outcome", run.get("expected_outcome")),
        *_text_lines("response", run.get("final_response")),
    ]


def _served_item(item: Mapping[str, Any]) -> str:
    reported = item.get("reported_version")
    version = f"  reported version {_line(reported)}" if reported else ""
    return f"      {_line(item.get('key') or '-')}  {_line(item.get('state') or '-')}{version}"


def render_served(served: Mapping[str, Any], command: str) -> list[str]:
    """What a run was served as lines: its items by kind, in the answer's order inside a
    kind, then whether the list is cut and what it covers, then the `command` that
    prints the revisions and the text."""
    items = [i for i in served.get("items") or [] if isinstance(i, Mapping)]
    # The kinds this build knows first; one it does not know after them.
    by_kind: dict[str, list[Mapping[str, Any]]] = {kind: [] for kind in SERVED_KINDS}
    for item in items:
        by_kind.setdefault(str(item.get("kind") or "-"), []).append(item)
    lines = ["  served"]
    for kind, held in by_kind.items():
        if held:
            lines.append(f"    {_line(kind)} ({len(held)})")
            lines += [_served_item(item) for item in held]
    if not items:
        lines.append("    no item is recorded")
    if served.get("truncated"):
        lines.append(f"    the list is cut: {command} --key KEY reaches an item it left out")
    lines += [f"    {sentence}" for sentence in _summary(served)]
    return [*lines, f"  revisions and text: {command} --content"]


def _print(args: argparse.Namespace, shown: object, lines: Sequence[str], *answers: object) -> int:
    """Print what a command answers and exit 0: with `--json`, `shown`; else `lines`,
    then on standard error what the server did not apply and what each of `answers` is
    missing."""
    if args.json:
        print(json.dumps(shown, indent=2, default=str))
        return 0
    print("\n".join(lines))
    # After the text, and on standard error: a script reads the text alone.
    sys.stdout.flush()
    for answer in answers:
        for note in cli_output.notes(answer):
            print(note, file=sys.stderr)
    return 0


def _call(
    args: argparse.Namespace, base_url: str | None, op: str, body: Mapping[str, Any]
) -> dict[str, Any]:
    """The answer of one call of `op` with the stored session."""

    async def go() -> dict[str, Any]:
        async with _session(args, base_url) as agent:
            answer: dict[str, Any] = await agent.call(op, body)
            return answer

    return asyncio.run(go())


def _list(args: argparse.Namespace, base_url: str | None) -> int:
    flags = {
        **_scope(args),
        "status": args.status,
        "agent": args.agent,
        "session_id": args.session_id,
        "q": args.q,
        "served_key": args.served_key,
        "served_kind": args.served_kind,
        "limit": args.limit,
    }
    body = cli_fields.with_flags(_given(flags), args.token_fields)
    if "served_kind" in body and not body.get("served_key"):
        print("loom runs list: --served-kind goes with --served-key", file=sys.stderr)
        return 2
    # Every agent's runs: the session's own agent would filter the listing to its own.
    body.setdefault("agent", "*")
    if not args.json:
        # The cells the lines print, so the answer carries no request or response text.
        body.setdefault("fields", list(LIST_FIELDS))
    answer = _call(args, base_url, LIST_OP, body)
    # A server that does not read `served_key` answered every run.
    _require_coverage(LIST_OP, body, answer, ("served_key",))
    offset = body.get("offset")
    skipped = offset if isinstance(offset, int) else 0
    return _print(args, answer, render_list(answer, offset=skipped), answer)


async def _read(
    args: argparse.Namespace, base_url: str | None
) -> tuple[str, dict[str, Any], dict[str, Any] | None]:
    """The namespace and the `run.get` answer of the run RUN names, with `--served` its
    `run.reliance` answer, in one session. Raises `Stop` after saying why RUN names
    none."""
    # The session's namespace is the token's first: `--namespace` names what is read.
    session = argparse.Namespace(**{**vars(args), "namespace": None})
    async with person_session(session, base_url) as agent:
        configured = agent.namespace
        fleet = await cli_runs_active.runs_fleet(agent, args.namespace)
        # An id is read where `--namespace` says, else in the token's namespace first.
        order = args.namespace or list(dict.fromkeys([configured, *fleet.namespaces]))
        namespace, answer = await cli_run_ref.resolve_run(agent, fleet, args.run_id, order)
        if not args.served:
            return namespace, answer, None
        body = {"namespace": namespace, "run_id": answer["run"]["run_id"]}
        served: dict[str, Any] = await agent.call(RELIANCE_OP, body)
        return namespace, answer, served


def _show(args: argparse.Namespace, base_url: str | None) -> int:
    # Nothing is printed before both answers are read: a refused read prints no run.
    try:
        namespace, answer, served = asyncio.run(_read(args, base_url))
    except Stop as e:
        return e.code
    if served is None:
        return _print(args, answer, render_run(answer), answer)
    run_id = str(answer["run"]["run_id"])
    words = ["loom", "history", "run", run_id, "--namespace", namespace]
    command = cli_output.printed_command(words, cli_output.session_words(args))
    lines = [*render_run(answer), *render_served(served, command)]
    return _print(args, {**answer, "served": served}, lines, answer, served)


async def _write_grade(
    args: argparse.Namespace, base_url: str | None
) -> tuple[dict[str, Any], str]:
    """The `run.grade` answer and the source sent with it: `--source`, else the subject
    of the session's token cut to what the op takes, else none, which leaves the
    server's default."""
    async with _session(args, base_url) as agent:
        source = args.source
        if source is None:
            claims = agent.transport.token_claims()
            source = ((claims.subject if claims else None) or "")[:SOURCE_CHARS]
        graded = {"run_id": args.run_id, "grade": args.grade, "source": source or None}
        body = _given({**graded, "reason": args.reason, "ref": args.ref})
        answer: dict[str, Any] = await agent.call(GRADE_OP, body)
        return answer, source


def render_graded(answer: Mapping[str, Any], run_id: str, grade: str, source: str) -> list[str]:
    """What a grade wrote: the run with its grade and who gave it, or that it held the
    same grade already, then the memories counted and each proposal the grade decided."""
    lines = []
    if answer.get("graded"):
        by = f" by {_line(source)}" if source else ""
        lines.append(f"graded {grade}: {_line(run_id)}{by}")
    if answer.get("unchanged"):
        lines.append(f"unchanged: {_line(run_id)} already holds this grade, source, reason and ref")
    lines.append(f"  memories counted: {_line(answer.get('memories_counted', 0))}")
    for decided in answer.get("proposals_decided") or []:
        if isinstance(decided, Mapping):
            lines.append(
                f"  proposal {_line(decided.get('memory_key'))}: {_line(decided.get('decision'))},"
                f" {_line(decided.get('passes', 0))} pass, {_line(decided.get('fails', 0))} fail"
            )
    return lines


def _grade(args: argparse.Namespace, base_url: str | None) -> int:
    answer, source = asyncio.run(_write_grade(args, base_url))
    settled = answer.get("graded") or answer.get("unchanged")
    if settled or _number(answer.get("skipped_active")) <= 0:
        return _print(args, answer, render_graded(answer, args.run_id, args.grade, source), answer)
    # The op left the run alone: it grades a run after it closes.
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
        sys.stdout.flush()
    print(
        f"loom runs grade: {_line(args.run_id)} is still active; a run is graded after it closes",
        file=sys.stderr,
    )
    return 1


def render_retracted(answer: Mapping[str, Any], target: str, *, dry_run: bool) -> list[str]:
    """What a retraction cancelled, or what `--apply` would cancel: the `target`, the
    memories whose credit of each kind is cancelled, the events an apply wrote, whether
    more credit is in scope than one call reaches, and for a dry run the hint."""
    lines = [
        f"{'would retract' if dry_run else 'retracted'} {target}",
        _fact("used", answer.get("used_retracted", 0)),
        _fact("evidence", answer.get("evidence_retracted", 0)),
        _fact("harm", answer.get("harm_retracted", 0)),
    ]
    if not dry_run:
        lines.append(_fact("events written", answer.get("events_written", 0)))
    if answer.get("more") and dry_run:
        lines.append("more credit is in scope than one call counts")
    elif answer.get("more"):
        lines.append("more credit is in scope than one call covers: run the command again")
    return [*lines, DRY_RUN_HINT] if dry_run else lines


def _retract(args: argparse.Namespace, base_url: str | None) -> int:
    if args.until and not args.since:
        print("loom runs retract-credit: --until goes with --since", file=sys.stderr)
        return 2
    if bool(args.run_id) == bool(args.since):
        # The op refuses both and neither: no request is sent for either.
        print("loom runs retract-credit: name exactly one of RUN_ID and --since", file=sys.stderr)
        return 2
    window = {"run_id": args.run_id, "since": args.since, "until": args.until}
    # Always sent: without it the op retracts.
    body = {**_given(window), "dry_run": args.dry_run}
    answer = _call(args, base_url, RETRACT_OP, body)
    target = f"the credit of run {_line(args.run_id)}"
    if args.since:
        target = f"your credit from {_line(args.since)} to {_line(args.until or 'now')}"
    code = _print(args, answer, render_retracted(answer, target, dry_run=args.dry_run), answer)
    if args.json and args.dry_run:
        # The hint goes to standard error, so standard output holds the JSON alone.
        print(DRY_RUN_HINT, file=sys.stderr)
    return code


_RUNNERS: Mapping[str, Callable[[argparse.Namespace, str | None], int]] = {
    "list": _list,
    "show": _show,
    "grade": _grade,
    "retract-credit": _retract,
}


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom runs`: alone, the active runs; else `<action>`. An option of the listing
    given with an action, and a field of `list` named by a flag and by a token, are exit 2
    before any request; a request of an action that fails raises, as every command's
    does."""
    if args.action is not None and (given := cli_runs_active.listing_options(args)):
        said = cli_runs_active.TEXT["listing_only"].format(option=given[0])
        print(f"loom runs {args.action}: {said}", file=sys.stderr)
        return 2
    if args.action in (None, "show"):
        # `loom runs --namespace a show RUN --namespace b` reads both.
        args.namespace = [*(args.namespace or ()), *getattr(args, _NAMESPACES_AFTER, ())]
    if args.action is None:
        return cli_runs_active.run(args, base_url)
    try:
        return _RUNNERS[args.action](args, base_url)
    except cli_fields.FieldError as e:
        print(f"loom runs {args.action}: {e}", file=sys.stderr)
        return 2
