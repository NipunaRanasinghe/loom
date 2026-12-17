"""`loom runs` with no action: the active runs of the namespaces a person reads, with
their state, worktree, branch and checks; the runs of a pull request; and a pane that
polls again until Ctrl-C. `runs_fleet` and `active` are the fleet's `run.active` read,
which `loom runs show` matches the start of a run id against too."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from loom import _checkout
from loom.cli_docs import EXIT_FAILED, _escaped, line, refuse_not_applied
from loom.cli_output import login_words, print_note_lines, print_notes, printed_command
from loom.cli_person import TEXT as PERSON_TEXT
from loom.cli_person import (
    person_session,
    refusal,
    refused,
    require_op,
    table,
    terminal_width,
)
from loom.cli_run_words import (
    checks_text,
    person,
    short_home,
    short_run_ids,
    state_text,
    state_words,
)
from loom.errors import (
    AuthInsufficient,
    AuthInvalid,
    BackendUnavailable,
    LoomError,
    NotAppliedError,
)
from loom.fleet import Fleet, read_fleet

if TYPE_CHECKING:
    from loom.agent import Agent

CMD = "runs"
OP = "run.active"
# The most runs one read lists.
LISTED = 200
CLOSED_STATES = ("completed", "failed", "cancelled")
# What `--state` takes: the states as the server names them, and the words a person
# types for them.
STATES: Mapping[str, tuple[str, ...]] = {
    "waiting": ("waiting_on_person",),
    "stuck": ("stuck",),
    "working": ("working",),
    "unknown": ("unknown",),
    "closed": CLOSED_STATES,
    # A completed run reads "Ended", as the dashboard's state filter names it.
    "ended": ("completed",),
    "waiting_on_person": ("waiting_on_person",),
    **{state: (state,) for state in CLOSED_STATES},
}
# How long ago a closed run may have closed and still be listed: the dashboard's window
# for `--state closed`, and the op's longest for a pull request's runs.
CLOSED_WINDOW_S = 3600
PR_WINDOW_S = 2_592_000
# The largest pull request number the op takes.
PR_NUMBER_MAX = 2_147_483_647
# `--watch`: the seconds between polls by default, the fewest and the most; after
# failed polls the wait doubles up to BACKOFF_MAX_S, or `--interval` when it is longer.
INTERVAL_S, INTERVAL_MIN_S, INTERVAL_MAX_S = 10, 5, 3600
BACKOFF_MAX_S = 60
# The terminal width below which the CLIENT column is left out.
CLIENT_WIDTH = 100
# Clears a terminal and puts the cursor at its top: a watched frame is drawn in place.
REDRAW = "\x1b[H\x1b[2J"
# The options of the listing, as typed and as parsed: an action takes none of them.
LISTING_OPTIONS = (
    ("--repo", "repo"),
    ("--state", "state"),
    ("--all", "all"),
    ("--pr", "pr"),
    ("--watch", "watch"),
    ("--interval", "interval"),
)
# Every sentence the command prints of its own, once.
TEXT: Mapping[str, str] = {
    "none": "No active runs in the namespaces you read.",
    "none_yours": "You have no active runs.",
    "none_match": "No active runs match these filters.",
    "none_yours_match": "None of your runs match these filters.",
    "others": "{n} {runs} by others {where}: --all shows them",
    "other_repos": "Other repositories",
    "details_hidden": "Details hidden",
    "more": "More runs match than the {n} read: --namespace, --repo or --state narrows them.",
    "unread": "Could not read {name}",
    "watching": "Loom runs at {at}, every {interval} s (Ctrl-C stops)",
    "unreachable": "Could not reach Loom at {at}; retrying in {wait} s",
    "unreachable_kept": (
        "Could not reach Loom at {at}; showing the list from {last}; retrying in {wait} s"
    ),
    "token_refused": "Loom refused the token; run {login}",
    "interval_alone": "--interval goes with --watch",
    "listing_only": "{option} goes with the listing alone, not with an action",
}


def _pr_number(text: str) -> int:
    value = int(text) if text.isascii() and text.isdecimal() else 0
    if not 1 <= value <= PR_NUMBER_MAX:
        raise argparse.ArgumentTypeError(f"a pull request number, got {text!r}")
    return value


def _interval(text: str) -> int:
    value = int(text) if text.isascii() and text.isdecimal() else 0
    if not INTERVAL_MIN_S <= value <= INTERVAL_MAX_S:
        raise argparse.ArgumentTypeError(
            f"seconds from {INTERVAL_MIN_S} to {INTERVAL_MAX_S}, got {text!r}"
        )
    return value


def add_options(p: argparse.ArgumentParser) -> None:
    """The options of `loom runs` with no action."""
    p.add_argument(
        "--repo",
        metavar="R",
        type=_checkout.without_user_info,
        help="only the runs in this repository: owner/name, host/owner/name, a remote URL or "
        "a code namespace (with --pr, default: the checkout's origin)",
    )
    p.add_argument(
        "--state",
        action="append",
        choices=list(STATES),
        metavar="S",
        help="only the runs in this state, repeatable: waiting, stuck, working, unknown, "
        "closed (the runs closed in the last hour), ended (those that completed), or a "
        "state as the server names it",
    )
    p.add_argument(
        "--all", action="store_true", help="also list other people's runs, each with its person"
    )
    p.add_argument(
        "--pr",
        type=_pr_number,
        metavar="N",
        help="the runs linked to this pull request of the repository, open or merged, closed "
        "in the last 30 days included",
    )
    p.add_argument(
        "--watch",
        action="store_true",
        help="list again every --interval seconds until Ctrl-C, through a server out of reach",
    )
    p.add_argument(
        "--interval",
        type=_interval,
        metavar="SECONDS",
        help=f"with --watch: the seconds between polls, {INTERVAL_MIN_S} to {INTERVAL_MAX_S} "
        f"(default {INTERVAL_S})",
    )


@dataclass(frozen=True, slots=True)
class _Ask:
    """What a listing asks `run.active` for: the repository (`--repo`, or the checkout's
    for `--pr`), the states, and the pull request."""

    repo: str = ""
    states: tuple[str, ...] = ()
    pr: int = 0

    def body(self) -> dict[str, Any]:
        """The keywords of `RunClient.active` besides the namespaces. A closed state lists
        the runs closed in the last hour, and a pull request those of 30 days."""
        closed = any(state in CLOSED_STATES for state in self.states)
        within = PR_WINDOW_S if self.pr else CLOSED_WINDOW_S if closed else 0
        return {
            "repos": [self.repo] if self.repo else None,
            "states": list(self.states) or None,
            "pr_number": self.pr,
            "closed_within_seconds": within,
            "limit": LISTED,
        }


async def runs_fleet(
    agent: Agent,
    only: Sequence[str],
    *,
    transient: Callable[[LoomError], bool] | None = None,
) -> Fleet:
    """The fleet `run.active` reads (`only`, `--namespace`, names it instead; `transient`
    as `read_fleet` takes it). `run.active` reads its body's namespace beside
    `namespaces`, so the agent's namespace is made one of the fleet: the token's when the
    fleet holds it, else the fleet's first."""
    fleet = await read_fleet(agent, agent.namespace, only=only, transient=transient)
    if fleet.namespaces and agent.namespace not in fleet.namespaces:
        agent.namespace = fleet.namespaces[0]
    return fleet


async def active(agent: Agent, fleet: Fleet, **body: Any) -> dict[str, Any]:
    """`run.active` over `fleet`. The transport refuses the call for a body namespace the
    caller does not read, where `namespaces` leaves such a name out: each name of the
    fleet is the body's in turn, the agent's first, until one is not refused, and that
    one stays the agent's for the next call. Raises the last refusal when each is, and
    at once a refusal the server calls retryable, such as a role check that could not
    run: it does not say the caller cannot read the name."""
    names = list(fleet.namespaces)
    first = agent.namespace
    *before, last = [first, *(ns for ns in names if ns != first)]
    for namespace in before:
        agent.namespace = namespace
        try:
            return await agent.run.active(namespaces=names, **body)
        except AuthInsufficient as e:
            if e.retryable:
                raise
    agent.namespace = last
    return await agent.run.active(namespaces=names, **body)


@dataclass(slots=True)
class _Poll:
    """One listing, read as often as a watch asks. `start` checks that the server serves
    `run.active` and reads the fleet (`only`, `--namespace`, names it instead) once."""

    agent: Agent
    ask: _Ask
    only: Sequence[str] = ()
    fleet: Fleet | None = field(default=None, init=False)

    async def start(self, *, again: bool = False) -> int | None:
        """2, said, when the server does not serve `run.active`; else None, the fleet
        read. Raises when the server could not be asked and, with `again` (a watch, which
        asks again), when the membership read failed in a way that can pass: the token's
        namespace alone, read in its place, would hold for the watch's whole life."""
        if (code := await require_op(self.agent, CMD, OP)) is not None:
            return code
        transient = _passing if again else None
        self.fleet = await runs_fleet(self.agent, self.only, transient=transient)
        return None

    async def read(self) -> dict[str, Any]:
        fleet = self.fleet
        if fleet is None or not fleet.namespaces:
            # No namespace the rule keeps: nothing is read.
            return {"runs": [], "truncated": False, "namespaces_read": []}
        body = self.ask.body()
        if self.ask.pr:
            # A pull request's runs carry no presence.
            return await active(self.agent, fleet, **body)
        try:
            return await active(self.agent, fleet, **body, my_repos=True)
        except NotAppliedError as e:
            if "my_repos" not in e.fields:
                raise
        # A server without presence, such as an older replica during a rolling upgrade:
        # this read goes without it, and the next asks for it again.
        return await active(self.agent, fleet, **body)


def clock() -> datetime:
    """Now, on this machine's clock and in its zone."""
    return datetime.now().astimezone()


async def _sleep(seconds: float) -> None:
    await asyncio.sleep(seconds)


def _usage(message: str) -> int:
    print(_escaped(f"loom {CMD}: {message}"), file=sys.stderr)
    return EXIT_FAILED


def _repo(args: argparse.Namespace) -> str | int:
    """The repository the listing names, as `_checkout.repo_reference` sends it: `--repo`,
    else for `--pr` the checkout's origin. The exit code of a usage error instead, for a
    URL that names no repository and for `--pr` with neither."""
    if args.repo:
        try:
            return _checkout.repo_reference(args.repo)
        except ValueError as e:
            return _usage(str(e))
    if not args.pr:
        return ""
    checkout = _checkout.find()
    if checkout is not None and checkout.remote:
        return checkout.remote
    return _usage(_checkout.no_repository(checkout))


def listing_options(args: argparse.Namespace) -> list[str]:
    """The listing's options `args` gives, as typed."""
    return [option for option, name in LISTING_OPTIONS if getattr(args, name, None)]


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom runs` with no action; its exit code."""
    if args.interval is not None and not args.watch:
        return _usage(TEXT["interval_alone"])
    repo = _repo(args)
    if isinstance(repo, int):
        return repo
    states = tuple(dict.fromkeys(s for given in args.state or () for s in STATES[given]))
    ask = _Ask(repo, states, args.pr or 0)
    try:
        return asyncio.run(_run(args, base_url, ask))
    except KeyboardInterrupt:
        return 0


async def _run(args: argparse.Namespace, base_url: str | None, ask: _Ask) -> int:
    # The session's namespace is the token's first: `--namespace` names what is read.
    session = argparse.Namespace(**{**vars(args), "namespace": None})
    try:
        async with person_session(session, base_url) as agent:
            poll = _Poll(agent, ask, args.namespace or ())
            if args.watch:
                return await _watch(args, poll)
            if (code := await poll.start()) is not None:
                return code
            answer = await poll.read()
    except NotAppliedError as e:
        return refuse_not_applied(e.fields, what="listed")
    except LoomError as e:
        return refused(CMD, e)
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
        return 0
    fleet = poll.fleet or Fleet((), 0)
    for text in render(answer, fleet, args, now=clock().timestamp(), width=terminal_width()):
        print(line(text))
    print_note_lines(_unread(answer, fleet))
    print_notes(answer)
    return 0


def _unread(answer: Mapping[str, Any], fleet: Fleet) -> list[str]:
    """A sentence for each namespace of the fleet the answer did not read."""
    if not fleet.namespaces:
        return []
    read = set(answer.get("namespaces_read") or ())
    return [_escaped(TEXT["unread"].format(name=ns)) for ns in fleet.namespaces if ns not in read]


# ---------------------------------------------------------------- the listing


def render(
    answer: Mapping[str, Any], fleet: Fleet, args: argparse.Namespace, *, now: float, width: int
) -> list[str]:
    """The listing: your runs (with `--all` or `--pr`, every run) grouped by repository,
    a table each, cut to `width` (0: never cut); without `--all`, how many runs of others
    each repository holds; then how many namespaces were read. One sentence when there
    is no run to list. A run's short id tells it apart from every run of the answer, a
    run not listed included: `loom runs show` matches it against them all."""
    rows = [r for r in answer.get("runs") or [] if isinstance(r, Mapping)]
    every = bool(args.all or args.pr)
    listed = rows if every else [r for r in rows if r.get("own") is True]
    filtered = bool(args.state or args.repo)
    if not rows:
        if args.pr:
            lines = [PERSON_TEXT["no_readable_run"]]
        else:
            lines = [TEXT["none_match" if filtered else "none"]]
    else:
        shorts = short_run_ids(str(r.get("run_id") or "") for r in rows)
        lines = _groups(listed, shorts, every=every, now=now, width=width)
        lines = lines or [TEXT["none_yours_match" if filtered else "none_yours"]]
        if not every:
            lines += _footers([r for r in rows if r.get("own") is not True])
        if answer.get("truncated"):
            lines.append(TEXT["more"].format(n=len(rows)))
    if note := fleet.note():
        lines.append(note)
    return lines


def _groups(
    rows: Sequence[Mapping[str, Any]],
    shorts: Mapping[str, str],
    *,
    every: bool,
    now: float,
    width: int,
) -> list[str]:
    """`rows` by repository, in the order the server lists them: a line naming the
    repository, then its table; a blank line between two. `shorts` holds each run's
    short id."""
    by_repo: dict[str, list[Mapping[str, Any]]] = {}
    for r in rows:
        by_repo.setdefault(str(r.get("repo") or ""), []).append(r)
    lines: list[str] = []
    for repo, group in by_repo.items():
        if lines:
            lines.append("")
        lines.append(_escaped(repo) if repo else TEXT["other_repos"])
        lines += _table(group, shorts, every=every, now=now, width=width)
    return lines


def _table(
    rows: Sequence[Mapping[str, Any]],
    shorts: Mapping[str, str],
    *,
    every: bool,
    now: float,
    width: int,
) -> list[str]:
    """One group's table. Below CLIENT_WIDTH columns CLIENT is left out; then CHECKS,
    BRANCH, WORKTREE and STATE are cut, in that order, STATE no shorter than the longest
    lead and "…", the words a person scans for."""
    header = [
        "RUN",
        *(["PERSON"] if every else []),
        "WORKTREE",
        "STATE",
        "CLIENT",
        "BRANCH",
        "CHECKS",
    ]
    at = {name: i for i, name in enumerate(header)}
    leads = [state_words(r, own=r.get("own") is True, now=now)[0] for r in rows]
    lead_floor = 1 + max(map(len, leads))
    return table(
        header,
        [_cells(r, shorts, every=every, now=now) for r in rows],
        width=width,
        drop={at["CLIENT"]: CLIENT_WIDTH},
        shrink=(at["CHECKS"], at["BRANCH"], at["WORKTREE"], (at["STATE"], lead_floor)),
    )


def _cells(
    row: Mapping[str, Any], shorts: Mapping[str, str], *, every: bool, now: float
) -> list[str]:
    own = row.get("own") is True
    if row.get("presence_only"):
        worktree = TEXT["details_hidden"]
    else:
        worktree = short_home(str(row["cwd"])) if own and row.get("cwd") else "-"
    checks = [c for c in row.get("checks") or [] if isinstance(c, Mapping)]
    cells = [
        shorts[str(row.get("run_id") or "")],
        *([person(str(row.get("actor") or ""), own=own) or "-"] if every else []),
        worktree,
        state_text(row, own=own, now=now),
        str(row.get("client") or "-"),
        str(row.get("branch") or "-"),
        checks_text(checks) or "-",
    ]
    return [_escaped(cell) for cell in cells]


def _footers(others: Sequence[Mapping[str, Any]]) -> list[str]:
    """How many runs of others each repository holds, in the order the server lists them."""
    counts = Counter(str(r.get("repo") or "") for r in others)
    return [
        _escaped(
            TEXT["others"].format(
                n=n,
                runs="run" if n == 1 else "runs",
                where=f"on {repo}" if repo else "on other repositories",
            )
        )
        for repo, n in counts.items()
    ]


# ---------------------------------------------------------------- --watch


def _passing(err: LoomError) -> bool:
    """Whether a poll's failure can pass by itself: no answer, a timeout, a 429, a 5xx,
    or a refusal the server calls retryable, such as a role check that could not run. A
    refusal a retry cannot fix ends the watch."""
    if isinstance(err, BackendUnavailable) or err.status in (408, 429) or err.status >= 500:
        return True
    return err.retryable


def _retried(err: LoomError, *, listed: bool) -> bool:
    """Whether a watch polls again after a poll failed with `err`: on a failure that can
    pass, and, once it `listed`, on an op or a field the server does not serve, which an
    older replica answers during a rolling upgrade while the next poll may reach a newer
    one. Before the first listing, which follows the check that the server serves the
    op, a server that does not serve them ends the watch."""
    if isinstance(err, NotAppliedError) or err.status == 404:
        return listed
    return _passing(err)


async def _watch(args: argparse.Namespace, poll: _Poll) -> int:
    """Poll every `--interval` seconds and draw each listing until Ctrl-C. A poll that
    fails, the first one's check of the server and read of the fleet included, keeps the
    last listing and says so; the wait doubles after each failure in a row and is
    `--interval` again after the next listing."""
    interval = args.interval or INTERVAL_S
    wait, kept, kept_at, failing = interval, None, "", False
    while True:
        at = clock()
        try:
            if poll.fleet is None and (code := await poll.start(again=True)) is not None:
                return code
            answer = await poll.read()
        except LoomError as e:
            if not _retried(e, listed=kept is not None):
                return _watch_refused(args, e)
            wait = min(wait * 2, max(BACKOFF_MAX_S, interval))
            _failed_frame(args, e, at, kept, kept_at, wait, first=not failing)
            failing = True
        else:
            wait, failing = interval, False
            fleet = poll.fleet or Fleet((), 0)
            kept = render(answer, fleet, args, now=at.timestamp(), width=terminal_width())
            kept_at = f"{at:%H:%M:%S}"
            _frame(args, answer, kept, at, interval, _unread(answer, fleet))
        sys.stdout.flush()
        await _sleep(wait)


def _watch_refused(args: argparse.Namespace, err: LoomError) -> int:
    """End a watch on a refusal a retry cannot fix; 2. A refused token says to sign in
    again; a field the server does not apply is named; any other refusal, a role the
    token lacks included, is the server's."""
    if isinstance(err, NotAppliedError):
        return refuse_not_applied(err.fields, what="listed")
    if isinstance(err, AuthInvalid) or err.status == 401:
        login = printed_command(["loom", "login"], login_words(args))
        print(f"loom {CMD}: {TEXT['token_refused'].format(login=login)}", file=sys.stderr)
        return EXIT_FAILED
    return refused(CMD, err)


def _frame(
    args: argparse.Namespace,
    answer: Mapping[str, Any],
    lines: list[str],
    at: datetime,
    every: int,
    unread: list[str],
) -> None:
    """One listing: with `--json` the answer on one line; on a terminal drawn in place
    under the status line; piped, after a line with its time. Then, on standard error,
    the `unread` namespaces and what the server did not apply or could not read: a
    terminal's next frame clears them, so each frame says them again."""
    if args.json:
        print(json.dumps(answer, separators=(",", ":"), default=str))
        return
    if sys.stdout.isatty():
        status = TEXT["watching"].format(at=f"{at:%H:%M:%S}", interval=every)
        print(REDRAW + status)
    else:
        print(f"--- {at:%H:%M:%S}")
    for text in lines:
        print(line(text))
    sys.stdout.flush()
    print_note_lines(unread)
    print_notes(answer)


def _failed_frame(
    args: argparse.Namespace,
    err: LoomError,
    at: datetime,
    kept: list[str] | None,
    kept_at: str,
    wait: int,
    *,
    first: bool,
) -> None:
    """A poll that failed: with `--json` the error on one line; on a terminal the last
    listing drawn again under the sentence; piped, the sentence after `---`. Then, on
    standard error, the error's message and code: piped, at the `first` failure of a run
    of them; on a terminal at each, since the next frame clears it."""
    if args.json:
        message = str(err.detail.get("message") or err)
        when = at.astimezone(UTC).isoformat()
        print(json.dumps({"error": message, "at": when, "retry_in_s": wait}))
        return
    now = f"{at:%H:%M:%S}"
    if kept is None:
        said = TEXT["unreachable"].format(at=now, wait=wait)
    else:
        said = TEXT["unreachable_kept"].format(at=now, last=kept_at, wait=wait)
    on_terminal = sys.stdout.isatty()
    if on_terminal:
        print(REDRAW + said)
        for text in kept or ():
            print(line(text))
    else:
        print(f"--- {said}")
    if on_terminal or first:
        sys.stdout.flush()
        print(refusal(CMD, err), file=sys.stderr)
