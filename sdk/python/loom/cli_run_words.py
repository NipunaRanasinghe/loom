"""The words of a run a person reads at a terminal: its state, its checks, whose run it
is, where it runs, who sees it and its short id.

The dashboard words a run's state the same way (`stateWords` in
frontend/src/lib/runWords.ts): tests/fixtures/run_words.json holds the sentences, and
tests/unit/test_cli_run_words.py and the dashboard's runWords.test.ts each answer its
cases.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from loom.cli_person import PLUGIN_CLIENTS, SUMMARY_EMPTY, _seconds, ago, person_name

# How long a run with no live signal reads "Starting" before "No live status": a plugin
# begins its run and reports its first state in two posts, and a read may fall between.
STARTING_S = 60
# What a run waits on, by the reason of its `waiting_on_person` state; a reason this build
# does not know reads as none.
_WAITING_DETAIL: Mapping[str, str] = {
    "question": "question, asked",
    "task_blocked": "task blocked",
    "permission": "permission prompt shown",
    "asked_in_session": "question in the session, asked",
    "turn_ended": "replied",
}
# A closed run's lead and detail. A completed run is one its client closed as done, which
# says nothing of whether it succeeded, so it reads "Ended"; a grade says that.
_CLOSED: Mapping[str, tuple[str, str]] = {
    "completed": ("Ended", ""),
    "failed": ("Failed", "ended"),
    "cancelled": ("Cancelled", "ended"),
}
_NO_LIVE_STATUS = "No live status"
_FAILED = frozenset({"fail", "error"})
_PROCESS = "process:"
# A home directory at the start of a path: macOS, Linux, root's, Windows.
_HOME = re.compile(r"^(?:/Users/[^/]+|/home/[^/]+|/root|[A-Za-z]:\\Users\\[^\\]+)(?=$|[/\\])")
# A plugin run's id starts with its client's prefix; its short form keeps 8 characters
# after it, any other run's its first 12.
_PLUGIN_PREFIXES = ("cc-", "cx-")
_PLUGIN_SHORT = 11
_SHORT = 12
_VISIBLE: Mapping[str, str] = {
    "namespace_readers": "readers of {name}",
    "repo_maintainers": "maintainers of {name}",
    "repo_readers": "readers of {name}'s code",
}


def who(actor: str, *, own: bool) -> str:
    """Whom a run's state names: "you" on your own run, a person by name, or "a person"
    for a run a service began (or one whose state names nobody)."""
    if own:
        return "you"
    return person_name(actor) if actor.startswith("human:") else "a person"


def person(actor: str, *, own: bool) -> str:
    """Whose run it is, as a list names them: "you", a person's or a service's name, or
    '' when the run names nobody."""
    return "you" if own else person_name(actor).removeprefix(_PROCESS)


def state_words(row: Mapping[str, Any], *, own: bool, now: float) -> tuple[str, str, object]:
    """A run's state as its lead, its detail and the time the state names (None for
    none), from `run.active`'s row or `run.get`'s state with the run's start and checks."""
    state, reason = str(row.get("state") or ""), str(row.get("reason") or "")
    if state in _CLOSED:
        return *_CLOSED[state], row.get("state_since")
    if state == "working":
        return "Working", "last activity", row.get("last_activity_at")
    if state == "waiting_on_person":
        lead = f"Waiting on {who(str(row.get('actor') or ''), own=own)}"
        return lead, _WAITING_DETAIL.get(reason, ""), row.get("state_since")
    if state == "stuck":
        if reason == "idle":
            return "Stuck", "last activity", row.get("last_activity_at")
        failing = failing_check(row.get("checks") or []) if reason == "repeated_failure" else None
        return "Stuck", check_phrase(failing) if failing else "", None
    if state == "unknown":
        started = _seconds(row.get("started_at"))
        if started is not None and now - started < STARTING_S:
            return "Starting", "", None
        if row.get("client") in PLUGIN_CLIENTS:
            return _NO_LIVE_STATUS, "update the Loom plugin and start a new session", None
        return _NO_LIVE_STATUS, "this client does not report it", None
    # A state this build does not know: its name, read as a lead.
    name = state.replace("_", " ")
    return name[:1].upper() + name[1:], "", None


def state_text(row: Mapping[str, Any], *, own: bool, now: float) -> str:
    """A run's state on one line: its lead, its detail after a colon, and how long ago the
    time it names was ("Waiting on you: permission prompt shown 5 min ago")."""
    lead, detail, at = state_words(row, own=own, now=now)
    text = f"{lead}: {detail}" if detail else lead
    said = ago(at, now=now) if at else "-"
    return text if said == "-" else f"{text} {said}"


def check_phrase(check: Mapping[str, Any]) -> str:
    """A check by its newest result and its streak: "pytest passing", "pytest skipped",
    "pytest failing" or "pytest failing, 3 in a row"."""
    name, latest = check.get("name") or "", check.get("latest")
    if latest == "pass":
        return f"{name} passing"
    if latest == "skipped":
        return f"{name} skipped"
    streak = check.get("streak") or 0
    return f"{name} failing, {streak} in a row" if streak > 1 else f"{name} failing"


def checks_text(checks: Iterable[Mapping[str, Any]]) -> str:
    """A run's checks on one line, one phrase a name, a skipped name left out; '' for none."""
    return "; ".join(check_phrase(c) for c in checks if c.get("latest") != "skipped")


def failing_check(checks: Iterable[Mapping[str, Any]]) -> Mapping[str, Any] | None:
    """The failing check with the longest streak, the most recently run of a tie; None
    when none fails."""
    best: Mapping[str, Any] | None = None
    for c in checks:
        if c.get("latest") not in _FAILED:
            continue
        if best is None or _streak_key(c) > _streak_key(best):
            best = c
    return best


def _streak_key(check: Mapping[str, Any]) -> tuple[int, float]:
    return check.get("streak") or 0, _seconds(check.get("last_ran_at")) or 0.0


def short_run_ids(run_ids: Iterable[str]) -> dict[str, str]:
    """Each run id's short form, as a list prints it and `loom runs show` takes it back:
    `cc-` or `cx-` and the next 8 characters for a plugin's run, else the first 12, one
    character longer at a time for the ids whose short forms the others share."""
    ids = list(dict.fromkeys(run_ids))
    kept = {rid: _PLUGIN_SHORT if rid.startswith(_PLUGIN_PREFIXES) else _SHORT for rid in ids}
    while True:
        by_short: dict[str, list[str]] = {}
        for rid in ids:
            by_short.setdefault(rid[: kept[rid]], []).append(rid)
        shared = [rid for group in by_short.values() if len(group) > 1 for rid in group]
        if not shared:
            return {rid: rid[: kept[rid]] for rid in ids}
        # Distinct ids differ within the longer one's length, so this ends.
        for rid in shared:
            kept[rid] += 1


def short_home(cwd: str) -> str:
    """A worktree path with its home directory written `~`."""
    return _HOME.sub("~", cwd, count=1)


def visible_to_line(entries: Sequence[Mapping[str, Any]]) -> str:
    """Who sees a run: "you, readers of my-team, maintainers of acme/api"; '' for none."""
    parts = []
    for entry in entries:
        kind, name = str(entry.get("kind") or ""), str(entry.get("name") or "")
        parts.append("you" if kind == "you" else _VISIBLE.get(kind, "{name}").format(name=name))
    return ", ".join(parts)


def summary_empty(status: str, client: str) -> str:
    """What a run with no summary says: a Loom plugin's run fills its summary from the
    session's briefs, by its end, and only where conversations are recorded."""
    if client not in PLUGIN_CLIENTS:
        return SUMMARY_EMPTY["other"]
    return SUMMARY_EMPTY["plugin_active" if status == "active" else "plugin_closed"]
