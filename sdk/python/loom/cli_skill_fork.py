"""`loom skill fork <from-namespace>/<name> --namespace <ns>`: fork another namespace's
published skill into a namespace, after a plan that shows what the fork changes.

Without `--apply` the command only reads, each skill as a person looking at it
(`loom.cli_skill._read`): the original's published revision, the latest revision of the
target namespace's skill of the same name, and `skill.check` of the original's files
under the original's namespace. It prints the revision the fork would write and the one
it would replace, the diff from the target's text to the original's, each place the text
names the original's namespace, and the command that forks.

With `--apply` it calls `skill.fork` with the `--expected-revision` given, 0 when none
is. It makes no read and sends no number it read: a fork replaces only a revision its
writer has seen. The server reads the original's files; the command sends none.

Every refusal is the server's. The command adds no rule, and there is no other way to
fork: for a server that does not serve `skill.fork` the command says so before the
plan's first read.

Exit 0 when the plan was printed, the fork was stored or nothing changed; 1 when the
original cannot be read, on a conflict or on a refusal; 2 when the skill is not named
`<namespace>/<name>`, `--namespace` is the original's namespace or the server does not
serve `skill.fork`.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Sequence
from typing import Any

from loom import cli_output
from loom.cli_output import print_notes
from loom.cli_skill import (
    OP,
    _action,
    _ask,
    _caller_flags,
    _not_served,
    _note_line,
    _print_notes,
    _read,
    _replaced,
    _session,
    _shown,
    _texts,
    diff_lines,
    render_saved,
    replaces_lines,
)
from loom.errors import AuthInsufficient
from loom.skills import NAMESPACE_TOKEN

FORK_OP = "skill.fork"

_FORK_HELP = """Fork another namespace's published skill into a namespace you write to, as the
next draft of the skill of the same name there.

  loom skill fork platform/deploy-notes --namespace apps
  loom skill fork platform/deploy-notes --namespace apps --apply --expected-revision 2

Without --apply nothing is saved: the command prints the original's revision and hash,
the revision the fork would write and the one it would replace, how the original's text
differs from the namespace's latest revision, each line that names the original's
namespace, and the command that forks.

--apply calls skill.fork with --expected-revision N, the latest revision of the
namespace's skill you saw, or 0 when the flag is absent (the namespace holds no such
skill). The server reads the original's files: the command sends none, and fills no
number from a read. The server refuses the fork when the skill has moved past N.

The fork's text replaces the namespace's. The fork is a draft: no session is served it
until an administrator of the namespace, signed in as a person, publishes it: one other
than its author where the namespace requires independent review. The answer's next
sentence says who may.

What the server did not apply or could not read is printed on standard error, also
after a plan printed with --json, which holds neither; with --apply --json it is in the
answer's ignored_args and degraded.

Exit 0 when the plan was printed, the fork was stored or nothing changed, 1 when no
published skill of that name is read by this token, on a conflict or a refusal, 2 when
the skill is not named <namespace>/<name>, --namespace is the original's namespace or
the server does not serve skill.fork.
"""

_BARE_NAME = (
    "loom skill fork: name the skill <namespace>/<name>; a built-in skill is not forked: "
    "add a skill of your own beside it (docs/features/skills.md, "
    '"Fork a skill to another namespace")'
)
_SAME_NAMESPACE = (
    "loom skill fork: --namespace is the original's namespace; a fork goes to another one"
)
# The server's finding for a namespace's own name written out in a skill's text.
_NAMES_NAMESPACE = "literal_namespace"


def add_parsers(actions: Any) -> None:
    fork = _action(actions, "fork", "fork another namespace's skill as a draft", _FORK_HELP)
    fork.add_argument("skill", help="<from-namespace>/<name>: the original")
    fork.add_argument("--namespace", required=True, help="the namespace the fork is saved to")
    fork.add_argument(
        "--expected-revision",
        type=int,
        metavar="N",
        help="the latest revision of the namespace's skill you saw (default: 0, none)",
    )
    fork.add_argument("--note", metavar="TEXT", help="what the fork is for")
    fork.add_argument("--apply", action="store_true", help="fork (default: only read)")
    _caller_flags(fork)


def fork_plan(
    namespace: str,
    note: str | None,
    original: dict[str, Any],
    replaced: dict[str, Any],
    target: dict[str, Any],
    checked: dict[str, Any],
    session: Sequence[str] = (),
) -> dict[str, Any]:
    """What a fork of `original` into `namespace` would do, from the plan's reads: the
    original with its files, the mapping of `_replaced`, the target's latest revision
    with its files (empty when the namespace holds no such skill) and the check of the
    original's files under its own namespace. `command` is empty when the fork would
    write nothing, and ends with `session`, the session options the run was given."""
    source, name = str(original.get("namespace")), str(original.get("name"))
    sha = original.get("content_sha256")
    same_text = bool(replaced) and target.get("content_sha256") == sha
    recorded = target.get("forked_from") or {}
    records = bool(replaced) and (
        recorded.get("namespace"),
        recorded.get("name"),
        recorded.get("content_sha256"),
    ) == (source, name, sha)
    diff: list[str] = []
    command = ""
    if replaced and not same_text:
        labels = (
            f"{namespace}/{name}@{replaced['revision']}",
            f"{source}/{name}@{original.get('revision')}",
        )
        diff = diff_lines(_texts(target), _texts(original), labels)
    if not (same_text and records):
        words = ["loom", "skill", "fork", f"{source}/{name}", "--namespace", namespace, "--apply"]
        if replaced:
            # The revision this plan read: the one its reader has seen.
            words += ["--expected-revision", str(replaced["revision"])]
        if note:
            words += ["--note", note]
        command = cli_output.shell_command(words, session)
    return {
        "original": {
            "namespace": source,
            "name": name,
            "revision": original.get("revision"),
            "content_sha256": sha,
        },
        "replaces": replaced or None,
        "same_text": same_text,
        "records_original": records,
        "diff": diff,
        "names_original_namespace": [
            f for f in checked.get("findings") or [] if f.get("code") == _NAMES_NAMESPACE
        ],
        "command": command,
    }


def render_fork_plan(namespace: str, plan: dict[str, Any]) -> str:
    """The plan as text, and the command that forks; no command when the fork would
    write nothing."""
    original, replaced = plan["original"], plan["replaces"] or {}
    source = original["namespace"]
    fork = f"{namespace}/{original['name']}"
    lines = [
        _shown(
            f"original: {source}/{original['name']} revision {original['revision']} "
            f"(content_sha256 {original['content_sha256']})"
        )
    ]
    if not plan["command"]:
        lines.append(
            _shown(
                f"Nothing to write: {fork} revision {replaced['revision']} already holds this "
                "text and records this original."
            )
        )
    else:
        lines += [_shown(line) for line in replaces_lines(replaced)]
    if plan["diff"]:
        lines += [_shown(line, keep="\t") for line in plan["diff"]]
        lines.append(
            _shown(
                f"The fork's text replaces {fork}'s: lines {namespace} added are removed. "
                "To keep them, fork, then add them back in the draft before review."
            )
        )
    elif plan["same_text"] and plan["command"]:
        lines.append("The text is the same; this draft records where it came from.")
    named = plan["names_original_namespace"]
    lines += [_shown(f"names {source}  {f.get('path')}:{f.get('line')}") for f in named]
    if named:
        lines.append(
            _shown(
                f"Sessions of {namespace} would be told to use {source}. "
                f"Write `{NAMESPACE_TOKEN}` in its place."
            )
        )
    if plan["command"]:
        # A line feed and a tab of the quoted note stay as they are: a shell would send
        # the escape printed in their place.
        lines += ["nothing was saved. To fork:", "  " + _shown(plan["command"], keep="\t\n")]
    return "\n".join(lines)


def render_forked(answer: dict[str, Any], expected: int) -> str:
    """The answer of `skill.fork` as text: the lines `loom skill save` prints of a save
    after its findings, the original of a written fork, then every finding."""
    lines = [render_saved(answer, expected, findings=False)]
    original = answer.get("forked_from") or {}
    if answer.get("written") and original:
        lines.append(
            _shown(
                f"Forked from {original.get('namespace')}/{original.get('name')}, "
                f"revision {original.get('revision')}."
            )
        )
    lines += [_shown(_note_line("finding", f)) for f in answer.get("findings") or []]
    return "\n".join(lines)


async def _serves(args: argparse.Namespace, server: str | None) -> bool:
    """Whether the server serves `skill.fork`, from its capabilities alone."""
    async with _session(args, server, args.namespace) as agent:
        return (await agent.capabilities()).has(FORK_OP)


def _plan(args: argparse.Namespace, server: str | None, source: str, name: str) -> int:
    """`fork` without `--apply`: reads only."""
    # Asked first: the reads below are served by a server that cannot fork.
    if not asyncio.run(_serves(args, server)):
        _not_served(args, FORK_OP)
        return 2
    try:
        original = _read(args, server, {"name": name, "include_files": True}, source)
    except AuthInsufficient:
        # A namespace the token cannot read is answered as a name it does not hold.
        original = {}
    if original is None:
        return 2
    if not original.get("found") or not original.get("revision"):
        print_notes(original)
        print(
            f"loom skill fork: no published skill {_shown(name)} in {_shown(source)} that this "
            "token reads; it may not exist, may have no published revision, may be in a "
            "namespace this token cannot read, or may be a built-in skill, which is not forked",
            file=sys.stderr,
        )
        return 1
    replaced = _replaced(args, server, name)
    if replaced is None:
        return 2
    target: dict[str, Any] = {}
    if replaced:
        asked = {"name": name, "revision": replaced["revision"], "include_files": True}
        latest = _read(args, server, asked, args.namespace)
        if latest is None:
            return 2
        target = latest
    # Under the original's namespace: its own name in the text is the check's finding.
    files = [{"path": path, "text": text} for path, text in _texts(original).items()]
    checked, _ = _ask(args, server, OP, {"files": files}, source)
    if checked is None:
        return 2
    session = cli_output.session_words(args)
    plan = fork_plan(args.namespace, args.note, original, replaced, target, checked, session)
    print(json.dumps(plan, indent=2) if args.json else render_fork_plan(args.namespace, plan))
    # The plan is built from these answers and holds neither key, so their notes follow
    # it with `--json` too. The read behind `replaced` is not printed, nor are its notes.
    print_notes(original, target, checked)
    return 0


def fork(args: argparse.Namespace, server: str | None) -> int:
    source, _, name = args.skill.rpartition("/")
    if not source or not name:
        print(_BARE_NAME, file=sys.stderr)
        return 2
    if args.namespace == source:
        print(_SAME_NAMESPACE, file=sys.stderr)
        return 2
    if not args.apply:
        return _plan(args, server, source, name)
    # The number the caller gave, never one read here: a fork replaces only a revision
    # its writer has seen.
    expected = args.expected_revision or 0
    fields: dict[str, Any] = {"from_namespace": source, "name": name, "expected_revision": expected}
    if args.note:
        fields["note"] = args.note
    answer, _ = _ask(args, server, FORK_OP, fields, args.namespace)
    if answer is None:
        return 2
    print(json.dumps(answer, indent=2) if args.json else render_forked(answer, expected))
    _print_notes(args, answer)
    return 1 if answer.get("conflict") or answer.get("refusals") else 0
