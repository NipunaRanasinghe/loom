"""`loom skill list | show | diff | check | save | publish | reject | archive | delete |
pull | status | usage | fork`: read the skills a server holds, check a folder, save one
as a draft, decide a revision, delete a revision or a whole skill, write a skill to a
folder, report which revisions were fetched, and fork a skill into another namespace.

`list` prints the catalog `skill.list` answers: it follows the op's cursor through every
page, or stops after `--limit` rows, and reads no row it does not print. `--scope this`
lists the namespace addressed alone, and a list that left namespaces of the caller
unread names them with the command that lists one.

`show` prints one skill as `skill.get` answers it: the server's notice, where its text
lives (built into the server, a declared repository, or Loom alone), for a fork where it
was forked from (`lineage_line`), `SKILL.md`, then the files beside it, and with
`--evidence` the runs and memories the revision cites (`evidence_lines`). `--path FILE`
prints one of those files alone, under the notice (`render_file`). Exit 0 when the skill
or the file is printed, 1 when there is no such skill or file.

`diff` reads two revisions with their files, or one revision and a folder, compares
them here and prints a unified diff a file, then the command that publishes the
revision and hash it showed. Exit 0 when the diff was printed, 1 when a side does not
exist, 2 when the folder cannot be read.

`publish`, `reject` and `archive` name a skill `<namespace>/<name>` and, without
`--apply`, only read it: the revision, its hash and author, and its state now and after.
With `--apply` they call `skill.decide`. `publish` sends the `--revision` and `--sha256`
given and fills neither from a read: the hash is the one its caller saw the text of.
Exit 0 when the plan was printed or the decision was answered, 1 when there is no such
skill or revision or the decision would be refused.

Every read of a skill these commands make, except the read of `pull`, names the
consumer `INSPECT_CONSUMER`: a person looking at a skill is not a session loading it,
and the server leaves such reads out of what it counts as use. The read of `pull` names
no consumer: it is a fetch, and the server counts it (`loom.cli_skill_pull`).

`check` reads a folder (`loom.skills.read_folder`), sends its files to `skill.check` and
prints what was left out, every refusal, the findings, the operations the text names
and the content hash. Exit 0 when the package rules pass, 1 on a refusal, 2 when the
folder cannot be read (nothing is sent).

`save` reads a folder and, without `--apply`, only reads the server: the check report,
the revision the save would write and the one it would replace, with what the save does
to the evidence that revision cites (`evidence_drop_line`). With `--apply` it sends
the folder to `skill.save` with the `--expected-revision` given, 0 when none is: the
number is never filled from a read, so a save never replaces a revision its writer has
not seen. `--source-class` declares that the folder's text is not the writer's own; the
plan names the class and the command it prints carries it. Exit 0 when the save would be
accepted or was stored, 1 on a refusal or a conflict, 2 when the folder cannot be read.

`save --from-memory` saves a draft the server builds from the memories named, which it
cites as its evidence, in place of a folder (`loom.cli_skill_from_memory`).

`delete` names a skill `<namespace>/<name>` and, without `--apply`, only reads it: which
revisions would go and whether the published one is among them. With `--apply` it calls
`skill.delete` for `--revision N`, or for the whole skill when the flag is absent, and
prints whether the deleted text has left the table. Exit 0 when the plan was printed or
the op answered, 1 when there is no such skill or revision to plan for, 2 when
`--revision` is below 1.

`check` and `show` print the line a session's context lists the skill by, as the
server answers it, and `list` names the namespaces whose skills no session of the
caller is listed. A server that answers neither field prints neither.

`usage` prints which revisions of a namespace's skills were fetched and which skills
are stale, in the server's sentences (`loom.cli_skill_usage`).

`fork` copies another namespace's published skill into a namespace as a draft, after a
plan that shows what the fork replaces (`loom.cli_skill_fork`).

`pull` writes a revision to a folder beside a lock file and `status` compares such
folders with what the server serves (`loom.cli_skill_pull`). `check`, `save` and `diff`
refuse a pulled folder whose namespace token was replaced, before any request: its text
is not the stored text.

Every action prints on standard error, after its text, what the answers it printed say
the server did not apply or could not read (`loom.cli_output.notes`). With `--json` an
answer printed holds both; a plan or a report the command builds holds neither, and is
followed by them on standard error.

Every action exits 2 when the server does not serve its op.
"""

from __future__ import annotations

import argparse
import asyncio
import difflib
import json
import sys
import uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx

from loom import _checkout, cli_output
from loom.cli_declaration import agent_options
from loom.cli_output import print_notes
from loom.errors import LoomError, NotAppliedError
from loom.skills import FolderError, FolderFiles, read_folder

if TYPE_CHECKING:
    from loom.agent import Agent

OP = "skill.check"
LIST_OP = "skill.list"
GET_OP = "skill.get"
SAVE_OP = "skill.save"
DELETE_OP = "skill.delete"
DECIDE_OP = "skill.decide"
# The consumer every `skill.get` of these commands names. The server leaves an
# inspector's reads out of what it counts as use of a skill; a token minted with its own
# `consumer` claim keeps that name. tests/unit/test_inspector_consumers.py holds it to
# the server's constant.
INSPECT_CONSUMER = "loom-cli-inspect"
# How many characters of a description the server puts on a listing line.
# tests/unit/test_skill_listing.py holds it to the server's constant.
LISTING_DESCRIPTION_CHARS = 96
# The rows `list` asks a page: the most `skill.list` answers in one.
LIST_PAGE_ROWS = 200
# The words `--scope` takes and the `namespace_scope` each sends.
# tests/unit/test_sdk_skill_commands.py holds the values to the op's.
SCOPES = {"this": "this", "all": "all_mine"}
# How many of the namespaces a list left unread its text names; `--json` holds them all.
SKIPPED_NAMED = 20
# The classes `--source-class` takes: the ones a caller may declare for text that is not
# its own. tests/unit/test_sdk_skill_save_command.py holds them to the server's set.
DECLARED_SOURCE_CLASSES = ("derived", "external", "imported")

_GROUP_HELP = """List and read the skills a Loom server holds, check a skill folder against
its package rules, save one as a draft, publish, reject or archive it, delete a
revision or a whole skill, write a published skill to a folder, report which
revisions were fetched, and fork another namespace's skill.

  loom skill list
  loom skill list --namespace team --scope this
  loom skill show loom --builtin
  loom skill check skills/deploy-notes
  loom skill save skills/deploy-notes --namespace team
  loom skill save --from-memory team/deploy/rollback --namespace team --name deploy-rules \
    --description "Rules to read before a deploy"
  loom skill diff team/deploy-notes
  loom skill publish team/deploy-notes --revision 2 --sha256 <content_sha256>
  loom skill delete team/deploy-notes --revision 2
  loom skill pull team/deploy-notes --to skills
  loom skill status skills
  loom skill usage team
  loom skill fork platform/deploy-notes --namespace apps
"""

_LIST_HELP = """List skills: the ones your namespaces hold, then the ones built into the
server.

  loom skill list
  loom skill list --namespace team --scope this
  loom skill list --kind builtin --query memory --json
  loom skill list --state all --open-drafts
  loom skill list --limit 100

A namespace's published skill is listed to every reader of the namespace; a skill with
only drafts, and each open draft, to a caller who may write to it. The default lists
published skills; --state all adds the others.

--scope this lists the namespace addressed alone. The default also lists your other
namespaces, up to the number the server reads in one list. The namespaces past that
number are named on a `Not read:` line, with the command that lists one.

The command reads every page of the list. --limit N stops after N rows, and the last
line says how many remain. --json prints one object in the shape skill.list answers:
skills holds the rows of every page read, and next_cursor is empty when the list ended.

When a page after the first fails, the rows read are printed with a line that says so,
and the exit code is 1.

What the server did not apply or could not read is printed on standard error. With
--json it is in ignored_args and degraded, and degraded holds the notes of every page
read.

Exit 0, 1 when a request fails, or 2 when --limit is below 1 or the server does not
serve skill.list.
"""

_SHOW_HELP = """Print one skill: the server's notice, its source, SKILL.md, then the files
beside it.

  loom skill show loom --builtin
  loom skill show loom-memory --builtin --files
  loom skill show team/deploy-notes --path reference.md

A skill built into the server is named alone, with --builtin. A namespace's skill is
named <namespace>/<name>; --revision N reads one revision of it, and --history lists
every act recorded on it.

A skill with an open draft prints one line that names the draft's revision. When the
draft may have nobody to publish it, the next line says why and what fixes it: the
server runs without sign-in, or no other administrator of the namespace holds a grant.

The notice says how the server serves the skill, not what a client has loaded. The
text of a revision that is not published is printed under a line that says so: read it
to review it, not to follow it.

The source: line says where the text of the revision shown lives: built into this
server, repository-backed with the repository, path and commit its save declared (Loom
fetched none of them), or Loom-managed when the save declared none.

A revision that is a fork prints one line more: the skill and revision it was forked
from, that its text changed since it was forked, or that the original is in a namespace
this token cannot read.

--evidence prints the runs and memories the revision cites as what it was built from,
one line an entry: its position, kind, namespace and id, and available or gone. An
entry in a namespace this token cannot read is counted and not printed.

--path FILE prints one file beside SKILL.md and nothing else of the skill: the notice,
then the file's text, under the not-published line for a revision that is not
published. It goes with --builtin, --revision and --json, and not with --files,
--history or --evidence. SKILL.md itself is printed without --path.

What the server did not apply or could not read is printed on standard error; with
--json it is in ignored_args and degraded.

Exit 0 when the skill or the file is printed; 1 when there is no such skill, and with
--path when the skill holds no such file or no revision of it is published and none is
named; 2 when the flags do not go together or the server does not serve skill.get.
"""

_HELP = """Check a skill folder (a SKILL.md and the text files beside it) against the
package rules of the server, and list the operations its text names.

  loom skill check skills/deploy-notes
  loom skill check skills/deploy-notes --namespace team --json

Files whose path has a segment starting with `.`, and a __MACOSX folder, are left out
and listed. A link, a file that is not a regular file and a file that is not UTF-8 stop
the command before anything is sent.

A passing check says the package rules pass. It does not say the text is safe to follow.

What the server did not apply or could not read is printed on standard error; with
--json it is in ignored_args and degraded.

Exit 0 when the rules pass, 1 on a refusal, 2 when the folder cannot be read or the
server does not serve skill.check.
"""


_SAVE_HELP = """Save a skill folder as the next draft revision of a namespace's skill.

  loom skill save skills/deploy-notes --namespace team
  loom skill save skills/deploy-notes --namespace team --apply --expected-revision 2

Without --apply nothing is saved: the command prints the check report, the revision the
save would write, the revision it would replace and the command that saves it.

--apply sends the folder with --expected-revision N, the latest revision you saw, or 0
when the flag is absent (a new skill). The server refuses the save when the skill has
moved past N, and the command prints the revision it holds.

--evidence KIND:NAMESPACE:ID names a run or a memory the draft was built from, as
run:<namespace>:<run id> or memory:<namespace>:<memory id>; repeat it, 50 times at most.
The server stores the ids alone, refuses the save when one names no row this token can
read, and publishes the revision only while each row still exists. To drop an entry,
save the same folder again without its flag. A save keeps no entry of the revision it
replaces: when the two cite other entries, the plan says how many each cites.

--source-class declares that the folder's text is not your own: derived (built from
other stored rows), imported (copied from elsewhere) or external (taken from a tool, a
page or a document). Without it the draft is recorded as asserted. The plan names the
class, and the command it prints carries it. A folder whose files and evidence the
latest revision already holds is not saved again, so the class recorded stays. It does
not go with --from-memory, whose draft is saved as derived.

--from-memory NAMESPACE/KEY builds the draft from a memory instead of a folder; repeat
it, 50 times at most with the --evidence flags counted. The value is split at its first
slash. The server writes SKILL.md from a fixed template, with no model: --name and
--description are its frontmatter, and each memory is one section under its key. The
draft cites each memory as evidence. A memory this token does not read, one labelled
high and one filed under a user are refused, and nothing is saved.

  loom skill save --from-memory team/deploy/rollback --from-memory team/deploy/freeze \
    --namespace team --name deploy-rules --description "Rules to read before a deploy"

A saved revision is a draft: the namespace's writers read it, and no session is served
it until an administrator signed in as a person publishes it. The command prints what
the server says happens next: who may publish the draft, and whether you may yourself,
which an administrator may where the namespace does not require independent review.

What the server did not apply or could not read is printed on standard error; with
--json it is in ignored_args and degraded.

Exit 0 when the save would be accepted or was stored, 1 on a refusal or a conflict,
when a memory is refused or when the server did not record the evidence, 2 when the
folder cannot be read, the flags do not go together, an --evidence or --from-memory
value is malformed, or the server does not serve skill.save or does not build drafts.
"""

_DIFF_HELP = """Compare two revisions of a namespace's skill, or a revision and a folder.

  loom skill diff team/deploy-notes
  loom skill diff team/deploy-notes --from 2 --to 4
  loom skill diff team/deploy-notes skills/deploy-notes

The revision under review is --to M, or the open draft when the flag is absent. It is
compared with revision --from N, or the published revision when the flag is absent, or
with the folder when one is given. The files are compared here, a unified diff a file.

The last lines are the revision and content_sha256 the diff showed and the command that
publishes them.

What the server did not apply or could not read in either read is printed on standard
error, also with --json, whose object is built from the two reads and holds neither.

Exit 0 when the diff was printed, 1 when there is no such skill or revision, or no open
draft and no --to, 2 when the skill is not named <namespace>/<name>, the folder cannot
be read or --from is given with a folder, or the server does not serve skill.get.
"""

_PUBLISH_HELP = """Publish a revision of a namespace's skill: every reader of the namespace
is served it. An administrator of the namespace, signed in as a person, who saved no
part of the revision may; where the namespace does not require independent review, one
who saved part of it may too, and the publish is recorded as theirs.

  loom skill publish team/deploy-notes --revision 3 --sha256 <content_sha256>
  loom skill publish team/deploy-notes --revision 3 --sha256 <content_sha256> --apply

--sha256 is the content_sha256 of the revision as you read it (loom skill diff prints
it). The command sends the two flags as given and fills neither from a read: the server
publishes only a revision that still holds the files you saw.

Without --apply nothing is published: the server judges the publish without making it
(skill.decide with dry_run), and the command prints the revision, its hash and author,
its state now and after, and the command that publishes it, or the server's refusal.
During a rolling upgrade a server of an older build makes the publish instead; the
command then says so and exits 2.

What the server did not apply or could not read is printed on standard error, also
after a plan printed with --json, which holds neither; with --apply --json it is in the
answer's ignored_args and degraded.

Exit 0 when the plan was printed or the revision was published, 1 when there is no such
revision or the plan shows the publish would be refused, 2 when the skill is not named
<namespace>/<name> or the server does not serve skill.decide or does not judge a decision
without making it.
"""

_REJECT_HELP = """Reject the open draft of a namespace's skill, with the reason. An
administrator of the namespace may.

  loom skill reject team/deploy-notes --revision 3 --note "Names the wrong tag."
  loom skill reject team/deploy-notes --revision 3 --note "Names the wrong tag." --apply

A rejected revision is kept and its writers read it. It can be published later, and a
new save replaces it as the latest revision.

Without --apply nothing is rejected: the server judges the reject without making it,
and the command prints the revision, its hash and author, its state now and after, and
the command that rejects it, or the server's refusal. During a rolling upgrade a server
of an older build makes the reject instead; the command then says so and exits 2.

What the server did not apply or could not read is printed on standard error, also
after a plan printed with --json, which holds neither; with --apply --json it is in the
answer's ignored_args and degraded.

Exit 0 when the plan was printed or the revision was rejected, 1 when there is no such
revision or the plan shows the reject would be refused, 2 when the skill is not named
<namespace>/<name> or the server does not serve skill.decide or does not judge a decision
without making it.
"""

_ARCHIVE_HELP = """Archive a namespace's skill: no revision of it is served. An
administrator of the namespace may.

  loom skill archive team/deploy-notes
  loom skill archive team/deploy-notes --note "Replaced by the runbook." --apply

The revisions stay, and the latest can be published again. To remove text, use
loom skill delete.

Without --apply nothing is archived: the server judges the archive without making it,
and the command prints the published revision, its hash and author, the skill's state
now and after, and the command that archives it, or the server's refusal. During a
rolling upgrade a server of an older build makes the archive instead; the command then
says so and exits 2.

What the server did not apply or could not read is printed on standard error, also
after a plan printed with --json, which holds neither; with --apply --json it is in the
answer's ignored_args and degraded.

Exit 0 when the plan was printed or the skill was archived, 1 when there is no such
skill or the plan shows nothing is served, 2 when the skill is not named
<namespace>/<name> or the server does not serve skill.decide or does not judge a decision
without making it.
"""

_DELETE_HELP = """Delete one revision of a namespace's skill, or the whole skill. An
administrator of the namespace may.

  loom skill delete team/deploy-notes --revision 2
  loom skill delete team/deploy-notes --revision 2 --apply
  loom skill delete team/deploy-notes --apply

Without --apply nothing is deleted: the command prints which revisions would go,
whether the published one is among them, and the command that deletes them.

--apply deletes revision N, or every revision when --revision is absent. A deleted
revision is not served and not read again, and its number is not given to another
revision. Deleting the published revision archives the skill: no older revision is
served in its place. The audit rows stay.

The deleted text leaves the table after the call answers. Run the command again to
check: it deletes nothing more and says whether the text is gone.

What the server did not apply or could not read is printed on standard error, also
after a plan printed with --json, which holds neither; with --apply --json it is in the
answer's ignored_args and degraded.

Exit 0 when the plan was printed or the delete was answered, 1 when there is no such
skill or revision to plan for, 2 when the skill is not named <namespace>/<name>,
--revision is below 1 or the server does not serve skill.delete.
"""


def _action(actions: Any, name: str, help: str, description: str) -> Any:
    return actions.add_parser(
        name,
        help=help,
        description=description,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )


def _caller_flags(p: Any) -> None:
    p.add_argument("--org", help="the org to call under (default: the token's)")
    p.add_argument("--json", action="store_true", help="print the answer as JSON")
    p.add_argument(
        "--server",
        help="server URL (default: LOOM_BASE_URL, else the one `loom login` signed in to)",
    )
    p.add_argument("--profile", help="credentials profile (default: LOOM_PROFILE or 'default')")


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "skill",
        help="list and read the server's skills, check a folder, save, decide, delete, pull, "
        "report fetches and fork",
        description=_GROUP_HELP,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    actions = p.add_subparsers(dest="action", required=True)
    listing = _action(actions, "list", "list the skills the server holds", _LIST_HELP)
    listing.add_argument("--namespace", help="namespace to list under (default: the token's first)")
    listing.add_argument(
        "--scope",
        choices=tuple(SCOPES),
        help="this: the namespace addressed alone; all: also your other namespaces (default: all)",
    )
    listing.add_argument(
        "--kind",
        choices=("team", "builtin", "all"),
        help="builtin: the server's own skills; team: a namespace's (default: all)",
    )
    listing.add_argument("--query", help="keep the skills whose name or description holds this")
    listing.add_argument(
        "--state",
        choices=("published", "unpublished", "archived", "all"),
        help="keep the skills in this state (default: published)",
    )
    listing.add_argument(
        "--open-drafts", action="store_true", help="keep only the skills with an open draft"
    )
    listing.add_argument(
        "--limit", type=int, metavar="N", help="stop after N skills (default: list them all)"
    )
    _caller_flags(listing)
    show = _action(actions, "show", "print one skill: its notice, SKILL.md and files", _SHOW_HELP)
    show.add_argument("skill", help="<namespace>/<name>, or <name> with --builtin")
    show.add_argument("--builtin", action="store_true", help="read a skill built into the server")
    show.add_argument("--files", action="store_true", help="print the text of every file")
    show.add_argument(
        "--revision", type=int, metavar="N", help="read revision N of a namespace's skill"
    )
    show.add_argument(
        "--history", action="store_true", help="list every act recorded on a namespace's skill"
    )
    show.add_argument(
        "--evidence",
        action="store_true",
        help="list the runs and memories the revision cites, and whether each exists",
    )
    show.add_argument(
        "--path",
        metavar="FILE",
        help="print the text of this one file beside SKILL.md, and nothing else",
    )
    _caller_flags(show)
    check = _action(actions, "check", "check a folder and list the operations it names", _HELP)
    check.add_argument("dir", help="the skill folder: it holds SKILL.md")
    check.add_argument("--namespace", help="namespace to check under (default: the token's first)")
    _caller_flags(check)
    save = _action(actions, "save", "save a folder as a namespace's next draft", _SAVE_HELP)
    save.add_argument("dir", nargs="?", help="the skill folder: it holds SKILL.md")
    save.add_argument("--namespace", required=True, help="the namespace that holds the skill")
    save.add_argument(
        "--from-memory",
        action="append",
        default=[],
        metavar="NAMESPACE/KEY",
        help="build the draft from this memory instead of a folder (repeatable)",
    )
    save.add_argument("--name", help="with --from-memory: the draft's name")
    save.add_argument("--description", help="with --from-memory: the draft's description")
    save.add_argument(
        "--expected-revision",
        type=int,
        metavar="N",
        help="the latest revision you saw (default: 0, a new skill)",
    )
    save.add_argument("--note", help="what this revision changes and why")
    save.add_argument(
        "--source-repo",
        metavar="R",
        type=_checkout.without_user_info,
        help="the repository the folder is from",
    )
    save.add_argument("--source-path", metavar="P", help="the folder's path in that repository")
    save.add_argument("--source-commit", metavar="C", help="the commit the files are from")
    save.add_argument(
        "--source-class",
        choices=DECLARED_SOURCE_CLASSES,
        help="say the text is not your own: derived, external or imported "
        "(default: recorded as asserted)",
    )
    save.add_argument(
        "--evidence",
        action="append",
        default=[],
        metavar="KIND:NAMESPACE:ID",
        help="a run or a memory the draft was built from (repeatable)",
    )
    save.add_argument("--apply", action="store_true", help="save the draft (default: only read)")
    _caller_flags(save)
    delete = _action(actions, "delete", "delete a revision or a whole skill", _DELETE_HELP)
    delete.add_argument("skill", help="<namespace>/<name>")
    delete.add_argument(
        "--revision", type=int, metavar="N", help="delete revision N (default: the whole skill)"
    )
    delete.add_argument("--apply", action="store_true", help="delete (default: only read)")
    _caller_flags(delete)
    _add_review_parsers(actions)
    # Imported here: the modules take their helpers from this one.
    from loom import cli_skill_fork, cli_skill_pull, cli_skill_usage

    cli_skill_pull.add_parsers(actions)
    cli_skill_usage.add_parsers(actions)
    cli_skill_fork.add_parsers(actions)


def _add_review_parsers(actions: Any) -> None:
    """`diff` and the three decisions."""
    diff = _action(actions, "diff", "compare two revisions, or a revision and a folder", _DIFF_HELP)
    diff.add_argument("skill", help="<namespace>/<name>")
    diff.add_argument("dir", nargs="?", help="a skill folder to compare the revision with")
    diff.add_argument(
        "--from",
        dest="base",
        type=int,
        metavar="N",
        help="the revision to compare with (default: the published one)",
    )
    diff.add_argument(
        "--to", type=int, metavar="M", help="the revision under review (default: the open draft)"
    )
    _caller_flags(diff)
    publish = _action(actions, "publish", "publish a revision to the namespace", _PUBLISH_HELP)
    publish.add_argument("skill", help="<namespace>/<name>")
    publish.add_argument("--revision", type=int, required=True, metavar="N", help="the revision")
    publish.add_argument(
        "--sha256", required=True, metavar="H", help="the content_sha256 of the revision you read"
    )
    reject = _action(actions, "reject", "reject the open draft, with the reason", _REJECT_HELP)
    reject.add_argument("skill", help="<namespace>/<name>")
    reject.add_argument("--revision", type=int, required=True, metavar="N", help="the revision")
    reject.add_argument("--note", required=True, metavar="TEXT", help="why it is not published")
    archive = _action(actions, "archive", "stop a skill being served", _ARCHIVE_HELP)
    archive.add_argument("skill", help="<namespace>/<name>")
    archive.add_argument("--note", metavar="TEXT", help="why the skill is archived")
    for decision in (publish, reject, archive):
        decision.add_argument("--apply", action="store_true", help="decide (default: only read)")
        _caller_flags(decision)


def local_findings(
    folder: Path, files: FolderFiles, answer: dict[str, Any]
) -> list[dict[str, Any]]:
    """What only the reader of the folder knows: the paths it left out, and a folder
    whose name is not the frontmatter `name` (the server never sees the folder's name)."""
    found = [
        {"code": "left_out", "path": path, "line": 0, "message": f"{path}: not sent"}
        for path in files.left_out
    ]
    name = answer.get("name") or ""
    if name and folder.name != name:
        found.append(
            {
                "code": "folder_name_differs",
                "path": "SKILL.md",
                "line": 0,
                "message": "SKILL.md: the folder's name is not the frontmatter `name`; the "
                "open skill format requires them equal",
            }
        )
    return found


def _shown(text: object, *, keep: str = "") -> str:
    """`text` with each character that is not printable written as its escape (`\\x1b`),
    except the ones in `keep`. A file name can hold any of them, and a terminal that acts
    on one can hide the lines after it."""
    return "".join(
        c if c.isprintable() or c in keep else c.encode("unicode_escape").decode("ascii")
        for c in str(text)
    )


def _operation_line(entry: dict[str, Any], build: str) -> str:
    head = f"  {entry.get('name'):<34} {entry.get('kind'):<5}"
    where = f"{entry.get('path')}:{entry.get('line')}"
    if not entry.get("known"):
        held = f"not held by build {build}" if build else "not held by this build"
        return f"{head} {held}  {where}"
    role = str(entry.get("required_role") or "-").lower()
    return f"{head} {role:<14} mcp={entry.get('mcp')}  {where}"


def _note_line(kind: str, note: dict[str, Any]) -> str:
    """One refusal or finding. A message opens with its file's path, except that the
    server names a file whose path is invalid by its place in the request, which the
    report does not print: the path follows such a message."""
    message, path = str(note.get("message") or ""), str(note.get("path") or "")
    where = "" if message.startswith(path) else f"  {path}"
    return f"{kind:<10} {note.get('code'):<24} {message}{where}"


def _listing_lines(answer: dict[str, Any]) -> list[str]:
    """The line a session's context lists the skill by, and how much of the description
    it carries; for a skill with a name and a description and no line, that it is not
    listed. Nothing for an answer without the field."""
    if "listing_line" not in answer:
        return []
    if answer["listing_line"]:
        said = len(" ".join(str(answer.get("description") or "").split()))
        reach = min(said, LISTING_DESCRIPTION_CHARS)
        return [
            f"listing    {answer['listing_line']}",
            f"           {reach} of {said} description characters reach a session's listing",
        ]
    if answer.get("name") and answer.get("description"):
        return ["listing    Not listed: reached by name only"]
    return []


def render(answer: dict[str, Any], local: list[dict[str, Any]], build: str) -> str:
    """The report as text: local findings, refusals, findings, operations, hash, verdict."""
    lines = [f"left out   {f['path']}" for f in local if f["code"] == "left_out"]
    lines += [_note_line("refused", r) for r in answer.get("refusals") or []]
    findings = [*(answer.get("findings") or []), *(f for f in local if f["code"] != "left_out")]
    lines += [_note_line("finding", f) for f in findings]
    operations = answer.get("operations") or []
    if operations:
        lines.append("operations named in code spans:")
        lines += [_operation_line(entry, build) for entry in operations]
    if answer.get("content_sha256"):
        lines.append(f"content_sha256  {answer['content_sha256']}")
    lines += _listing_lines(answer)
    size = f"{answer.get('file_count', 0)} files, {answer.get('bytes', 0)} bytes"
    if answer.get("ok"):
        lines.append(f"ok: the package rules pass ({size}). This does not say the text is safe.")
    else:
        lines.append(f"refused: {len(answer.get('refusals') or [])} rules broken ({size})")
    return "\n".join(_shown(line) for line in lines)


def _count_line(answer: dict[str, Any]) -> str:
    """How many skills the answer holds and, when it holds a `next_cursor`, how many
    follow them. A total that does not exceed the rows held (a skill deleted between
    two pages) gives no count of the rest."""
    held = len(answer.get("skills") or [])
    if not answer.get("next_cursor"):
        return f"{held:,} skills"
    more = answer.get("total", 0) - held
    if more <= 0:
        return f"{held:,} skills; more remain (raise --limit)"
    return f"{held:,} of {answer['total']:,} skills; {more:,} more (raise --limit)"


def render_list(answer: dict[str, Any], count: str = "", session: Sequence[str] = ()) -> str:
    """The catalog as text: one line a skill, then `count`, or without one how many
    skills are listed and how many follow them, then the namespaces the list left
    unread and the ones no session of the caller is listed, each with the command that
    reaches one. `session` holds the session options the run was given
    (`cli_output.session_words`), which each command ends with."""
    skills = answer.get("skills") or []
    # Text, not words: a shell quote would change the `<namespace>` placeholder.
    tail = cli_output.session_tail(session)
    lines = []
    for skill in skills:
        # A namespace's skill is named as `show` takes it; a built-in has no namespace.
        name = "/".join(part for part in (skill.get("namespace"), skill.get("name")) if part)
        line = f"{skill.get('kind')!s:<8} {name:<28} {skill.get('description')}"
        # A server that holds no drafts answers no state.
        if skill.get("kind") == "team" and skill.get("state"):
            draft = skill.get("open_draft") or {}
            open_draft = f", draft revision {draft.get('revision')}" if draft else ""
            line += f"  [{skill.get('state')}{open_draft}]"
        lines.append(line)
    lines.append(count or _count_line(answer))
    skipped = answer.get("namespaces_skipped") or []
    if skipped:
        # The count above is of the namespaces read: these qualify it.
        more = len(skipped) - SKIPPED_NAMED
        rest = f" and {more:,} more (--json names them all)" if more > 0 else ""
        lines += [
            f"Not read: {', '.join(str(name) for name in skipped[:SKIPPED_NAMED])}{rest}",
            "  A list reads the namespace addressed and a capped number of your others. "
            "To list one of these:",
            f"  loom skill list --namespace <namespace> --scope this{tail}",
        ]
    not_listed = answer.get("namespaces_not_listed") or []
    if not_listed:
        lines += [
            f"Not listed to your sessions: {', '.join(not_listed)}",
            "  You can read these namespaces and have not taken them up. To take one up:",
            f"  loom namespace take-up <namespace>{tail}",
        ]
    return "\n".join(_shown(line) for line in lines)


def _text(text: object) -> str:
    """A file's text for the terminal: its line feeds and tabs kept, its last line feed
    left to the line that follows."""
    return _shown(str(text or "").removesuffix("\n"), keep="\n\t")


_UNSERVED = "Not published: the text below was not reviewed. Read it to review it."


def _history_line(entry: dict[str, Any]) -> str:
    note = f"  {entry.get('note')}" if entry.get("note") else ""
    who = entry.get("actor") or "-"
    act, revision = entry.get("act"), entry.get("revision")
    return f"  {entry.get('at')}  {act!s:<8} revision {revision}  {who}{note}"


def _source_line(answer: dict[str, Any]) -> str:
    """Where the text of the answered revision lives; "" for an answer that holds no
    revision to label. The kind is read first: a built-in answers a source too, its
    tracked path at the serving build's commit."""
    if answer.get("kind") == "builtin":
        return "source: built into this server"
    if answer.get("kind") != "team" or not answer.get("revision"):
        return ""
    source = (answer.get("origin") or {}).get("source") or {}
    declared = [str(source[part]) for part in ("repo", "path", "commit") if source.get(part)]
    return (
        " ".join(["source: repository-backed", *declared]) if declared else "source: Loom-managed"
    )


def lineage_line(answer: dict[str, Any]) -> str:
    """What `skill.get` says of where the answered revision's text came from; "" for a
    revision that is no fork, and for an answer without the field. The original is
    named only in an answer that holds it: the server leaves it out for a caller who
    may not read its namespace."""
    if not answer.get("forked"):
        return ""
    original = answer.get("forked_from")
    if not original:
        return "a fork (the original is in a namespace this token cannot read)"
    skill = f"{original.get('namespace')}/{original.get('name')}"
    named = f"{skill}, revision {original.get('revision')}"
    if answer.get("content_sha256") == original.get("content_sha256"):
        return f"forked from {named}"
    return f"changed since it was forked from {named}"


# Why a draft may have nobody to publish it, by the code a server answers
# (`no_publisher`). The dashboard prints the same sentences (`noPublisherLine` in
# frontend/src/views/skills/revision.ts).
_NO_PUBLISHER = {
    "sign_in_off": (
        "Nobody can publish this draft: the server runs without sign-in, so no caller is "
        "a person. Turn sign-in on."
    ),
    "no_other_admin": (
        "No other administrator of {namespace} holds a grant, so this draft may have "
        "nobody to publish it. Grant the admin role to a second person; an administrator "
        "whose token carries the role can publish it now."
    ),
}


def no_publisher_line(code: object, namespace: object) -> str:
    """Why a draft of `namespace` may have nobody to publish it, and what fixes it; ""
    for no code and for a code a later server answers that this build has no words for."""
    return _NO_PUBLISHER.get(str(code or ""), "").replace("{namespace}", str(namespace))


def evidence_lines(answer: dict[str, Any]) -> list[str]:
    """The evidence of the revision a `skill.get` with `include_evidence` answered: one
    line an entry the caller may read, with the position a refused publish names, then
    how many entries were withheld and who could read them when they saved. Nothing for
    an answer that holds no revision of a namespace's skill."""
    if answer.get("kind") != "team" or not answer.get("revision"):
        return []
    count = int(answer.get("evidence_count") or 0)
    if not count:
        return ["evidence: none"]
    entries = answer.get("evidence") or []
    lines = ["evidence:"]
    for e in entries:
        state = "available" if e.get("available") else "gone"
        lines.append(
            f"  {e.get('position')}. {e.get('kind')} {e.get('namespace')} {e.get('id')}  {state}"
        )
    more = count - len(entries)
    if answer.get("evidence_withheld") and more > 0:
        are = "1 more entry is" if more == 1 else f"{more} more entries are"
        savers = ", ".join(str(name) for name in answer.get("contributors") or [])
        could = f"; {savers} could read them when they saved this revision" if savers else ""
        lines.append(f"  {are} in namespaces this token cannot read{could}.")
    return lines


def render_show(answer: dict[str, Any], waits: str = "", *, evidence: bool = False) -> str:
    """One skill as text: the notice, the source, the lineage of a fork, `SKILL.md`, then
    each file's path, size and digest, and its text where the answer carries it. The text
    of a revision that is not published follows a line that says so; a skill with nothing
    published and no revision named prints its state. A draft shown says why it may have
    nobody to publish it. An open draft that is not the revision shown is named, with
    `waits`, that sentence of the draft, under it. With `evidence`, the lines of
    `evidence_lines` come last."""
    parts = [_shown(answer.get("notice"))] if answer.get("notice") else []
    if reason := no_publisher_line(answer.get("no_publisher"), answer.get("namespace")):
        parts.append(_shown(reason))
    if answer.get("kind") == "team" and answer.get("revision"):
        parts += [_shown(line) for line in _listing_lines(answer)]
    parts += [_shown(line) for line in (_source_line(answer), lineage_line(answer)) if line]
    draft = answer.get("open_draft") or {}
    if not answer.get("revision") and answer.get("kind") == "team":
        parts.append(_shown(f"{answer.get('state')}: no revision is published."))
    if draft and draft.get("revision") != answer.get("revision"):
        parts.append(
            _shown(f"Revision {draft.get('revision')} is an open draft: --revision shows it.")
        )
        if waits:
            parts.append(_shown(waits))
    if answer.get("content"):
        parts += ["", _text(answer.get("content"))]
    elif answer.get("unserved_content"):
        parts += ["", _UNSERVED, "", _text(answer.get("unserved_content"))]
    files = answer.get("files") or answer.get("unserved_files") or []
    if files:
        parts += ["", "files:"]
        parts += [
            _shown(f"  {f.get('path')}  {f.get('bytes')} bytes  sha256 {f.get('sha256')}")
            for f in files
        ]
    for f in files:
        if f.get("text"):
            parts += ["", _shown(f"==> {f.get('path')} <=="), _text(f["text"])]
    history = answer.get("history") or []
    if history:
        parts += ["", "history:", *(_shown(_history_line(entry)) for entry in history)]
    if evidence and (cited := evidence_lines(answer)):
        parts += ["", *(_shown(line) for line in cited)]
    return "\n".join(parts)


def render_file(answer: dict[str, Any], entry: dict[str, Any]) -> str:
    """One file of a skill as text, and nothing else of the skill: the notice, which
    says what the namespace token in the text names and whether the text was reviewed,
    then the file's text. The text of an entry of `unserved_files`, a revision that is
    not published, follows the line that says so."""
    parts = [_shown(answer.get("notice")), ""] if answer.get("notice") else []
    if entry not in (answer.get("files") or []):
        parts += [_UNSERVED, ""]
    return "\n".join([*parts, _text(entry.get("text"))])


async def _call(
    args: argparse.Namespace,
    server: str | None,
    op: str,
    fields: dict[str, Any],
    namespace: str | None,
) -> tuple[Any, str]:
    """The op's answer and the serving build's commit; `None` when the op is not served."""
    async with _session(args, server, namespace) as agent:
        caps = await agent.capabilities()
        if not caps.has(op):
            return None, caps.build_commit
        return await agent.call(op, **fields), caps.build_commit


@asynccontextmanager
async def _session(
    args: argparse.Namespace, server: str | None, namespace: str | None
) -> AsyncIterator[Agent]:
    """One client session under the caller's identity, closed when the block ends."""
    from loom.agent import Agent

    agent = Agent(
        args.org or "",
        namespace or "",
        "loom-cli",
        base_url=server,
        profile=args.profile,
        **agent_options(),
    )
    try:
        # The identity, from the token unless given, as `loom call` reads it.
        claims = agent.transport.token_claims()
        agent.org = args.org or (claims.org if claims else None) or "dev"
        agent.namespace = namespace or (
            claims.namespaces[0] if claims and claims.namespaces else "local"
        )
        yield agent
    finally:
        await agent.close()


def _not_served(args: argparse.Namespace, op: str) -> None:
    print(f"loom skill {args.action}: this server does not serve {op}", file=sys.stderr)


def _ask(
    args: argparse.Namespace,
    server: str | None,
    op: str,
    fields: dict[str, Any],
    namespace: str | None,
) -> tuple[Any, str]:
    """`_call`, saying so on standard error when the server does not serve the op."""
    answer, build = asyncio.run(_call(args, server, op, fields, namespace))
    if answer is None:
        _not_served(args, op)
    return answer, build


def _read(
    args: argparse.Namespace, server: str | None, fields: dict[str, Any], namespace: str | None
) -> Any:
    """One skill as `skill.get` answers it to a person who looks at it; `None` when the
    server does not serve the op."""
    answer, _ = _ask(args, server, GET_OP, {**fields, "consumer": INSPECT_CONSUMER}, namespace)
    return answer


def _print_notes(args: argparse.Namespace, answer: object) -> None:
    """Print on standard error what `answer` says the server did not apply or could not
    read, after the command's text; nothing with `--json`, whose object holds both."""
    if not args.json:
        print_notes(answer)


def _named(args: argparse.Namespace) -> tuple[str, str] | None:
    """The namespace and the name of `<namespace>/<name>`; None, said on standard
    error, for anything else."""
    namespace, _, name = args.skill.rpartition("/")
    if not namespace or not name:
        print(f"loom skill {args.action}: name the skill <namespace>/<name>", file=sys.stderr)
        return None
    return namespace, name


async def _listing(
    args: argparse.Namespace, server: str | None, fields: dict[str, Any]
) -> tuple[dict[str, Any] | None, Exception | None]:
    """The pages of `skill.list` to the end of the list, or to `--limit` rows, as one
    answer in the op's shape: `skills` holds the rows of every page read, in order,
    `degraded` the entries of every page read, each once and in the order read (no key
    when no page answered one), the other fields are the last page's, and `next_cursor`
    follows the last row read. `None` when the op is not served.

    The capabilities are read once and every page is asked in the one session. A page
    asks only the rows still wanted, so no row is read that is not printed. A page that
    fails after another was read answers what was read, with the cursor that failed and
    the failure; a first page that fails raises."""
    async with _session(args, server, args.namespace) as agent:
        caps = await agent.capabilities()
        if not caps.has(LIST_OP):
            return None, None
        rows: list[Any] = []
        degraded: list[Any] = []
        # What a page could not read is said of that page alone: a later page that read
        # everything must not make the list read as whole.
        noted: dict[str, Any] = {}
        last: dict[str, Any] = {}
        cursor = ""
        while True:
            wanted = LIST_PAGE_ROWS if args.limit is None else args.limit - len(rows)
            page = {**fields, "limit": min(LIST_PAGE_ROWS, wanted)}
            if cursor:
                page["cursor"] = cursor
            try:
                answer = await agent.call(LIST_OP, **page)
            except (LoomError, httpx.HTTPError, OSError) as e:
                if not last:
                    raise
                return {**last, "skills": rows, "next_cursor": cursor, **noted}, e
            last = answer
            rows += answer.get("skills") or []
            degraded += [note for note in answer.get("degraded") or [] if note not in degraded]
            noted = {"degraded": degraded} if degraded else {}
            cursor = answer.get("next_cursor") or ""
            if not cursor or (args.limit is not None and len(rows) >= args.limit):
                return {**last, "skills": rows, **noted}, None


def _list(args: argparse.Namespace, server: str | None) -> int:
    if args.limit is not None and args.limit < 1:
        print("loom skill list: --limit takes a whole number from 1", file=sys.stderr)
        return 2
    fields = {
        "namespace_scope": SCOPES.get(args.scope),
        "kind": args.kind,
        "query": args.query,
        "state": args.state,
        "open_draft_only": True if args.open_drafts else None,
    }
    sent = {name: value for name, value in fields.items() if value is not None}
    answer, failure = asyncio.run(_listing(args, server, sent))
    if answer is None:
        _not_served(args, LIST_OP)
        return 2
    if args.json:
        print(json.dumps(answer, indent=2))
    elif failure is None:
        print(render_list(answer, session=cli_output.session_words(args)))
    else:
        read, total = len(answer["skills"]), answer.get("total", 0)
        count = f"{read:,} of {total:,} skills read before the failure"
        print(render_list(answer, count, cli_output.session_words(args)))
    _print_notes(args, answer)
    if failure is not None:
        # Raised after what was read is printed: the caller prints the error and exits 1.
        raise failure
    return 0


def _open_draft_waits(args: argparse.Namespace, server: str | None, answer: dict[str, Any]) -> str:
    """Why the open draft a `show` without `--revision` names may have nobody to publish
    it: the answer of one more read, of that revision and with no file text. "" when no
    draft is open, when the server says nothing, and when the read fails: the skill is
    printed either way."""
    draft = (answer.get("open_draft") or {}).get("revision")
    if args.revision is not None or not draft:
        return ""
    namespace = str(answer.get("namespace") or "")
    fields = {"name": answer.get("name"), "kind": "team", "revision": draft}
    try:
        second = _read(args, server, fields, namespace)
    except (LoomError, httpx.HTTPError, OSError):
        return ""
    return no_publisher_line((second or {}).get("no_publisher"), namespace)


def _show_file(args: argparse.Namespace, answer: dict[str, Any]) -> int:
    """`show --path` of a skill the server answered as found: the one file under the
    notice, or with `--json` the answer. Exit 1, with the reason on standard error, when
    the answer holds no such file: the lines say nothing of a skill the answer did not
    find."""
    files = [*(answer.get("files") or []), *(answer.get("unserved_files") or [])]
    entry = next((f for f in files if f.get("path") == args.path), None)
    if args.json:
        print(json.dumps(answer, indent=2))
    elif entry is not None:
        print(render_file(answer, entry))
    _print_notes(args, answer)
    if entry is not None:
        return 0
    if answer.get("kind") == "team" and not answer.get("revision"):
        # Nothing is published and no revision was named: a draft may hold the file.
        why = f"no revision of {args.skill} is published; name one with --revision N"
    else:
        why = (
            f"{args.skill} holds no file {args.path}; without --path the command prints "
            "SKILL.md and lists the files beside it"
        )
    print(_shown(f"loom skill show: {why}"), file=sys.stderr)
    return 1


def _show(args: argparse.Namespace, server: str | None) -> int:
    namespace, _, name = args.skill.rpartition("/")
    if args.builtin == bool(namespace):
        print(
            "loom skill show: name a namespace's skill <namespace>/<name>, "
            "or a built-in skill <name> with --builtin",
            file=sys.stderr,
        )
        return 2
    one_file = args.path is not None
    if one_file and (not args.path or args.files or args.history or args.evidence):
        print(
            "loom skill show: --path names one file; it goes with --builtin, --revision and "
            "--json, and not with --files, --history or --evidence",
            file=sys.stderr,
        )
        return 2
    fields = {
        "name": name,
        "kind": "builtin" if args.builtin else "team",
        "include_files": args.files,
    }
    if one_file:
        fields["path"] = args.path
    if args.revision is not None:
        fields["revision"] = args.revision
    if args.history:
        fields["history"] = True
    if args.evidence:
        fields["include_evidence"] = True
    answer = _read(args, server, fields, namespace or None)
    if answer is None:
        return 2
    if one_file and answer.get("found"):
        return _show_file(args, answer)
    # A server without the field serves the read and answers no evidence.
    ignored = "include_evidence" in (answer.get("ignored_args") or [])
    if args.json:
        print(json.dumps(answer, indent=2))
    elif answer.get("found"):
        waits = _open_draft_waits(args, server, answer)
        print(render_show(answer, waits, evidence=args.evidence and not ignored))
    _print_notes(args, answer)
    if ignored:
        print("This server answers no evidence: it is one release behind.", file=sys.stderr)
    if not answer.get("found"):
        print("loom skill show: no such skill", file=sys.stderr)
        return 1
    return 0


def _check(args: argparse.Namespace, server: str | None) -> int:
    folder = Path(args.dir)
    try:
        files = read_folder(folder)
    except (FolderError, OSError) as e:
        print(f"loom skill check: {_shown(e)}; nothing was sent", file=sys.stderr)
        return 2
    answer, build = _ask(args, server, OP, {"files": list(files)}, args.namespace)
    if answer is None:
        return 2
    local = local_findings(folder.resolve(), files, answer)
    if args.json:
        print(json.dumps({**answer, "findings": [*answer.get("findings", []), *local]}, indent=2))
    else:
        print(render(answer, local, build))
    _print_notes(args, answer)
    return 0 if answer.get("ok") else 1


def _latest_read(
    args: argparse.Namespace, server: str | None, name: str, *, evidence: bool = False
) -> tuple[int, dict[str, Any]] | None:
    """The number of the skill's latest revision and what `skill.get` answers this
    caller for it, with its history; `evidence` asks for the rows it cites too. 0 and
    an empty answer when the namespace holds no such skill; None when the server does
    not serve a read."""
    # One page holds every skill of a namespace: the query keeps each skill whose name
    # or description holds `name`, and 200 is the op's largest page and the most skills
    # a namespace holds.
    listing = {
        "namespace_scope": "this",
        "kind": "team",
        "state": "all",
        "query": name,
        "limit": 200,
    }
    listed, _ = _ask(args, server, LIST_OP, listing, args.namespace)
    if listed is None:
        return None
    rows = [s for s in listed.get("skills") or [] if s.get("name") == name]
    latest = int(rows[0].get("latest_revision") or 0) if rows else 0
    if not latest:
        return 0, {}
    fields: dict[str, Any] = {"name": name, "revision": latest, "history": True}
    if evidence:
        fields["include_evidence"] = True
    got = _read(args, server, fields, args.namespace)
    return None if got is None else (latest, got)


def _replaced(args: argparse.Namespace, server: str | None, name: str) -> dict[str, Any] | None:
    """The mapping of `replaced_of` for the skill's latest revision; None when the
    server does not serve a read."""
    read = _latest_read(args, server, name)
    return None if read is None else replaced_of(*read)


def replaced_of(latest: int, got: dict[str, Any]) -> dict[str, Any]:
    """The skill's latest revision as the server answered it to this caller: its number,
    state, author and when it was saved. An empty mapping when the namespace holds no
    such skill."""
    if not latest:
        return {}
    acts = got.get("history") or []
    saved = [h for h in acts if h.get("act") == "save" and h.get("revision") == latest]
    return {
        "revision": latest,
        "state": got.get("revision_state"),
        "author": got.get("author") or "-",
        "saved_at": saved[-1].get("at") if saved else "",
        # A number a deleted revision held is never given again: the next one is above
        # every act the history shows.
        "next": max([latest, *(int(h.get("revision") or 0) for h in acts)]) + 1,
    }


# The entries one draft cites, as the server bounds them.
EVIDENCE_MAX = 50
_EVIDENCE_KINDS = ("run", "memory")


def evidence_entries(values: list[str]) -> list[dict[str, str]] | str:
    """The `--evidence` values as the entries `skill.save` takes, in order, or the
    sentence that says why they are not. A value is split at its first two colons: the
    id is everything after the second."""
    if len(values) > EVIDENCE_MAX:
        return f"a draft cites at most {EVIDENCE_MAX} entries"
    entries: list[dict[str, str]] = []
    for value in values:
        kind, _, rest = value.partition(":")
        namespace, _, id = rest.partition(":")
        if kind not in _EVIDENCE_KINDS or not namespace or not id:
            return "name evidence as run:<namespace>:<run id> or memory:<namespace>:<memory id>"
        entries.append({"kind": kind, "namespace": namespace, "id": id})
    return entries


def _entry_key(entry: dict[str, Any]) -> tuple[str, str, str]:
    """An entry as the server compares it: a memory's id in its canonical form."""
    kind, id = str(entry.get("kind")), str(entry.get("id"))
    if kind == "memory":
        try:
            id = str(uuid.UUID(id))
        except ValueError:
            pass
    return kind, str(entry.get("namespace")), id


def replaced_evidence_count(got: dict[str, Any]) -> int | None:
    """How many entries the revision a save would replace cites, from a read that asked
    for its evidence; None when the server answered no count: one a release behind
    ignores the flag."""
    if "include_evidence" in (got.get("ignored_args") or []) or "evidence_count" not in got:
        return None
    return int(got["evidence_count"])


def evidence_drop_line(got: dict[str, Any], evidence: list[dict[str, str]]) -> str:
    """What a save over the revision `got` answers does to the evidence that revision
    cites; "" when it cites none, when the server answered no count, and when this
    save's entries are the same set as the entries answered with none withheld. An
    entry the server withheld counts as dropped: this caller could not cite it."""
    count = replaced_evidence_count(got)
    if not count:
        return ""
    mine = {_entry_key(entry) for entry in evidence}
    answered = {_entry_key(entry) for entry in got.get("evidence") or []}
    if not got.get("evidence_withheld") and answered == mine:
        return ""
    cited = "1 entry" if count == 1 else f"{count} entries"
    return f"Revision {got.get('revision')} cites {cited}; this save cites {len(mine) or 'none'}."


def replaced_plan(
    args: argparse.Namespace, server: str | None, name: str, evidence: list[dict[str, str]]
) -> tuple[dict[str, Any], str] | None:
    """What a save of `name` would replace, with the count of the evidence that revision
    cites, and the line of `evidence_drop_line`; None when the server does not serve a
    read."""
    read = _latest_read(args, server, name, evidence=True)
    if read is None:
        return None
    latest, got = read
    replaced = replaced_of(latest, got)
    count = replaced_evidence_count(got)
    if replaced and count is not None:
        replaced["evidence_count"] = count
    return replaced, evidence_drop_line(got, evidence)


def replaces_lines(replaced: dict[str, Any]) -> list[str]:
    """The revision a new draft would be and the one it would replace, from the mapping
    of `_replaced`."""
    if not replaced:
        return ["next revision: 1 (a new skill)", "replaces: nothing"]
    return [
        f"next revision: {replaced['next']}",
        f"replaces: revision {replaced['revision']} ({replaced['state']}), saved by "
        f"{replaced['author']} at {replaced['saved_at']}",
    ]


def render_plan(
    folder: str,
    namespace: str,
    replaced: dict[str, Any],
    evidence: list[dict[str, str]] | None = None,
    dropped: str = "",
    *,
    source_class: str = "",
    given: Sequence[str] = (),
    session: Sequence[str] = (),
) -> str:
    """What a save would do, and the command that does it, each word quoted for a shell.
    `dropped` is the line of `evidence_drop_line`. A `source_class` declared for the plan
    is named, and the command carries it: a save run from the plan without it would
    record the text as the writer's own. `given` holds the other flags of the run the
    save sends, each with its value, and `session` the session options the run was given
    (`cli_output.session_words`): the command saves what the plan showed, on the server
    the plan read."""
    command = ["loom", "skill", "save", folder, "--namespace", namespace, "--apply"]
    lines = replaces_lines(replaced)
    if replaced:
        command += ["--expected-revision", str(replaced["revision"])]
    if dropped:
        lines.append(dropped)
    if source_class:
        lines.append(f"source class: {source_class}")
        command += ["--source-class", source_class]
    if evidence:
        lines.append(f"evidence: {len(evidence)} entries")
        for entry in evidence:
            cited = f"{entry['kind']}:{entry['namespace']}:{entry['id']}"
            lines.append(f"  {cited}")
            command += ["--evidence", cited]
        lines.append("The server checks at the save that each exists and that this token reads it.")
    lines.append("nothing was saved. To save this folder as a draft:")
    # A line feed and a tab of a quoted value stay as they are: a shell would send the
    # escape printed in their place.
    run = _shown(cli_output.shell_command([*command, *given], session), keep="\t\n")
    return "\n".join(_shown(line) for line in lines) + f"\n  {run}"


def render_saved(answer: dict[str, Any], expected: int, *, findings: bool = True) -> str:
    """The answer of `skill.save` as text. A save that wrote prints the findings of its
    answer first, unless the caller prints them itself (`findings=False`)."""
    name = f"{answer.get('namespace')}/{answer.get('name')}"
    if answer.get("written"):
        found = (answer.get("findings") or []) if findings else []
        line = (
            f"saved {name} revision {answer.get('revision')} as a draft "
            f"(content_sha256 {answer.get('content_sha256')})"
        )
        # The server's own words for what happens next; a server one release behind
        # answers none, and its code, or a line that holds whatever the rule, stands in.
        waits = (
            answer.get("next")
            or no_publisher_line(answer.get("no_publisher"), answer.get("namespace"))
            or f"The draft is not served until an administrator of {answer.get('namespace')} "
            "publishes it."
        )
        lines = [*(_note_line("finding", f) for f in found), line, waits]
        return "\n".join(_shown(printed) for printed in lines)
    elif answer.get("conflict"):
        current = answer.get("current") or {}
        line = (
            f"conflict: {name} is at revision {current.get('revision')} (content_sha256 "
            f"{current.get('content_sha256') or '-'}), and this save was made from revision "
            f"{expected}. Nothing was saved."
        )
    elif answer.get("refusals"):
        lines = [_note_line("refused", r) for r in answer["refusals"]]
        lines.append(f"refused: {len(answer['refusals'])} rules broken. Nothing was saved.")
        return "\n".join(_shown(line) for line in lines)
    else:
        line = (
            f"unchanged: revision {answer.get('revision')} of {name} already holds these "
            "files. Nothing was saved."
        )
    return _shown(line)


def _save(args: argparse.Namespace, server: str | None) -> int:
    # Imported here: the module takes its helpers from this one.
    from loom import cli_skill_from_memory

    if fault := cli_skill_from_memory.fault(args):
        print(f"loom skill save: {fault}; nothing was sent", file=sys.stderr)
        return 2
    if args.from_memory:
        return cli_skill_from_memory.save(args, server)
    folder = Path(args.dir)
    try:
        files = read_folder(folder)
    except (FolderError, OSError) as e:
        print(f"loom skill save: {_shown(e)}; nothing was sent", file=sys.stderr)
        return 2
    evidence = evidence_entries(args.evidence)
    if isinstance(evidence, str):
        print(f"loom skill save: {evidence}; nothing was sent", file=sys.stderr)
        return 2
    if not args.apply:
        return _plan(args, server, folder, files, evidence)
    # The number the caller gave, never one read here: a save replaces only a revision
    # its writer has seen.
    expected = args.expected_revision or 0
    fields: dict[str, Any] = {"files": list(files), "expected_revision": expected}
    if args.note:
        fields["note"] = args.note
    source = {"repo": args.source_repo, "path": args.source_path, "commit": args.source_commit}
    if any(source.values()):
        fields["source"] = {key: value for key, value in source.items() if value}
    if args.source_class:
        # Sent only when declared: without it the server records the text as asserted.
        fields["source_class"] = args.source_class
    if evidence:
        fields["evidence"] = evidence
    return send_save(args, server, fields, expected)


def send_save(
    args: argparse.Namespace, server: str | None, fields: dict[str, Any], expected: int
) -> int:
    """Send one `skill.save` of `fields` and print its answer: the exit code of a save,
    0 when stored or unchanged, 1 on a refusal, a conflict or evidence the server did
    not record, 2 when the server does not serve the op."""
    answer, _ = _ask(args, server, SAVE_OP, fields, args.namespace)
    if answer is None:
        return 2
    print(json.dumps(answer, indent=2) if args.json else render_saved(answer, expected))
    _print_notes(args, answer)
    refused = bool(answer.get("conflict") or answer.get("refusals"))
    if "evidence" in (answer.get("ignored_args") or []):
        # A server without the field serves the save and stores no evidence.
        print(
            "This server did not record the evidence: it is one release behind. Save again "
            "after the upgrade.",
            file=sys.stderr,
        )
        return 1
    return 1 if refused else 0


def _plan(
    args: argparse.Namespace,
    server: str | None,
    folder: Path,
    files: FolderFiles,
    evidence: list[dict[str, str]],
) -> int:
    """`save` without `--apply`: reads only. The notes printed are those of the check:
    the plan's other reads are not printed, so neither are theirs."""
    answer, build = _ask(args, server, OP, {"files": list(files)}, args.namespace)
    if answer is None:
        return 2
    local = local_findings(folder.resolve(), files, answer)
    replaced: dict[str, Any] = {}
    dropped = ""
    if answer.get("ok"):
        held = replaced_plan(args, server, str(answer.get("name") or ""), evidence)
        if held is None:
            return 2
        replaced, dropped = held
    if args.json:
        report = {**answer, "findings": [*answer.get("findings", []), *local]}
        plan: dict[str, Any] = {"check": report, "replaces": replaced or None}
        if evidence:
            plan["evidence"] = evidence
        if args.source_class:
            plan["source_class"] = args.source_class
        print(json.dumps(plan, indent=2))
    else:
        print(render(answer, local, build))
        if answer.get("ok"):
            # The flags the save sends beside the ones the plan names.
            sent = {
                "--note": args.note,
                "--source-repo": args.source_repo,
                "--source-path": args.source_path,
                "--source-commit": args.source_commit,
            }
            print(
                render_plan(
                    args.dir,
                    args.namespace,
                    replaced,
                    evidence,
                    dropped,
                    source_class=args.source_class or "",
                    given=[word for flag, value in sent.items() if value for word in (flag, value)],
                    session=cli_output.session_words(args),
                )
            )
    _print_notes(args, answer)
    return 0 if answer.get("ok") else 1


def delete_plan(revision: int, answer: dict[str, Any]) -> dict[str, Any] | None:
    """What a delete of `revision` (0: the whole skill) would remove, from a read of the
    skill with its history: the revisions that go and the published one, 0 when none
    is. None when there is no such skill or revision."""
    # The history holds a `save` act for each revision that was not deleted.
    saves = [h for h in answer.get("history") or [] if h.get("act") == "save"]
    held = sorted({int(h.get("revision") or 0) for h in saves})
    if not answer.get("found") or not held or (revision and revision not in held):
        return None
    return {
        "revisions": [revision] if revision else held,
        # Read without a revision, the answer names the published one.
        "published_revision": int(answer.get("revision") or 0),
    }


def render_delete_plan(
    skill: str, revision: int, plan: dict[str, Any], session: Sequence[str]
) -> str:
    """The plan as text, and the command that deletes, which ends with `session`, the
    session options the run was given."""
    words = ["loom", "skill", "delete", skill, "--apply"]
    if revision:
        lines = [f"would delete: revision {revision} of {skill}"]
        words += ["--revision", str(revision)]
    else:
        numbers = ", ".join(str(n) for n in plan["revisions"])
        lines = [f"would delete: every revision of {skill} ({numbers}), and the skill"]
    published = plan["published_revision"]
    if not published:
        lines.append("no revision is published")
    elif published in plan["revisions"]:
        lines.append(
            f"revision {published} is the published one: the skill stops being served, and "
            "no older revision is served in its place"
        )
    else:
        lines.append("the published revision is not among them")
    command = cli_output.printed_command(words, session)
    lines += ["the audit rows stay", "nothing was deleted. To delete:", f"  {command}"]
    return "\n".join(_shown(line) for line in lines)


def render_deleted(skill: str, revision: int, answer: dict[str, Any]) -> str:
    """The answer of `skill.delete` as text: what the call deleted, then whether the
    deleted text has left the table."""
    what = f"revision {revision} of {skill}" if revision else skill
    count = int(answer.get("deleted_revisions") or 0)
    if not count:
        lines = [f"nothing was deleted: there is no {what}, or it was deleted before"]
    elif revision:
        lines = [f"deleted {what}"]
    else:
        lines = [f"deleted {what}: {count} revision{'' if count == 1 else 's'}"]
    if answer.get("archived"):
        lines.append("the skill is archived: no revision is served")
    scope = "this revision" if revision else "this skill"
    lines.append(
        f"no text of {scope} is left in the table"
        if answer.get("text_removed")
        else "removal started; run the command again to confirm"
    )
    return "\n".join(_shown(line) for line in lines)


def _delete(args: argparse.Namespace, server: str | None) -> int:
    namespace, _, name = args.skill.rpartition("/")
    if not namespace or not name:
        print("loom skill delete: name the skill <namespace>/<name>", file=sys.stderr)
        return 2
    # The op reads 0 as the whole skill, so a number below 1 is never sent: a script
    # that passes a number it read would delete every revision.
    if args.revision is not None and args.revision < 1:
        print(
            "loom skill delete: --revision takes a number from 1; leave it out to delete "
            "the whole skill",
            file=sys.stderr,
        )
        return 2
    revision = args.revision or 0
    if not args.apply:
        answer = _read(args, server, {"name": name, "history": True}, namespace)
        if answer is None:
            return 2
        plan = delete_plan(revision, answer)
        if plan is not None:
            print(
                json.dumps(plan, indent=2)
                if args.json
                else render_delete_plan(args.skill, revision, plan, cli_output.session_words(args))
            )
        # The plan is built here and holds neither key, so the read's notes follow it
        # with `--json` too.
        print_notes(answer)
        if plan is None:
            missing = f"revision {revision} of {args.skill}" if revision else args.skill
            print(f"loom skill delete: there is no {_shown(missing)}", file=sys.stderr)
            return 1
        return 0
    answer, _ = _ask(args, server, DELETE_OP, {"name": name, "revision": revision}, namespace)
    if answer is None:
        return 2
    shown = (
        json.dumps(answer, indent=2) if args.json else render_deleted(args.skill, revision, answer)
    )
    print(shown)
    _print_notes(args, answer)
    return 0


def _texts(answer: dict[str, Any]) -> dict[str, str]:
    """The files of a read made with `include_files`, by path: `SKILL.md` and the files
    beside it, served or not."""
    content = answer.get("content") or answer.get("unserved_content") or ""
    files = answer.get("files") or answer.get("unserved_files") or []
    texts = {str(f.get("path")): str(f.get("text") or "") for f in files}
    return {"SKILL.md": str(content), **texts} if content else texts


# What a diff says of a file that differs with no line to show, in the place of its
# lines: the hash of a revision covers every file and every byte of its text.
_SAME_LINES = "\\ The files differ only in line endings or the final newline."
_EMPTY_FILE = "\\ The file is empty."


def diff_lines(base: dict[str, str], review: dict[str, str], labels: tuple[str, str]) -> list[str]:
    """A unified diff of each file whose text differs or that one side lacks, by path;
    empty when none does. A file with no line to show keeps its two header lines, over
    a remark."""
    lines: list[str] = []
    for path in sorted({*base, *review}):
        both = path in base and path in review
        before, after = base.get(path, ""), review.get(path, "")
        if both and before == after:
            continue
        old = f"{labels[0]}/{path}" if path in base else "/dev/null"
        new = f"{labels[1]}/{path}" if path in review else "/dev/null"
        changed = list(
            difflib.unified_diff(before.splitlines(), after.splitlines(), old, new, lineterm="")
        )
        # Texts equal line by line differ in what ends their lines; a file one side
        # lacks has no line only when it is empty.
        lines += changed or [f"--- {old}", f"+++ {new}", _SAME_LINES if both else _EMPTY_FILE]
    return lines


def render_diff(
    skill: str, lines: list[str], review: dict[str, Any], session: Sequence[str]
) -> str:
    """The diff, then the revision and hash it showed and the command that publishes
    them, which ends with `session`, the session options the run was given."""
    revision, sha = review.get("revision"), review.get("content_sha256")
    publish = ["loom", "skill", "publish", skill, "--revision", str(revision)]
    publish += ["--sha256", str(sha), "--apply"]
    shown = [_shown(line, keep="\t") for line in lines] or ["no file differs"]
    shown += [
        "",
        _shown(f"revision {revision} ({review.get('revision_state')})  content_sha256 {sha}"),
        "To publish the revision this diff showed:",
        f"  {cli_output.printed_command(publish, session)}",
    ]
    return "\n".join(shown)


def _diff(args: argparse.Namespace, server: str | None) -> int:
    named = _named(args)
    if named is None:
        return 2
    namespace, name = named
    if args.dir and args.base is not None:
        print("loom skill diff: give --from or a folder, not both", file=sys.stderr)
        return 2
    # The folder is read before any request: one that is not compared sends nothing.
    folder: dict[str, str] | None = None
    if args.dir:
        try:
            folder = {str(f["path"]): str(f["text"]) for f in read_folder(Path(args.dir))}
        except (FolderError, OSError) as e:
            print(f"loom skill diff: {_shown(e)}", file=sys.stderr)
            return 2
    # The first read answers the published revision, or the one --from names, with the
    # open draft's number; the second the revision under review.
    asked = {"name": name, "include_files": True, "revision": args.base or 0}
    first = _read(args, server, asked, namespace)
    if first is None:
        return 2
    target = args.to or int((first.get("open_draft") or {}).get("revision") or 0)
    if not first.get("found") or not target:
        print_notes(first)
        missing = "no such skill or revision" if not first.get("found") else "no open draft"
        print(f"loom skill diff: {missing}; name the revision with --to", file=sys.stderr)
        return 1
    review = _read(args, server, {**asked, "revision": target}, namespace)
    if review is None:
        return 2
    if not review.get("found"):
        print_notes(first, review)
        missing = f"there is no revision {target} of {_shown(args.skill)}"
        print(f"loom skill diff: {missing}", file=sys.stderr)
        return 1
    # The side the revision under review is compared with: the folder when one is
    # given, else the revision `first` read (nothing, when none is published and none
    # was named).
    base, label = _texts(first), f"{args.skill}@{first.get('revision') or 0}"
    if folder is not None:
        base, label = folder, args.dir
    lines = diff_lines(base, _texts(review), (label, f"{args.skill}@{target}"))
    if args.json:
        report = {
            "from": label,
            "revision": target,
            "content_sha256": review.get("content_sha256"),
            "revision_state": review.get("revision_state"),
            "diff": lines,
        }
        print(json.dumps(report, indent=2))
    else:
        print(render_diff(args.skill, lines, review, cli_output.session_words(args)))
    # The report is built from the two reads and holds neither key, so their notes
    # follow it with `--json` too.
    print_notes(first, review)
    return 0


def _unserved(answer: dict[str, Any]) -> list[str]:
    """The names of an answer's `operations` the server does not serve, in the order
    answered; none for an answer without the field."""
    return [str(op.get("name")) for op in answer.get("operations") or [] if not op.get("known")]


def _unserved_lines(names: list[str]) -> list[str]:
    """The sentence that names them, then one name a line; no line for none. It
    refuses nothing: a skill may name an operation of another server version, or a
    tool of its host."""
    if not names:
        return []
    noun = "operation" if len(names) == 1 else "operations"
    head = f"Names {len(names)} {noun} this server does not serve:"
    return [head, *(f"  {name}" for name in names)]


def decision_plan(decision: str, answer: dict[str, Any], judged: object) -> dict[str, Any] | None:
    """What a decision would do: from a read of the skill (`answer`), the revision, its
    hash and author and the state now; from the server's dry run of the decision
    (`judged`: its answer, or the message of the refusal it would get), the state after
    and whether the publish would be the caller's own (`self_published`); for a publish,
    the operations the revision names that the server does not serve. `state_after` is
    empty and `refused` holds the server's words when it would refuse. An archive is
    planned on the skill's state; None when the read found nothing to decide."""
    if not answer.get("found"):
        return None
    state = "state" if decision == "archive" else "revision_state"
    now = str(answer.get(state) or "")
    after = str(judged.get(state) or "") if isinstance(judged, dict) else ""
    return {
        "decision": decision,
        "revision": int(answer.get("revision") or 0),
        "content_sha256": str(answer.get("content_sha256") or ""),
        "author": str(answer.get("author") or "-"),
        "state_now": now,
        "state_after": after,
        "refused": "" if isinstance(judged, dict) else str(judged),
        "changes": bool(after) and after != now,
        "self_published": isinstance(judged, dict) and bool(judged.get("self_published")),
        "unknown_operations": _unserved(answer) if decision == "publish" else [],
    }


def render_decision_plan(skill: str, plan: dict[str, Any], command: str) -> str:
    """The plan as text, and the command that decides."""
    lines = [
        f"{skill} revision {plan['revision']}" if plan["revision"] else skill,
        f"  content_sha256  {plan['content_sha256'] or '-'}",
        f"  author          {plan['author']}",
        f"  state now       {plan['state_now']}",
        f"  state after     {plan['state_after'] or 'unchanged: the server would refuse'}",
        *_unserved_lines(plan["unknown_operations"]),
    ]
    run = ""
    if plan["refused"]:
        lines.append(f"nothing was decided, and `{plan['decision']}` would be refused:")
        lines.append(f"  {plan['refused']}")
    elif not plan["changes"]:
        lines.append("nothing was decided, and nothing would change.")
    else:
        if plan["self_published"]:
            lines.append("You contributed to this revision: the publish is recorded as yours.")
        lines.append(f"nothing was decided. To {plan['decision']}:")
        # A line feed and a tab of the quoted note stay as they are: a shell would send
        # the escape printed in their place. The command holds the caller's own words.
        run = "\n  " + _shown(command, keep="\t\n")
    return "\n".join(_shown(line) for line in lines) + run


# The statuses of a refusal the caller can act on: the server would answer the decision
# the same. Any other failure (a token it does not take, a limit, the server's own)
# raises, as a decision's does.
def _refusal_status(status: int) -> bool:
    return 400 <= status < 500 and status not in (401, 429)


async def _preview(
    args: argparse.Namespace,
    server: str | None,
    asked: dict[str, Any],
    sent: dict[str, Any],
    namespace: str,
) -> tuple[dict[str, Any], object] | None:
    """The read of the skill and the server's dry run of the decision, in one session:
    the dry run's answer, or the message of the refusal it would get (None when the read
    found nothing). None, said on standard error, when the server does not serve
    `skill.get` or `skill.decide`, or does not judge a decision without making it, or
    when a replica of an older build made it instead (`NotAppliedError`)."""
    async with _session(args, server, namespace) as agent:
        caps = await agent.capabilities()
        for op in (GET_OP, DECIDE_OP):
            if not caps.has(op):
                _not_served(args, op)
                return None
        if "dry_run" not in (caps.ops[DECIDE_OP].get("request_fields") or ()):
            print(
                f"loom skill {args.action}: this server does not judge a decision before it "
                "is made. Read the revision with `loom skill show`, then run the command "
                "with --apply.",
                file=sys.stderr,
            )
            return None
        read = await agent.call(GET_OP, **asked, consumer=INSPECT_CONSUMER)
        if not read.get("found"):
            return read, None
        try:
            return read, await agent.call(DECIDE_OP, **sent, dry_run=True)
        except NotAppliedError:
            # A replica of an older build answered: it ignored `dry_run` and decided.
            print(
                f"loom skill {args.action}: a server of an older build made the decision "
                "instead of judging it. Read the skill with `loom skill show` to see its "
                "state.",
                file=sys.stderr,
            )
            return None
        except LoomError as e:
            if not _refusal_status(e.status):
                raise
            return read, str(e.detail.get("message") or e)


def render_decided(skill: str, answer: dict[str, Any]) -> str:
    """The answer of `skill.decide` as text: the revision and the skill as the call
    left them, then the operations a published revision names that the server does not
    serve."""
    revision, published = answer.get("revision"), answer.get("published_revision")
    what = f"{skill} revision {revision} is {answer.get('revision_state')}" if revision else skill
    serving = f"revision {published} is served" if published else "no revision is served"
    result = f"{what}; the skill is {answer.get('state')}: {serving}"
    return "\n".join(_shown(line) for line in (result, *_unserved_lines(_unserved(answer))))


def _decide(args: argparse.Namespace, server: str | None) -> int:
    """`publish`, `reject` and `archive`: the plan from a read, or with `--apply` the
    decision. The fields sent are the flags given: none is filled from a read."""
    named = _named(args)
    if named is None:
        return 2
    namespace, name = named
    decision = args.action
    sent: dict[str, Any] = {"name": name, "decision": decision}
    words = ["loom", "skill", decision, args.skill]
    if decision != "archive":
        sent["revision"] = args.revision
        words += ["--revision", str(args.revision)]
    if decision == "publish":
        sent["approved_sha256"] = args.sha256
        words += ["--sha256", args.sha256]
    elif args.note:
        sent["note"] = args.note
        words += ["--note", args.note]
    if args.apply:
        answer, _ = _ask(args, server, DECIDE_OP, sent, namespace)
        if answer is None:
            return 2
        print(json.dumps(answer, indent=2) if args.json else render_decided(args.skill, answer))
        _print_notes(args, answer)
        return 0
    asked: dict[str, Any] = {"name": name, "revision": sent.get("revision", 0)}
    previewed = asyncio.run(_preview(args, server, asked, sent, namespace))
    if previewed is None:
        return 2
    read, judged = previewed
    plan = decision_plan(decision, read, judged)
    if plan is None:
        print_notes(read)
        print(f"loom skill {decision}: no such skill or revision", file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(plan, indent=2))
    else:
        command = cli_output.shell_command([*words, "--apply"], cli_output.session_words(args))
        print(render_decision_plan(args.skill, plan, command))
    # The plan is built here and holds neither key, so the read's notes follow it with
    # `--json` too.
    print_notes(read)
    return 0 if plan["state_after"] else 1


def run(args: argparse.Namespace, server: str | None) -> int:
    """Run `loom skill <action>`; a request that fails raises, as every command's does."""
    from loom import cli_skill_fork, cli_skill_pull, cli_skill_usage

    actions = {
        "list": _list,
        "show": _show,
        "diff": _diff,
        "check": _check,
        "save": _save,
        "publish": _decide,
        "reject": _decide,
        "archive": _decide,
        "delete": _delete,
        "pull": cli_skill_pull.pull,
        "status": cli_skill_pull.status,
        "usage": cli_skill_usage.usage,
        "fork": cli_skill_fork.fork,
    }
    return actions[args.action](args, server)
