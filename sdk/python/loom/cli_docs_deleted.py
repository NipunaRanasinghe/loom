"""`loom docs deleted`: the namespace's deleted documents a restore can still bring back,
with why each was deleted and the command that restores it."""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from loom._not_applied import not_applied
from loom.cli_docs import (
    CLI_TEXT,
    EXIT_NEGATIVE,
    EXIT_OK,
    add_command,
    line,
    positive,
    refuse_not_applied,
)
from loom.cli_holds import cause_words
from loom.cli_output import (
    notes,
    option,
    print_note_lines,
    printed_command,
    session_words,
    typed_command,
)

if TYPE_CHECKING:
    from loom.agent import Agent

DESCRIPTION = """List the namespace's deleted documents that can still be restored, newest
first, with why each was deleted and the decisions a restore brings back. PREFIX keeps the
addresses that start with it. Documents deleted for good are not listed.

Each document is one line, then the command that restores it, as `loom call` takes it.
A document its source's exclusion list names is let back in through the source instead:
a restored copy would be deleted again at the source's next sync. A moved document is
restored, or moved back, from where it went: a restore here would leave it in both places.

Exit 0 when a document was listed, 1 when none was, 2 when it could not run or the server
does not support it."""

LIST_OP = "knowledge.list"
DEFAULT_LIMIT = 50  # documents one call lists unless --limit says
# The reasons whose source may delete a restored copy again: their note line's key.
_NOTES = {"store_retired": "cli.deleted.note_store", "copy_expired": "cli.deleted.note_copy"}


def add_parser(actions: Any, common: argparse.ArgumentParser) -> None:
    p = add_command(
        actions,
        common,
        "deleted",
        "list the deleted documents a restore can still bring back",
        description=DESCRIPTION,
    )
    p.add_argument("prefix", nargs="?", metavar="PREFIX", help="only addresses under it")
    p.add_argument(
        "--limit",
        type=positive,
        default=DEFAULT_LIMIT,
        help=f"documents to list (default {DEFAULT_LIMIT})",
    )
    p.add_argument("--cursor", help="continue from the cursor a listing printed")


async def run_deleted(args: argparse.Namespace, agent: Agent) -> int:
    """One page of deleted documents, each with its action line; the cursor of the next
    page, when there is one, on the last line."""
    sent: dict[str, Any] = {"deleted_only": True, "limit": args.limit}
    if args.prefix:
        sent["uri_prefix"] = [args.prefix]
    if args.cursor:
        sent["cursor"] = args.cursor
    answer = await agent.call(LIST_OP, sent)
    if names := not_applied(answer, sent):
        return refuse_not_applied(names, what="listed")
    rows = answer.get("rows") or []
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
    else:
        session = session_words(args)
        for row in rows:
            for text in row_lines(row, namespace=agent.namespace, session=session):
                print(line(text))
        if cursor := answer.get("next_cursor"):
            # The prefix as typed: its escape would reach the next run as another prefix.
            typed = ["loom", "docs", "deleted", *([args.prefix] if args.prefix else [])]
            served = [*option("--cursor", str(cursor)), *option("--namespace", agent.namespace)]
            command = typed_command(typed, (), [*served, *session])
            print(line(CLI_TEXT["cli.deleted.more"].format(command=command)))
    print_note_lines(notes(answer))
    return EXIT_OK if rows else EXIT_NEGATIVE


def row_lines(row: Mapping[str, Any], *, namespace: str, session: Sequence[str]) -> list[str]:
    """The document's line, then its note line when its source may delete a restored copy
    again, then the command that restores it or lets it back in. The command names the
    namespace that was listed, then `session`, the session options of the listing's run:
    it acts where the listing read, never at `loom call`'s own default."""
    reason = str(row.get("deleted_reason") or "")
    source = str(row.get("deleted_source") or "")
    who = f" by {row['deleted_by']}" if row.get("deleted_by") else ""
    # Where a move took it, its one restore point, when the caller reads it.
    went = str(row.get("moved_to") or "")
    words = CLI_TEXT[f"cli.deleted.{reason or 'person'}"].format(
        who=who, source=source, cause=cause_words(reason), where=went or "another namespace"
    )
    head = "  ".join(
        part
        for part in (_when(row.get("deleted_at")), row["source_uri"], row.get("title") or "")
        if part
    )
    uri = str(row["source_uri"])
    listed = option("--namespace", namespace)
    if reason == "excluded":
        remove = "remove:=" + json.dumps([uri])
        command = ["loom", "call", "knowledge.source.exclude", f"name={source}", remove, *listed]
        return [
            f"{head}  {words}",
            CLI_TEXT["cli.deleted.let_in"].format(command=printed_command(command, session)),
        ]
    if row.get("past_retention"):
        # A restored copy would be live again past its source's retention, and deleted for
        # good at the source's next pass: no command restores it.
        name = _retention_source(row)
        days = int(row.get("retention_days") or 0)
        past = CLI_TEXT["cli.deleted.past_retention"].format(source=name, days=days)
        return [
            f"{head}  {words}{past}",
            CLI_TEXT["cli.deleted.not_restorable"].format(source=name),
        ]
    if reason == "moved":  # a restore would leave it in both places
        return [
            f"{head}  {words}",
            CLI_TEXT["cli.deleted.move_back"].format(where=went or "where it went"),
        ]
    out = [f"{head}  {words}{_decisions(row)}"]
    if reason in _NOTES:
        out.append(CLI_TEXT[_NOTES[reason]].format(source=source))
    # JSON, as `remove` above, where the printer would escape a character of the address.
    field = f"source_uri={uri}" if uri.isprintable() else "source_uri:=" + json.dumps(uri)
    command = ["loom", "call", "knowledge.restore", field, *listed]
    out.append(CLI_TEXT["cli.deleted.restore"].format(command=printed_command(command, session)))
    return out


def _retention_source(row: Mapping[str, Any]) -> str:
    """The source whose retention the server judged: the row's first `source:` tag, by
    name."""
    names = sorted(
        str(t).removeprefix("source:")
        for t in row.get("tags") or []
        if str(t).startswith("source:")
    )
    return names[0] if names else str(row.get("deleted_source") or "")


def _decisions(row: Mapping[str, Any]) -> str:
    """What a restore brings back of the decisions the cascade retired: how many, and by
    when; or that none comes back; '' when none was retired or is due to be."""
    n = int(row.get("decisions_restorable") or 0)
    if n:
        key = "cli.deleted.decisions_one" if n == 1 else "cli.deleted.decisions"
        until = _day(row.get("decisions_restorable_until"))
        return CLI_TEXT[key].format(n=n, until=until)
    if int(row.get("decisions_retired") or 0):
        return CLI_TEXT["cli.deleted.decisions_gone"]
    return ""


def _parsed(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        at = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return at.replace(tzinfo=UTC) if at.tzinfo is None else at.astimezone(UTC)


def _when(value: object) -> str:
    """A deletion time as `2026-12-03 14:12 UTC`; the text as sent when it does not parse."""
    at = _parsed(value)
    return at.strftime("%Y-%m-%d %H:%M UTC") if at else str(value or "")


def _day(value: object) -> str:
    at = _parsed(value)
    return at.strftime("%Y-%m-%d") if at else str(value or "")
