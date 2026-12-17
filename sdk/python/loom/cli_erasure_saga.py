"""`loom erasure speaker erase`, `loom erasure status` and `loom erasure list`: erase what a
saved speaker preview answered, and follow the erasures.

  loom erasure speaker erase --preview-file ana.json --reference PRIV-4411 --confirm erase
  loom erasure speaker erase --preview-file ana.json --report REPORT_ID --confirm erase
  loom erasure status ERASURE_ID
  loom erasure list --email ana@acme.com

`erase` reads a file `loom erasure speaker preview --save` wrote and sends the request
built from it (`loom.erasure.speaker_request_from_preview`). Before it asks, it prints the
namespaces the preview did not check, the mirrored sources it does not change, and the
selected documents that match by name only. The file is deleted once the erasure started
(`--keep-preview` keeps it). `--report` names the removal request the erasure answers: the
erasure takes it, and resolves it when it finishes. Exit 0 on an answer, 1 when the server
refuses, 2 on a usage error.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import sys
from collections.abc import Mapping, Sequence
from typing import Any, Final

from loom import cli_output, cli_text
from loom.cli_curator import _line, _session, _session_options
from loom.cli_docs import _escaped
from loom.errors import LoomError, NotAppliedError

CONFIRM_WORD: Final = "erase"
NAME_ONLY_LINES: Final = 50
LIST_DEFAULT: Final = 20
_SEP: Final = "  "
_DOT: Final = " · "
_STALE: Final = "This person's words in a selected document changed since the preview."


def add_erase_parser(speaker_cmds: Any) -> None:
    erase = speaker_cmds.add_parser(
        "erase", help="erase what a saved preview answered (admins of its namespaces)"
    )
    erase.add_argument("--preview-file", metavar="FILE", required=True, help="a file --save wrote")
    erase.add_argument(
        "--confirm", metavar="WORD", help=f"{CONFIRM_WORD}, to erase without the prompt"
    )
    erase.add_argument(
        "--delete-naming-decisions",
        action="store_true",
        help="also delete the decisions that name the person without quoting them",
    )
    erase.add_argument(
        "--keep-title",
        action="append",
        default=[],
        metavar="NS/ADDRESS",
        help="keep this title that names the person, as a title line ends (repeatable)",
    )
    erase.add_argument(
        "--no-retitle-later",
        action="store_true",
        help="keep the titles of later meetings that name the person",
    )
    erase.add_argument(
        "--reference", default="", help="the request's ticket id; never the person's name"
    )
    erase.add_argument(
        "--requester", help="who asked for the erasure (default: the signed-in subject)"
    )
    erase.add_argument(
        "--report",
        default="",
        metavar="REPORT_ID",
        help="the removal request this erasure answers; it resolves when the erasure finishes",
    )
    erase.add_argument(
        "--keep-preview", action="store_true", help="keep the preview file once started"
    )
    _session_options(erase)


def add_saga_parsers(cmds: Any) -> None:
    status = cmds.add_parser("status", help="one erasure: what it did and what is left")
    status.add_argument("erasure_id", metavar="ERASURE_ID")
    status.add_argument("--json", action="store_true", help="print the server's answer")
    _session_options(status)
    listing = cmds.add_parser("list", help="recent erasures, newest first")
    listing.add_argument(
        "--email", default="", help="the speaker erasures of the person with this email"
    )
    listing.add_argument("--status", choices=("in_progress", "completed", "failed"))
    listing.add_argument(
        "--limit", type=int, default=LIST_DEFAULT, help=f"rows, 1 to 500 (default {LIST_DEFAULT})"
    )
    listing.add_argument("--json", action="store_true", help="print the server's answer")
    _session_options(listing)


# ============================================================
# Lines
# ============================================================


def _plural(n: int, one: str, many: str) -> str:
    return f"{n:,} {one if n == 1 else many}"


def _when(value: object) -> str:
    return f"{str(value)[:16].replace('T', ' ')} UTC" if value else ""


def scope_text(scope_type: str, scope_value: str) -> str:
    """A scope as a line reads it: a speaker scope as how many identifiers name the
    person (its record holds only their hashes), any other as its value."""
    if scope_type != "speaker":
        return _line(scope_value)
    try:
        return person_text(json.loads(scope_value).get("identifiers") or {})
    except (ValueError, AttributeError, TypeError):
        return "a person"


def person_text(identifiers: Mapping[str, Any]) -> str:
    """How many identifiers of each kind name a person: "a person (1 email, 1 name)"."""
    counts = [int(identifiers.get(k) or 0) for k in ("emails", "slack_user_ids", "speaker_names")]
    words = (("email", "emails"), ("Slack ID", "Slack IDs"), ("name", "names"))
    parts = [_plural(n, *w) for n, w in zip(counts, words, strict=True) if n]
    return f"a person ({', '.join(parts)})" if parts else "a person"


def _waits(row: Mapping[str, Any]) -> str:
    waiting = row.get("waiting_on_holds") or []
    if not waiting:
        return "Left behind: nothing"
    parts = []
    for w in waiting:
        hold = _line(w.get("hold_id")) if w.get("hold_id") else "a released hold"
        what = _plural(int(w.get("documents") or 0), "document waits", "documents wait")
        turns = int(w.get("turns") or 0)
        parts.append(
            f"{what} on {hold}" + (f" ({_plural(turns, 'turn', 'turns')})" if turns else "")
        )
    return f"Left behind: nothing outside legal holds{_DOT}{_DOT.join(parts)}"


def _speaker_lines(s: Mapping[str, Any]) -> list[str]:
    def n(key: str) -> int:
        return int(s.get(key) or 0)

    lines = [
        _DOT.join(
            [
                f"Documents rewritten {n('documents_rewritten'):,}",
                f"turns removed {n('turns_removed'):,}",
                f"titles rewritten {n('titles_rewritten'):,}",
                f"titles kept {n('titles_kept'):,}",
                f"decisions deleted {n('decisions_purged'):,}",
            ]
        ),
        f"Found after the preview: {n('found_after_preview'):,}{_DOT}not erased (name only, "
        f"preview again to include): {n('name_only_not_erased'):,}",
    ]
    if n("deleted_documents_purged"):
        lines.append(f"Deleted documents purged for good: {n('deleted_documents_purged'):,}")
    if n("decisions_outside_scope"):
        lines.append(
            "Decisions in namespaces this erasure could not reach: "
            f"{n('decisions_outside_scope'):,} (an org admin's erasure deletes them)"
        )
    return lines


def status_lines(s: Mapping[str, Any]) -> list[str]:
    """`erasure.status` as a person reads it."""
    head = [f"Erasure {_line(s.get('erasure_id'))} {_line(s.get('scope_type'))}"]
    head.append(scope_text(str(s.get("scope_type") or ""), str(s.get("scope_value") or "")))
    if s.get("reference"):
        head.append(_line(s.get("reference")))
    by = cli_text.actor_text(str(s.get("requester") or ""))
    requested = f"requested {_when(s.get('requested_at'))}" + (f" by {_line(by)}" if by else "")
    state = str(s.get("status") or "")
    ended = _when(s.get("completed_at"))
    lines = [_DOT.join(head)]
    lines.append(f"Status: {state}{' ' + ended if ended else ''} ({requested})")
    if s.get("failure_reason"):
        lines.append(f"Failure: {_line(s.get('failure_reason'))}")
    if s.get("scope_type") == "speaker":
        lines += _speaker_lines(s)
    if residue := s.get("residue") or {}:
        found = ", ".join(f"{_line(t)} {int(c):,}" for t, c in sorted(residue.items()))
        lines.append(f"Residue found: {found}")
    lines.append(_waits(s))
    return lines


def list_lines(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    """Two lines per erasure: the fields a reader splits on two spaces (the full id,
    status, requested time, scope type), then, indented, the scope, reference and a
    speaker erasure's counts."""
    out: list[str] = []
    for r in rows:
        out.append(
            _SEP.join(
                [
                    _line(r.get("erasure_id")),
                    _line(r.get("status")),
                    _when(r.get("requested_at")),
                    _line(r.get("scope_type")),
                ]
            )
        )
        tail = [scope_text(str(r.get("scope_type") or ""), str(r.get("scope_value") or ""))]
        if r.get("reference"):
            tail.append(_line(r.get("reference")))
        if r.get("scope_type") == "speaker":
            tail.append(
                ", ".join(
                    [
                        _plural(int(r.get("documents_rewritten") or 0), "document", "documents"),
                        _plural(int(r.get("turns_removed") or 0), "turn", "turns"),
                        _plural(int(r.get("decisions_purged") or 0), "decision", "decisions"),
                    ]
                )
            )
        tail.append(f"by {_line(cli_text.actor_text(str(r.get('requester') or '')))}")
        out.append("    " + _DOT.join(tail))
    return out or ["No erasures."]


def warning_lines(saved: Mapping[str, Any], path: str, *, session: Sequence[str]) -> list[str]:
    """What an erasure of this saved preview leaves, printed before it is confirmed.
    `session` is the run's session options, which a printed command carries."""
    from loom.cli_erasure import _doc_line, ordered_documents

    answer = saved.get("answer") or {}
    out: list[str] = []
    if left := answer.get("unchecked_namespaces") or []:
        out.append(
            f"{_plural(len(left), 'namespace was', 'namespaces were')} not checked and "
            f"{'is' if len(left) == 1 else 'are'} not erased: preview them with --namespace"
        )
    for b in answer.get("namespaces") or []:
        for u in b.get("unchecked") or []:
            if u.get("reason") == "mirrored_source":
                out.append(
                    f"{_escaped(u.get('source_name'))} ({_line(b.get('namespace'))}) keeps its "
                    "files for the people each is shared with: this erasure does not change "
                    "them. Erasing the namespace removes them."
                )
    by_name = [
        f"  {_doc_line(ns, d)}"
        for ns, d in ordered_documents(answer)
        if d.get("match_basis") == "name_only" and d.get("selected_names")
    ]
    if by_name:
        out.append(
            "These match by name only and can be other people with the same name; their "
            "turns are erased:"
        )
        out += by_name[:NAME_ONLY_LINES]
        if (more := len(by_name) - NAME_ONLY_LINES) > 0:
            words = ["loom", "erasure", "speaker", "preview", "--from-preview", path, "--json"]
            out.append(
                f"{_plural(more, 'more name-only document', 'more name-only documents')}; see "
                f"{cli_output.printed_command(words, session)}"
            )
    return out


# ============================================================
# Run
# ============================================================


def _refused(e: LoomError) -> int:
    message = str(e.detail.get("message") or e)
    print(f"loom erasure: {e.code}: {_line(message)}", file=sys.stderr)
    return 1


def _requester(args: argparse.Namespace, base_url: str | None) -> str:
    """`--requester`, else who the server verifies the caller as (`credentials.whoami`):
    with LOOM_API_KEY set, the key at the server the erasure goes to."""
    if args.requester:
        return str(args.requester)
    from loom import credentials

    return str(credentials.whoami(args.profile, base_url).get("subject") or "")


def _confirmed(args: argparse.Namespace) -> bool | None:
    """True to erase, False when the person typed something else, None when nothing can
    confirm (no --confirm off a terminal, or a --confirm other than the word)."""
    if args.confirm is not None:
        return True if args.confirm == CONFIRM_WORD else None
    if not sys.stdin.isatty():
        return None
    try:
        return input(f"Type {CONFIRM_WORD} to confirm: ").strip() == CONFIRM_WORD
    except EOFError:
        return False


async def _erase(
    args: argparse.Namespace, base_url: str | None, saved: Mapping[str, Any], requester: str
) -> Any:
    from loom.erasure import ErasureClient

    session = argparse.Namespace(**{**vars(args), "namespace": ""})
    async with _session(session, base_url) as agent:
        return await ErasureClient(agent).request_speaker_from_preview(
            saved,
            requester=requester,
            keep_titles=list(args.keep_title),
            include_naming_decisions=args.delete_naming_decisions,
            retitle_later=not args.no_retitle_later,
            reference=args.reference,
            report_id=args.report,
        )


def run_erase(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom erasure speaker erase`."""
    from loom.cli_erasure import _read_saved
    from loom.erasure import speaker_request_from_preview

    path = args.preview_file
    try:
        saved = _read_saved(path)
        requester = _requester(args, base_url)
        # Built once before the prompt, so a usage error refuses before anything is asked.
        speaker_request_from_preview(saved, requester=requester, keep_titles=args.keep_title)
    except (OSError, ValueError) as e:
        print(f"loom erasure: {_line(e)}", file=sys.stderr)
        return 2
    except LoomError as e:
        return _refused(e)
    session = cli_output.session_words(args)
    if warnings := warning_lines(saved, path, session=session):
        print("\n".join(warnings))
    confirmed = _confirmed(args)
    if confirmed is None:
        print(f"loom erasure: erase needs --confirm {CONFIRM_WORD}", file=sys.stderr)
        return 2
    if not confirmed:
        print("Nothing was erased.")
        return 1
    try:
        answer = asyncio.run(_erase(args, base_url, saved, requester))
    except LoomError as e:
        if e.detail.get("reason") == "preview_stale":
            preview = ["loom", "erasure", "speaker", "preview", "--from-preview", path]
            again = cli_output.printed_command([*preview, "--save", path], session)
            print(f"{_STALE} Preview again: {again}", file=sys.stderr)
            return 1
        return _refused(e)
    line = f"Erasure {_line(answer.get('erasure_id'))}"
    if args.reference:
        line += f" ({_line(args.reference)})"
    if args.report:
        line += f" for removal request {_line(args.report)}"
    line += " started."
    if not args.keep_preview:
        with contextlib.suppress(FileNotFoundError):
            os.remove(path)
        line += f" Deleted {_escaped(path)}."
    status = cli_output.printed_command(
        ["loom", "erasure", "status", str(answer.get("erasure_id") or "")], session
    )
    print(f"{line} Follow it with: {status}")
    cli_output.print_notes(answer)
    return 0


BY_EMAIL_NOT_READY: Final = (
    "Not every Loom replica can find erasures by email yet; retry in a minute."
)


async def _status(args: argparse.Namespace, base_url: str | None) -> Any:
    from loom.erasure import ErasureClient

    session = argparse.Namespace(**{**vars(args), "namespace": ""})
    async with _session(session, base_url) as agent:
        return await ErasureClient(agent).status(args.erasure_id)


async def _list(args: argparse.Namespace, base_url: str | None) -> Any:
    from loom.erasure import ErasureClient

    session = argparse.Namespace(**{**vars(args), "namespace": ""})
    async with _session(session, base_url) as agent:
        return await ErasureClient(agent).list(
            limit=args.limit, status=args.status, person_email=args.email
        )


def run_status(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom erasure status`."""
    try:
        answer = asyncio.run(_status(args, base_url))
    except LoomError as e:
        return _refused(e)
    if answer is None:
        print(f"loom erasure: no erasure {_line(args.erasure_id)} you can read", file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
        return 0
    print("\n".join(status_lines(answer)))
    cli_output.print_notes(answer)
    return 0


def run_list(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom erasure list`."""
    if not 1 <= args.limit <= 500:
        print("loom erasure: --limit takes 1 to 500", file=sys.stderr)
        return 2
    try:
        answer = asyncio.run(_list(args, base_url))
    except NotAppliedError as e:
        if "person_email" not in e.fields:
            return _refused(e)
        # A replica a release behind answers every erasure, which are not all the person's.
        print(f"loom erasure: {BY_EMAIL_NOT_READY}", file=sys.stderr)
        return 1
    except LoomError as e:
        return _refused(e)
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
        return 0
    print("\n".join(list_lines(answer.get("rows") or [])))
    cli_output.print_notes(answer)
    return 0


__all__ = [
    "add_erase_parser",
    "add_saga_parsers",
    "list_lines",
    "person_text",
    "run_erase",
    "run_list",
    "run_status",
    "scope_text",
    "status_lines",
    "warning_lines",
]
