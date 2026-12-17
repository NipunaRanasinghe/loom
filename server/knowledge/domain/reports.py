"""Knowledge problem reports: kinds, states and the transitions between them.

A report says that a memory claim or a document passage is incorrect or outdated, or
that knowledge is missing. Maintainers take it, ask for evidence, resolve it with the
revision that corrected the target, which readers are served as accepted, or dismiss it
with a reason. A report with no target is resolved by a reference: the memory or document
that holds the knowledge. A report with no target may name the search that found nothing
usable, as its caller reports it. A report never edits its target. A removal request
(kind `remove`) asks the admins to take a meeting or thread out of Loom, or the reporter's
words in it; it is resolved by what was done (`check_resolution_action`), not by a
revision. No I/O here; the handlers in `server/knowledge/app/reports.py` and
`server/knowledge/app/removal_requests.py` load and store rows.
"""

from __future__ import annotations

import json
import re
from collections.abc import Collection, Iterable, Mapping
from typing import Any, Literal, get_args

ReportKind = Literal["missing", "incorrect", "outdated", "remove"]
# knowledge.reports.submit never files `remove`: knowledge.reports.request_removal does.
SubmitKind = Literal["missing", "incorrect", "outdated"]
RemoveWhat = Literal["item", "my_words"]
ResolutionKind = Literal[
    "excluded", "deleted_for_good", "rule_added", "speaker_erasure", "declined"
]
ReportState = Literal["open", "taken", "needs_evidence", "resolved", "dismissed"]
TargetKind = Literal["memory", "document"]
MaintainerAction = Literal["take", "release", "request_evidence", "resolve", "dismiss", "reopen"]

FINAL_STATES: frozenset[str] = frozenset({"resolved", "dismissed"})
# Every other state: a report in one of these still waits for an answer.
OPEN_STATES: tuple[str, ...] = ("open", "taken", "needs_evidence")

# Evidence a report may cite, by prefix: a knowledge gap, a reflection, a graded run, a
# result of a schema check.
EVIDENCE_PREFIXES: tuple[str, ...] = ("gap", "reflection", "run", "schema_check")
_EVIDENCE_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
# A result id as `knowledge.schema_checks.run` and `.get` serve it, and an erasure id as
# `erasure.request` serves it. The lookup binds it as a UUID, and one spelling means one
# result is cited once.
_RESULT_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
MAX_EVIDENCE = 20  # not a setting: a bound on one report's citations, not a capacity
MAX_RELATED = 20  # not a setting: a bound on one report's links
# The stored text of a search reference, in bytes, with every hit unrecorded.
SEARCH_MAX_BYTES = 16_384  # not a setting: the bound the wire field states
# The verdict fields of a search reference, in the order its stored text holds them.
_SEARCH_CODES: tuple[str, ...] = ("abstain_code", "term_leg", "retrieval_risk")

# The migration that adds `resolution_action` and `remove_what`. An older replica writes a
# report's next version without them, so no removal request or resolution action is written
# while one serves.
REMOVAL_REQUEST_MIGRATION = 262  # tests/unit/test_knowledge_reports.py ties it to the file
# The problem text a removal request keeps once a speaker erasure answered it: the note may
# quote the person's words.
NOTE_REMOVED = "[removed with the erasure]"
DECLINE_REASON_CHARS = 500  # not a setting: the bound the wire field states
# A source's exclusion rule id: r_<n>, n a UInt32 with no leading zero.
_RULE_ID = re.compile(r"^r_[1-9][0-9]{0,9}$")
_RULE_ID_MAX = 2**32 - 1  # not a setting: the largest UInt32
_ACTION_KINDS: frozenset[str] = frozenset(get_args(ResolutionKind))
# The `saga` value of a speaker erasure's stored action once its saga completed.
SAGA_COMPLETED = "completed"
# Every kind but `declined` resolves; `declined` dismisses.
_RESOLVING_KINDS = _ACTION_KINDS - {"declined"}


def writer_lease_name(org: str) -> str:
    """The durable write fence every report write and both report erasers take."""
    return f"knowledge_reports.writer/{org}"


# The names on a report a user erasure reads (`predicates.REPORT_PERSON`): the reporter and
# the user id it was filed under, its assignee, who gave its reason and who wrote its version.
PERSON_COLUMNS: tuple[str, ...] = ("reporter", "user_id", "assignee", "reason_by", "written_by")


def person_keys(org: str, names: Iterable[str]) -> list[str]:
    """'<org>/<name>' for each of `names` lower-cased, '' and '-' left out, each once and
    sorted: under the Postgres authority, the keys a report row holds of its names
    (`row_person_keys`; a correction's are `corrections.row_person_keys`), and those a user
    erasure looks up of the user's spellings. Folded with Python's lower(), as the erasure
    folds a name: Postgres's lower() folds ASCII only under COLLATE "C". The org in each
    key keeps a lookup to the org's rows."""
    return sorted({f"{org}/{name.lower()}" for name in names if name not in ("", "-")})


def row_person_keys(row: Mapping[str, Any]) -> list[str]:
    """The `person_keys` of a report row, from its PERSON_COLUMNS."""
    return person_keys(str(row["org"]), (str(row[c]) for c in PERSON_COLUMNS))


# Why a resolution was refused: the `reason` of the refusal's detail. A refusal that is not
# about the resolution (the report's state, another action) carries none.
RESOLVE_REASONS: tuple[str, ...] = (
    "revision_missing",
    "target_gone",
    "not_a_revision",
    "not_newer",
    "not_served_revision",
    "not_accepted",
    "awaits_promotion",
)
# Why a reference was refused, in the order the rules run: the `reason` of the refusal's
# detail, as `RESOLVE_REASONS` is. A referenced memory also answers `not_accepted` and
# `awaits_promotion`.
REFERENCE_REASONS: tuple[str, ...] = (
    "reference_misplaced",
    "reference_missing",
    "revision_with_reference",
    "reference_incomplete",
    "reference_gone",
)

# What `check_accepted` says for each code the memory plane answers.
_NOT_ACCEPTED: dict[str, str] = {
    "not_accepted": "the newest revision is not accepted: it awaits review or is not served",
    "awaits_promotion": "the newest revision is not promoted: the shared copy holds other text",
}


class ReportRefused(ValueError):
    """The request breaks a report rule; the message says which. `reason` is the code of
    a refused resolution (`RESOLVE_REASONS`, `REFERENCE_REASONS`), '' for every other
    refusal."""

    def __init__(self, message: str, *, reason: str = "") -> None:
        super().__init__(message)
        self.reason = reason


def check_target(kind: str, target_kind: str, target_key: str, doc_id: str = "") -> None:
    """Incorrect and outdated reports name what is wrong; a missing-knowledge report may
    name nothing. A document names the doc_id it was read as: copies at one address can
    share a revision and text, so only the doc_id says which copy was read."""
    if target_kind and not target_key:
        raise ReportRefused("a target names its memory key or document source URI")
    if target_key and not target_kind:
        raise ReportRefused("a target key needs target_kind memory or document")
    if kind in ("incorrect", "outdated") and not target_kind:
        raise ReportRefused(f"an {kind} report names the memory or document it is about")
    if target_kind == "document" and not doc_id:
        raise ReportRefused("a document report names the target_doc_id knowledge.get returned")
    if doc_id and target_kind != "document":
        raise ReportRefused("target_doc_id is only for a document")


def check_search(target_kind: str, search: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """The search reference of a new report in its canonical form, None when the report
    names none: the keys `request_id`, `op`, `abstain_code`, `term_leg`, `retrieval_risk`,
    `degraded` and `hits` in that order, each hit its `kind`, `key`, `version` as decimal
    text and `recorded` false. A hit that repeats an earlier `(kind, key)` is dropped. A
    reference goes with a report that names no target, and its stored text
    (`search_text`) is at most `SEARCH_MAX_BYTES`."""
    if search is None:
        return None
    if target_kind:
        raise ReportRefused("a search reference goes with a report that names no target")
    hits: dict[tuple[str, str], dict[str, Any]] = {}
    for hit in search["hits"]:
        pair = (str(hit["kind"]), str(hit["key"]))
        hits.setdefault(
            pair,
            {
                "kind": pair[0],
                "key": pair[1],
                "version": str(int(hit["version"])),
                "recorded": False,
            },
        )
    reference: dict[str, Any] = {
        "request_id": str(search["request_id"]),
        "op": str(search["op"]),
        **{name: str(search[name]) for name in _SEARCH_CODES},
        "degraded": [str(entry) for entry in search["degraded"]],
        "hits": list(hits.values()),
    }
    # `recorded` false is the longer spelling, so no mark makes the text longer.
    if len(search_text(reference)) > SEARCH_MAX_BYTES:
        raise ReportRefused("a search reference is at most 16 KB")
    return reference


def search_text(
    reference: Mapping[str, Any] | None, recorded: Collection[tuple[str, str]] = ()
) -> str:
    """The stored text of a canonical reference (`check_search`), '' for none: its JSON
    with no white space, ASCII only, each hit whose `(kind, key)` is in `recorded`
    marked."""
    if reference is None:
        return ""
    hits = [{**hit, "recorded": (hit["kind"], hit["key"]) in recorded} for hit in reference["hits"]]
    return json.dumps({**reference, "hits": hits}, separators=(",", ":"))


def parse_search(text: str) -> dict[str, Any] | None:
    """A stored search reference read back: the canonical keys, each hit's `version` a
    number. None for '' and for text that does not parse as one."""
    if not text:
        return None
    try:
        stored = json.loads(text)
        return {
            "request_id": str(stored["request_id"]),
            "op": str(stored["op"]),
            **{name: str(stored[name]) for name in _SEARCH_CODES},
            "degraded": [str(entry) for entry in stored["degraded"]],
            "hits": [
                {
                    "kind": str(hit["kind"]),
                    "key": str(hit["key"]),
                    "version": int(hit["version"]),
                    "recorded": hit["recorded"] is True,
                }
                for hit in stored["hits"]
            ],
        }
    except (ValueError, TypeError, KeyError):
        return None


def check_problem(problem: str) -> str:
    """The problem as stored: trimmed, and never empty."""
    text = problem.strip()
    if not text:
        raise ReportRefused("a report says what is wrong or missing")
    return text


def check_evidence(refs: list[str]) -> list[str]:
    """Each reference is `gap:<id>`, `reflection:<id>`, `run:<id>` or
    `schema_check:<result id>`, whose id is a UUID in lower case with hyphens. Returns
    them in order with duplicates dropped; a repeat does not count toward
    `MAX_EVIDENCE`."""
    seen: dict[str, None] = {}
    for ref in refs:
        if ref in seen:
            continue
        prefix, _, ident = ref.partition(":")
        # fullmatch: `$` would pass a result id that ends in a newline, which is no UUID.
        fits = _RESULT_ID.fullmatch if prefix == "schema_check" else _EVIDENCE_ID.match
        if prefix not in EVIDENCE_PREFIXES or not fits(ident):
            raise ReportRefused(
                f"evidence reference {ref[:40]!r} is not gap:<id>, reflection:<id>, run:<id>"
                " or schema_check:<result id>"
            )
        seen[ref] = None
        if len(seen) > MAX_EVIDENCE:
            raise ReportRefused(f"at most {MAX_EVIDENCE} evidence references")
    return list(seen)


def next_state(state: ReportState, action: str) -> ReportState:
    """The state a maintainer action moves a report to. Refuses an action that does not
    apply in the current state."""
    if action == "reopen":
        if state not in FINAL_STATES:
            raise ReportRefused(f"only a resolved or dismissed report reopens, not {state}")
        return "open"
    if state in FINAL_STATES:
        raise ReportRefused(f"a {state} report changes only by reopen")
    if action == "take":
        return "taken"
    if action == "release":
        if state != "taken":
            raise ReportRefused("only a taken report is released")
        return "open"
    if action == "request_evidence":
        return "needs_evidence"
    if action == "resolve":
        return "resolved"
    if action == "dismiss":
        return "dismissed"
    raise ReportRefused(f"unknown action {action!r}")


def check_action(action: str, *, reason: str, resolution_revision: str) -> None:
    """A dismissal, an evidence request and a reopen say why, and only a resolve carries
    a revision. `reason` is the maintainer's words, never a code. What a resolve must
    name depends on whether the report has a target, so it is `check_reference`'s rule,
    run once the report is read."""
    if action in ("dismiss", "request_evidence", "reopen") and not reason.strip():
        raise ReportRefused(f"{action} needs a reason")
    if action != "resolve" and resolution_revision:
        raise ReportRefused("resolution_revision is only for resolve")


def check_reference(
    action: str | None, has_target: bool, kind: str, key: str, agent: str, revision: str
) -> None:
    """What a resolve names, by the request's own fields, before anything is read. A
    report about a target names the revision that corrected it, served as accepted: a
    draft or a recommendation is not a fix. A report with no target names a reference,
    the memory or document that holds the knowledge: a kind, a key and, for kind
    `memory`, the agent the row is stored under ('-' is an agent, '*' is not). The server
    reads the reference's revision, so the caller sends none. Any other update, a link
    with no action (`action` None) included, takes no reference. A value of only white
    space counts as empty."""
    key, agent, revision = key.strip(), agent.strip(), revision.strip()
    if (kind or key or agent) and (action != "resolve" or has_target):
        raise ReportRefused(
            "a reference is taken only by a resolve of a report with no target",
            reason="reference_misplaced",
        )
    if action != "resolve":
        return
    if has_target:
        if not revision:
            raise ReportRefused(
                "resolve names the published revision that corrected the target",
                reason="revision_missing",
            )
        return
    if not kind:
        raise ReportRefused(
            "a report with no target is resolved by naming the memory or document that now"
            " holds the knowledge; words go in reason",
            reason="reference_missing",
        )
    if revision:
        raise ReportRefused(
            "the server reads the revision of a reference: send no resolution_revision",
            reason="revision_with_reference",
        )
    if not key or (agent in ("", "*") if kind == "memory" else bool(agent)):
        raise ReportRefused(
            "a reference names a key, and an agent only for kind memory",
            reason="reference_incomplete",
        )


def reference_gone() -> ReportRefused:
    """The refusal of a reference no read found. One message for an absent key, a user's
    private row and a mirrored copy, so the answer confirms none of them."""
    return ReportRefused(
        "nothing at that key is served to the whole namespace: a user's private memory and"
        " a mirrored document cannot be named",
        reason="reference_gone",
    )


def check_resolution(revision: str, reported: int, served: int | None) -> None:
    """A resolution of a report about a target names the revision readers are served now,
    which is newer than the reported one. Memory versions come from the clock, so a number
    between the two may never have been published. Whether a memory's revision is served
    as accepted is `check_accepted`."""
    if served is None:
        raise ReportRefused(
            "the target is gone, so no published revision corrects it", reason="target_gone"
        )
    # isdigit() alone passes digits int() refuses, such as '²'.
    if not (revision.isascii() and revision.isdigit()):
        raise ReportRefused(
            "resolution_revision is the target's revision number", reason="not_a_revision"
        )
    if served <= reported:
        raise ReportRefused(
            f"the target has no revision newer than reported revision {reported}",
            reason="not_newer",
        )
    if int(revision) != served:
        raise ReportRefused(
            f"readers are served revision {served}, not {revision}", reason="not_served_revision"
        )


def check_accepted(code: str) -> None:
    """The memory revision a resolve names, by target or by reference, is served as
    accepted: `code` is '' when it is, else why not, `not_accepted` (it awaits review or is
    not served) or `awaits_promotion` (the shared copy promoted from it holds other text)."""
    if code:
        raise ReportRefused(_NOT_ACCEPTED[code], reason=code)


def _rule_id(ref: str) -> bool:
    return bool(_RULE_ID.fullmatch(ref)) and int(ref[2:]) <= _RULE_ID_MAX


def check_resolution_action(
    action: str | None, *, resolution_kind: str, ref: str, reason: str
) -> None:
    """Refuse a removal request's resolution action that does not pair with the update's
    action, before the app reads what was done: `declined` goes with `dismiss`, every
    other kind with `resolve`. `excluded` names nothing; `deleted_for_good` may name the
    `document` rule's id; `rule_added` names the `meeting` or `thread` rule's id;
    `speaker_erasure` names the erasure's id; `declined` says why in 1 to 500 characters.
    Any other pairing is refused `resolution_action_mismatch`."""
    ref, words = ref.strip(), reason.strip()
    fits = {
        "excluded": ref == "",
        "deleted_for_good": ref == "" or _rule_id(ref),
        "rule_added": _rule_id(ref),
        "speaker_erasure": bool(_RESULT_ID.fullmatch(ref)),
        "declined": ref == "" and 0 < len(words) <= DECLINE_REASON_CHARS,
    }
    wanted = "dismiss" if resolution_kind == "declined" else "resolve"
    if action != wanted or not fits.get(resolution_kind, False):
        raise ReportRefused(
            _MISMATCH.get(resolution_kind, _MISMATCH[""]), reason="resolution_action_mismatch"
        )
    if resolution_kind in _RESOLVING_KINDS and words:
        raise ReportRefused(
            "resolution_action.reason goes with declined", reason="resolution_action_mismatch"
        )


def removal_takes_no_evidence() -> ReportRefused:
    """The refusal of an evidence request on a removal request, and of evidence its
    reporter adds: what an admin did settles the request, and nothing evidence adds."""
    return ReportRefused(
        "a removal request takes no evidence; an admin resolves or declines it with"
        " resolution_action",
        reason="evidence_misplaced",
    )


def resolution_action_text(
    kind: str, ref: str, reason: str, address: str = "", *, saga_completed: bool = False
) -> str:
    """The stored text of a resolution action: its JSON with sorted keys. Two keys the
    server sets and never serves are stored only when set: `address`, the item a document
    action took out, and `saga` `completed` on a speaker erasure's action once its saga
    completed with documents left waiting on a hold, which the release of the last of
    them reads (`removal_requests.after_waits_done`)."""
    action = {"kind": kind, "ref": ref, "reason": reason}
    if address:
        action["address"] = address
    if saga_completed:
        action["saga"] = SAGA_COMPLETED
    return json.dumps(action, sort_keys=True)


# What a user erasure leaves of a declined removal request's action: its kind, no reason.
DECLINED_SCRUBBED = resolution_action_text("declined", "", "")


def parse_resolution_action(text: str) -> dict[str, str] | None:
    """A stored resolution action read back: `kind`, `ref`, `reason`, `address` and
    `saga` ('' when unset). None for '' and for text that is not one."""
    if not text:
        return None
    try:
        stored = json.loads(text)
    except ValueError:
        return None
    if not isinstance(stored, dict) or stored.get("kind") not in _ACTION_KINDS:
        return None
    return {k: str(stored.get(k) or "") for k in ("kind", "ref", "reason", "address", "saga")}


# What `check_resolution_action` says for a pairing it refuses, by kind.
_MISMATCH: dict[str, str] = {
    "excluded": "excluded goes with action resolve and names no ref",
    "deleted_for_good": "deleted_for_good goes with action resolve and names no ref or the"
    " document rule's id (r_<n>)",
    "rule_added": "rule_added goes with action resolve and names the rule's id (r_<n>)",
    "speaker_erasure": "speaker_erasure goes with action resolve and names the erasure's id",
    "declined": "declined goes with action dismiss and says why in reason (at most 500 characters)",
    "": "resolution_action.kind is excluded, deleted_for_good, rule_added, speaker_erasure"
    " or declined",
}


def after_evidence(state: ReportState, assignee: str) -> ReportState:
    """Where a report goes when its reporter adds evidence: back to its maintainer when
    one took it, else back to the queue."""
    if state in FINAL_STATES:
        raise ReportRefused(f"a {state} report takes no more evidence")
    if state != "needs_evidence":
        return state
    return "taken" if assignee else "open"
