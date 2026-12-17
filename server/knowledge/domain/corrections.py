"""Corrections: the record of one investigation of doubtful shared knowledge.

A host opens a correction on up to ten inputs (reports, memories, documents, knowledge
gaps, runs, reflections), each named `<kind>:<identifier>` and kept with the revision
read. The same opener opening the same inputs gets the same id base, so a host that
stopped finds its correction again. The host records each stage of its work with the
references it inspected, the sources it read outside Loom, its outcome and its cost,
and ends the correction with a coded result. A correction changes no memory. No I/O
here; the functions in `server/knowledge/app/corrections.py` load and store rows.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import uuid
from collections.abc import Mapping
from datetime import datetime
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from server.knowledge.domain.reports import person_keys

# The migration that adds loom.corrections; an older replica's erasure saga has no step
# for it, so no correction is written while one serves in any deployment kind.
CORRECTIONS_MIGRATION = 150  # tests/unit/test_corrections.py ties it to the file

KINDS: tuple[str, ...] = ("report", "memory", "document", "gap", "run", "reflection")
MAX_INPUTS = 10  # not a setting: the bound of one record read whole
MAX_REF_CHARS = 512  # not a setting: an identifier's bound, the longest document address
MAX_REPORT_ID_CHARS = 64  # not a setting: the report id's own bound
MAX_ATTEMPTS = 20  # not a setting: the two digits an id ends in hold more than it
MAX_REASON_CHARS = 500  # not a setting: a stored reason is a sentence, not a document

# A correction whose plan is in one of these states is still the opener's to finish.
RESUMED_PLAN_STATES: frozenset[str] = frozenset({"awaiting_review", "partly_applied"})

# The review calls a caller may make on a correction, by state: op's last word -> the
# states it is offered in. Whoever reads a correction, its opener or an admin of the
# namespace, may make each one. `cancel` is also offered on a closed correction whose
# plan is in one of `RESUMED_PLAN_STATES`: there it rejects the plan. `apply` accepts
# such a plan and is offered in no other state, and only to a caller who may accept it.
_REVIEW_ACTIONS: dict[str, frozenset[str]] = {
    "cancel": frozenset({"open"}),
    "apply": frozenset(),
}
# The host's own steps, in the same form. The opener alone makes them, and a result is
# final: a closed or cancelled correction takes neither.
_HOST_STEPS: dict[str, frozenset[str]] = {
    "checkpoint": frozenset({"open"}),
    "close": frozenset({"open"}),
}

STAGE_NAME_PATTERN = r"^[A-Za-z0-9._:-]{1,64}$"
# The results a host closes a correction with and no change plan; a correction that
# ends in a plan is closed `awaiting_review` (`correction_plan.RESULT`).
RESULTS: tuple[str, ...] = ("no_correction_needed", "evidence_unavailable", "budget_exhausted")
MAX_OUTPUTS = 10  # not a setting: the bound of one stage's output references
MAX_LABEL_CHARS = 200  # not a setting: an external source's name, not its text
MAX_ADDRESS_CHARS = 500  # not a setting: a URL without its query
MAX_STAGE_USD = 1000  # not a setting: the ceiling of `limits.max_usd`
MAX_MODEL_CHARS = 128  # not a setting: a model's name
# The kinds every reader of the namespace reads: an absent one tells the caller nothing
# they could not read, so it is stored `missing`. An absent record of any other kind
# reads as one the caller may not read.
SHARED_KINDS: frozenset[str] = frozenset({"run", "document"})
# Who measured a stage's cost: the host that reports it, or the server job that made
# the model call itself. The op always stores the first.
COST_REPORTED = "reported"
COST_METERED = "metered"
BUDGET_REASON = (
    "Reported spend is above the limit of this correction; open the next attempt with a limit."
)

ID_PATTERN = r"^cor-[0-9a-f]{20}-[0-9]{2}$"


class CorrectionRefused(ValueError):
    """The request breaks a correction rule; the message says which. `reason` is the
    refusal's code, '' when the message alone says it. `item` is the name of the plan
    item the refusal is about, '' when it is about none."""

    def __init__(self, message: str, *, reason: str = "", item: str = "") -> None:
        super().__init__(message)
        self.reason = reason
        self.item = item


def writer_lease_name(org: str) -> str:
    """The durable write fence every correction write and both correction erasers take."""
    return f"corrections.writer/{org}"


def row_person_keys(row: Mapping[str, Any]) -> list[str]:
    """The `person_keys` of a correction row (`reports.person_keys`): each name a user
    erasure reads (`predicates.CORRECTION_PERSON`), the persons it rests on, the user id it
    was opened under and who decided it."""
    names = [*row["people"], row["user_id"], row["decided_by"]]
    return person_keys(str(row["org"]), (str(name) for name in names))


def claim_name(org: str, namespace: str, base: str) -> str:
    """The claim one writer of an opener's input set holds at a time: the open and every
    change of any attempt of the base."""
    return f"knowledge-correction:{org}:{namespace}:{base}"


def split_ref(ref: str) -> tuple[str, str]:
    """(kind, identifier) of a reference. A document's identifier is its address whole,
    colons included."""
    kind, _, ident = ref.partition(":")
    return kind, ident


def check_inputs(refs: list[str]) -> None:
    """Refuses inputs that are not 1 to `MAX_INPUTS` references of the six kinds, none
    twice. A `memory:` identifier is a UUID and a `report:` identifier at most
    `MAX_REPORT_ID_CHARS` characters."""
    if not 1 <= len(refs) <= MAX_INPUTS:
        raise CorrectionRefused(f"a correction opens on 1 to {MAX_INPUTS} inputs")
    if len(set(refs)) != len(refs):
        raise CorrectionRefused("an input is named twice")
    for ref in refs:
        check_ref(ref, "input")


def check_ref(ref: str, what: str) -> None:
    """Refuses `ref` unless it is a reference of one of the six kinds; `what` names it
    in the refusal."""
    kind, ident = split_ref(ref)
    if kind not in KINDS or not ident or len(ident) > MAX_REF_CHARS:
        raise CorrectionRefused(
            f"{what} {ref[:40]!r} is not <kind>:<identifier> with kind one of {', '.join(KINDS)}"
        )
    if kind == "memory" and not is_uuid(ident):
        raise CorrectionRefused(f"{what} {ref[:60]!r} names no memory id")
    if kind == "report" and len(ident) > MAX_REPORT_ID_CHARS:
        raise CorrectionRefused(f"{what} {ref[:40]!r} names no report id")


def check_stage_refs(inspected: list[str], outputs: list[str]) -> None:
    """Refuses a stage whose inspected references or outputs are not references of the
    six kinds, that names an inspected reference twice, or that names more than
    `MAX_OUTPUTS` outputs."""
    if len(set(inspected)) != len(inspected):
        raise CorrectionRefused("an inspected reference is named twice")
    if len(outputs) > MAX_OUTPUTS:
        raise CorrectionRefused(f"a stage names at most {MAX_OUTPUTS} outputs")
    for ref in inspected:
        check_ref(ref, "inspected reference")
    for ref in outputs:
        check_ref(ref, "output")


_REVISION_SUFFIX = re.compile(r"(.+)@([0-9]{1,20})", re.DOTALL)


def split_document_ref(ident: str) -> tuple[str, int | None]:
    """(address, revision) of an inspected document's identifier. An identifier that
    ends in `@` and 1 to 20 digits names that revision of the address before it; any
    other is the address whole, read at its head. An address that itself ends that way
    is written with its revision."""
    named = _REVISION_SUFFIX.fullmatch(ident)
    return (named[1], int(named[2])) if named else (ident, None)


def read_ref(ref: str) -> tuple[str, int | None]:
    """(the reference an inspected reference is read as, the revision it names): a
    document without its `@<revision>`, any other kind as written with no revision."""
    kind, ident = split_ref(ref)
    if kind != "document":
        return ref, None
    address, revision = split_document_ref(ident)
    return f"document:{address}", revision


def stripped_address(address: str) -> str:
    """An external source's address as it is stored: scheme, host, port and path. The
    userinfo, the query and the fragment are dropped, so no credential a URL carries
    there is kept. '' stays ''. Refuses an address with no scheme or no host."""
    given = address.strip()
    if not given:
        return ""
    try:
        parts = urlsplit(given)
        scheme, host, port = parts.scheme, parts.hostname, parts.port
    except ValueError:
        scheme, host, port = "", None, None
    if not scheme or not host:
        raise CorrectionRefused(
            "an external address is a URL with a scheme and a host", reason="address_form"
        )
    netloc = f"[{host}]" if ":" in host else host
    if port is not None:
        netloc = f"{netloc}:{port}"
    return urlunsplit((scheme, netloc, parts.path, "", ""))


def is_uuid(ident: str) -> bool:
    try:
        return str(uuid.UUID(ident)) == ident
    except ValueError:
        return False


def base_id(org: str, namespace: str, opener: str, inputs: list[str]) -> str:
    """The id every attempt of one opener's input set starts with. The inputs are sorted,
    so their order never makes a second correction; another opener, namespace or org
    gets another base."""
    basis = json.dumps([org, namespace, opener, sorted(inputs)])
    return "cor-" + hashlib.sha256(basis.encode()).hexdigest()[:20]


def correction_id(base: str, attempt: int) -> str:
    return f"{base}-{attempt:02d}"


def base_of(correction_id: str) -> str:
    """The id base of a correction id: the id without its dash and two attempt digits."""
    return correction_id[:-3]


def attempt_range(base: str) -> tuple[str, str]:
    """The half-open id range [low, high) that holds every attempt of `base`: '.' is the
    character after '-'."""
    return f"{base}-", f"{base}."


def resumable(row: dict[str, Any]) -> bool:
    """Whether a repeat of the open returns this attempt: it is still open, or its plan
    still waits for review or is applied in part."""
    return row["state"] == "open" or row["plan_state"] in RESUMED_PLAN_STATES


def next_attempt(newest: dict[str, Any] | None) -> int:
    """The attempt a new correction of the base takes: 1, or one past the newest, which is
    finished. Refuses past `MAX_ATTEMPTS`."""
    attempt = 1 if newest is None else int(newest["attempt"]) + 1
    if attempt > MAX_ATTEMPTS:
        raise CorrectionRefused(
            f"these inputs have had {MAX_ATTEMPTS} corrections; open one on other inputs",
            reason="attempts_exhausted",
        )
    return attempt


def interrupted(state: str, updated_at: datetime, max_idle_s: int, now: datetime) -> bool:
    """Whether an open correction has had no write for longer than its `max_idle_s`: its
    host stopped. Computed on read; nothing stores it."""
    return state == "open" and (now - updated_at).total_seconds() > max_idle_s


def decidable(row: dict[str, Any]) -> bool:
    """Whether the correction's plan still takes a reviewer's decision."""
    return row.get("plan_state", "") in RESUMED_PLAN_STATES


def actions(row: dict[str, Any], accept_refusal: str = "") -> tuple[list[str], dict[str, str]]:
    """(the review calls offered on the correction now, the reason code of each one that
    is not), each named by its op's last word. A host's own steps are never listed: they
    are the opener's while the correction is open. `apply` is offered while the plan
    takes a decision and `accept_refusal`, the reason this caller may not accept it, is
    empty; that reason is served otherwise, and `state` for a plan that takes none."""
    plan_open = decidable(row)
    accepts = plan_open and not accept_refusal
    offered = [
        name
        for name, states in _REVIEW_ACTIONS.items()
        if row["state"] in states
        or (name == "cancel" and plan_open)
        or (name == "apply" and accepts)
    ]
    refused = {name: "state" for name in _REVIEW_ACTIONS if name not in offered}
    if plan_open and accept_refusal:
        refused["apply"] = accept_refusal
    return offered, refused


def trimmed(text: str, field: str, most: int = MAX_REASON_CHARS) -> str:
    """A stored reason or label: `text` without its outer whitespace, 1 to `most`
    characters. Refuses any other, naming the `field` that held it."""
    kept = text.strip()
    if not 1 <= len(kept) <= most:
        raise CorrectionRefused(f"{field} is 1 to {most} characters")
    return kept


def _same_stage(stored: dict[str, Any], asked: dict[str, Any]) -> bool:
    """Whether `asked`, a stage as its request states it, is the stage `stored`: the
    outcome, the reason, the inspected references as sent, the external sources with
    their stored addresses, the outputs and the cost without its source."""
    cost = {k: v for k, v in stored["cost"].items() if k != "source"}
    kept = (
        stored["outcome"],
        stored["reason"],
        [i["ref"] for i in stored["inspected"]],
        stored["external"],
        stored["outputs"],
        cost,
    )
    return kept == (
        asked["outcome"],
        asked["reason"],
        asked["inspected"],
        asked["external"],
        asked["outputs"],
        asked["cost"],
    )


def takes_stage(row: dict[str, Any], asked: dict[str, Any]) -> bool:
    """Whether the correction stores `asked` as its next stage. False when a stage of
    that name is stored with the same content, whatever the correction's state: a retry
    is answered. Refuses, in this order: a stored stage of that name with other content
    (`stage_differs`), a correction that is not open (`state`), one stage more than
    `max_stages` (`stages_exhausted`), and inspected references and external sources
    that pass `max_refs` over all stages (`refs_exhausted`)."""
    stages: list[dict[str, Any]] = json.loads(row["stages"])
    for stored in stages:
        if stored["stage"] == asked["stage"]:
            if _same_stage(stored, asked):
                return False
            raise CorrectionRefused(
                f"stage {asked['stage']!r} is stored with other content", reason="stage_differs"
            )
    if row["state"] not in _HOST_STEPS["checkpoint"]:
        raise CorrectionRefused(f"a {row['state']} correction takes no stage", reason="state")
    limits = json.loads(row["limits"])
    if len(stages) >= limits["max_stages"]:
        raise CorrectionRefused(
            f"the correction holds its {limits['max_stages']} stages", reason="stages_exhausted"
        )
    cited = sum(len(s["inspected"]) + len(s["external"]) for s in [*stages, asked])
    if cited > limits["max_refs"]:
        raise CorrectionRefused(
            f"the stages would cite more than the correction's {limits['max_refs']} references",
            reason="refs_exhausted",
        )
    return True


def with_stage(row: dict[str, Any], stage: dict[str, Any]) -> dict[str, Any]:
    """The columns that change when `stage` is appended: the stages and `cost_usd`, the
    sum of every stage's `cost.usd`. Spend above the correction's `max_usd` closes it in
    the same version as `budget_exhausted`. A sum that differs from the limit only by
    the rounding of binary fractions is at the limit, not above it."""
    stages = [*json.loads(row["stages"]), stage]
    spent = math.fsum(s["cost"]["usd"] for s in stages)
    changed: dict[str, Any] = {"stages": json.dumps(stages), "cost_usd": spent}
    limit = json.loads(row["limits"])["max_usd"]
    if spent > limit and not math.isclose(spent, limit):
        changed |= {"state": "closed", "result": "budget_exhausted", "reason": BUDGET_REASON}
    return changed


def takes_result(row: dict[str, Any], result: str, *, same_plan: bool = True) -> bool:
    """Whether the correction is closed with `result` now. False when it is closed with
    that result already: a retry is answered. Refuses (`state`) a correction closed
    with another result and a cancelled one: a result is final. `same_plan` is whether
    a close that carries a plan carries the stored one: another plan is another result."""
    if row["state"] in _HOST_STEPS["close"]:
        return True
    if row["state"] == "closed" and row["result"] == result and same_plan:
        return False
    raise CorrectionRefused(f"a {row['state']} correction takes no result", reason="state")


def shown(entry: dict[str, Any], now: int | None, *, own: bool) -> dict[str, Any]:
    """A stored reference as one reader is served it. `now` is the record's revision as
    that reader reads it now, None when they read nothing there; `own` is whether the
    reader opened the correction. `changed_since` says whether the record has another
    revision than the one kept: None for a reference stored as a gap and for a record
    the reader cannot read now, except that an absent record of a kind every reader
    reads has changed. A reader other than the opener is served no identifier, revision
    or hash of a record they cannot read now."""
    changed: bool | None
    if entry.get("state", "read") != "read" or (now is None and entry["kind"] not in SHARED_KINDS):
        changed = None
    else:
        changed = now != entry["revision"]
    if now is None and not own:
        entry = {**entry, "ref": "", "revision": 0, "sha256": ""}
    return {**entry, "changed_since": changed}
