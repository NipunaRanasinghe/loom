"""Link and kind suggestions: a model's proposal that a captured row is a requirement,
hypothesis, experiment or decision, or that it links to another row, held apart from the
edges until a person accepts it. This module holds the fleet gate, the tables, the
lifetimes and the fingerprints the store, the pass and the review ops share, then the
prompt and what is kept of a reply. Pure.

The prompt names every row by a label (`N1` for a row the capture just saved, `S1` for
one already stored), never by its key, and fences each row's text as data. A reply keeps
a kind only for a new row with none yet, and a link only when one end is a new row, the
relation fits the kinds of both ends, and its quote is the text of a new row it joins.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Final, Literal

from server.core.hashing import sha256_text, sha256_value
from server.memory.domain import prompt_fence
from server.memory.domain.decision_extract import MIN_SPAN_CHARS, document_span
from server.memory.domain.decision_statement import collapse_ws
from server.memory.domain.extraction_policy import with_policy
from server.memory.domain.memory_stage import said_by_of
from server.memory.domain.memory_types import KIND_TYPES
from server.memory.domain.session_brief_render import one_line

SuggestionType = Literal["kind", "link"]
SuggestionSaidBy = Literal["user", "assistant", "mixed"]
SuggestionState = Literal["pending", "accepted", "rejected", "dropped", "stale"]
JobState = Literal["owed", "running", "done", "skipped", "failed"]
# Which way a link runs from the row a review lists it under: `out` from it, `in` into it.
Direction = Literal["out", "in"]

# The migration that creates the three tables and the namespace switch: nothing is written
# to them, and no switch is set false, until every live replica runs it
# (tests/unit/test_link_suggestions_migration.py ties it to the file).
MIGRATION: Final = 258
JOBS_TABLE: Final = "loom.memory_suggestion_jobs"
TABLE: Final = "loom.memory_suggestions"
REJECTIONS_TABLE: Final = "loom.memory_suggestion_rejections"

# Not settings: the bounds every deployment's tables and reads share, so two deployments
# keep suggestions alike.
# How long a suggestion waits for a person before it expires.
EXPIRY: Final = timedelta(days=14)
# How long an expired pending suggestion stays stored past its expiry.
PENDING_TAIL: Final = timedelta(days=7)
# How long a decided suggestion stays stored; its rejection, if any, has no limit.
DECIDED_KEEP: Final = timedelta(days=30)
# The jobs the due read takes: those of the newest two daily partitions.
JOB_WINDOW: Final = timedelta(days=1)
# The jobs the jobs table keeps, past the due read's window: its TTL.
JOB_KEEP: Final = timedelta(days=3)
# Lapsed jobs one stale sweep reads.
STALE_SWEEP: Final = 200
# Rows one page read scans before it filters by scope.
LIST_SCAN: Final = 500
# Characters of a row's text a listed suggestion shows.
EXCERPT_CHARS: Final = 160
# Hex characters of the fingerprint every op names a suggestion by.
WIRE_ID_HEX: Final = 16
# Characters of the note a person gives with a decision.
NOTE_CHARS: Final = 300
# Suggestions one decision takes.
DECIDE_IDS: Final = 50

# The fields a reviewer reads, which an accept or a reject binds through content_sha256.
_REVIEWED: Final = (
    "type",
    "memory_key",
    "memory_sha256",
    "suggested_kind",
    "suggested_status",
    "relation",
    "from_key",
    "to_key",
    "target_sha256",
    "reason",
    "quote",
)


def fingerprint_link(org: str, namespace: str, from_key: str, relation: str, to_key: str) -> str:
    """The identity of a link suggestion in its namespace: neither owner nor text, so a
    rejection holds for the pair whoever captured it. A JSON array, since a key may hold
    any separator."""
    return sha256_value([org, namespace, "link", from_key, relation, to_key])


def fingerprint_kind(org: str, namespace: str, memory_key: str, kind: str) -> str:
    """The identity of a kind suggestion in its namespace (`fingerprint_link`)."""
    return sha256_value([org, namespace, "kind", memory_key, kind])


def wire_id(fingerprint: str) -> str:
    """The id every op takes: the fingerprint's first `WIRE_ID_HEX` hex characters."""
    return fingerprint[:WIRE_ID_HEX]


def content_sha256(row: Mapping[str, Any]) -> str:
    """The hash of what a reviewer read of a stored suggestion. Computed on read, never
    stored: a refresh that rewords the reason changes it."""
    return sha256_text("\x1f".join(str(row[f]) for f in _REVIEWED))


def retain_until(
    state: SuggestionState, *, expires_at: datetime, now: datetime, previous: datetime | None
) -> datetime:
    """Until when a suggestion version stays stored, the table's TTL: a pending one
    `PENDING_TAIL` past its expiry, any other `DECIDED_KEEP` past its decision. Never
    earlier than `previous`, so no new version brings an older one's removal forward."""
    until = expires_at + PENDING_TAIL if state == "pending" else now + DECIDED_KEEP
    return until if previous is None else max(until, previous)


def excerpt(value: Any) -> str:
    """A row's value as the one line a listed suggestion shows: its text, else its JSON."""
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    return one_line(text, EXCERPT_CHARS)


# The relations a suggestion may name: the structural ones a row rests on, then the
# evidence that settles a hypothesis.
STRUCTURAL: Final = ("depends_on", "derived_from")
EVIDENCE: Final = ("supports", "refutes", "tests")
LINK_RELATIONS: Final = (*STRUCTURAL, *EVIDENCE)

# Links one new row may take from one reply.
MAX_LINKS_PER_ROW: Final = 3  # not a setting: the prompt states it; prompt_digest pins the prompt
# Suggestions one reply may make.
MAX_PER_REPLY: Final = 20  # not a setting: the prompt states it; prompt_digest pins the prompt
# Characters of a link's quote: short enough to be copied exactly, and at least
# MIN_SPAN_CHARS, since a shorter quote grounds nothing.
QUOTE_CHARS: Final = 120  # not a setting: the prompt states it; prompt_digest pins the prompt
# Characters of a suggestion's reason: one plain sentence.
REASON_CHARS: Final = 200  # not a setting: the prompt states it; prompt_digest pins the prompt

# Names this prompt's wording; change it with PROMPT, `render_prompt` or RESPONSE_FORMAT.
PROMPT_VERSION: Final = "suggest-1"
# The effort to send with PROMPT, whatever the deployment's llm_openai_reasoning_effort
# says (openai.effort_for raises it to the model's floor); prompt_digest covers it, so a
# recorded reply replays only at this effort.
REASONING_EFFORT: Final = "none"

PROMPT: Final = (
    """\
You read rows that a coding session just saved to a team's memory (new rows, labelled N1, N2, ...)
and rows already stored (labelled S1, S2, ...). You suggest, for a person to accept or reject:
- a kind for a new row: requirement, hypothesis, experiment or decision;
- a link between two rows, at least one of them a new row.

Most captures have no link and no kind. Return empty lists unless the text directly says so.
Link only when one row's text directly states the relation. \
A shared topic, file or name is not a link.

Kinds:
- requirement: something the work must do or keep doing. Its status is "".
- hypothesis: a claim the team believes and has not settled. Its status is always "open".
- experiment: something run or planned to test a hypothesis. Its status is "planned" or "done".
- decision: a choice the team made between options. Its status is "".

Relations, from row A to row B:
- depends_on: A rests on B; A needs rethinking if B is shown false, set aside or changed.
- derived_from: A comes from source B.
- supports: A shows hypothesis B holds.
- refutes: A shows hypothesis B fails.
- tests: experiment A tests hypothesis B and has no verdict yet.
A planned experiment has no verdict yet: link it to a hypothesis with tests only.

An approach dropped for cost, time, priority or scope was not shown wrong. Never use refutes for it,
and never mark a decision or requirement refuted.

Every link has "quote": 12 to 120 characters copied exactly from a new row of that link.
Every suggestion has "reason": one plain sentence of at most 200 characters. \
Do not reason step by step.
At most 3 links per new row and 20 suggestions in all.
Name rows only by their labels. Answer with one JSON object and nothing else, in this shape:
{"kinds": [{"row": "N1", "kind": "...", "status": "...", "reason": "..."}],
 "links": [{"from": "S1", "to": "N1", "quote": "...", "reason": "...", "relation": "..."}]}"""
    + "\n\n"
    + prompt_fence.FENCE_NOTE
)

# The statuses a suggested kind may carry: a hypothesis starts open, since only its
# evidence supports or refutes it; an experiment was run or is planned; the other two
# carry none (a decision's stage is its own).
_SUGGESTED_STATUSES: Final[Mapping[str, tuple[str, ...]]] = {
    "requirement": ("",),
    "hypothesis": ("open",),
    "experiment": ("planned", "done"),
    "decision": ("",),
}
# The relations that state an outcome, which a planned experiment does not have yet.
_OUTCOMES: Final = ("supports", "refutes")
# The kinds each relation may join, from end then to end; None takes any row, one of no
# kind included.
_ENDS: Final[Mapping[str, tuple[frozenset[str] | None, frozenset[str] | None]]] = {
    "depends_on": (KIND_TYPES, frozenset({"requirement", "hypothesis", "decision"})),
    "derived_from": (frozenset({"requirement", "decision"}), None),
    "supports": (None, frozenset({"hypothesis"})),
    "refutes": (None, frozenset({"hypothesis"})),
    "tests": (frozenset({"experiment"}), frozenset({"hypothesis"})),
}


def _only(kinds: frozenset[str] | None) -> str:
    return next(iter(kinds)) if kinds is not None and len(kinds) == 1 else ""


# The kind each end of an evidence link must hold, from end then to end ("" for any row):
# the hypothesis it settles, and the experiment of `tests`. Until an end holds it, the
# link waits for that end's kind suggestion to be accepted with it.
EVIDENCE_KINDS: Final[Mapping[str, tuple[str, str]]] = {
    r: (_only(_ENDS[r][0]), _only(_ENDS[r][1])) for r in EVIDENCE
}
# An accept writes kinds first, then structural links, then evidence, so a refutation
# accepted beside a link that rests on its hypothesis raises that link's note.
_GROUPS: Final[Mapping[str, int]] = {**dict.fromkeys(STRUCTURAL, 1), **dict.fromkeys(EVIDENCE, 2)}
# How a new row's label line names who said it.
_SAID_WORDS: Final[Mapping[SuggestionSaidBy, str]] = {
    "user": "person",
    "assistant": "assistant",
    "mixed": "person and assistant",
}


def _strict_object(properties: dict[str, Any]) -> dict[str, Any]:
    """A JSON Schema object that requires every property and admits no other, as strict
    structured output asks."""
    return {
        "type": "object",
        "additionalProperties": False,
        "required": list(properties),
        "properties": properties,
    }


# A reply's items, their fields in the order PROMPT's shape line gives them: a link copies
# its quote before it names the relation, so the model commits to the evidence first.
_KIND_ITEM: Final = _strict_object(
    {
        "row": {"type": "string"},
        "kind": {"type": "string", "enum": sorted(KIND_TYPES)},
        "status": {
            "type": "string",
            "enum": sorted({s for statuses in _SUGGESTED_STATUSES.values() for s in statuses}),
        },
        "reason": {"type": "string"},
    }
)
_LINK_ITEM: Final = _strict_object(
    {
        "from": {"type": "string"},
        "to": {"type": "string"},
        "quote": {"type": "string"},
        "reason": {"type": "string"},
        "relation": {"type": "string", "enum": list(LINK_RELATIONS)},
    }
)
# Structured output holding the reply to that shape; `validate` still decides bounds and
# references.
RESPONSE_FORMAT: Final[dict[str, Any]] = {
    "type": "json_schema",
    "json_schema": {
        "name": "suggestions",
        "strict": True,
        "schema": _strict_object(
            {
                "kinds": {"type": "array", "items": _KIND_ITEM},
                "links": {"type": "array", "items": _LINK_ITEM},
            }
        ),
    },
}


@dataclass(frozen=True, slots=True)
class PromptRow:
    label: str  # "N1".."N12" (new rows) or "S1".."S30" (stored rows); never a key
    key: str  # kept for storage, never rendered
    memory_id: str
    sha256: str  # the row's content_sha256 the suggestion binds
    value: str  # already cut to what the prompt shows
    kind: str  # the row's kind when its memory_type is one, else ""
    status: str  # that kind's status, else ""
    pending_kind: str  # stored rows only: the kind of a pending kind suggestion, else ""
    pending_status: str  # stored rows only: that suggestion's status
    said_by: SuggestionSaidBy | Literal[""]  # new rows only (`said_by_tag`)
    user_id: str
    session_id: str  # with user_id, who may read the row
    held: bool  # new rows only: a capture-review proposal not yet kept

    @property
    def is_new(self) -> bool:
        return self.label.startswith("N")


@dataclass(frozen=True, slots=True)
class KindItem:
    row: str
    kind: str
    status: str
    reason: str


@dataclass(frozen=True, slots=True)
class LinkItem:
    from_: str
    to: str
    quote: str
    reason: str
    relation: str


@dataclass(frozen=True, slots=True)
class Reply:
    kinds: tuple[KindItem, ...]
    links: tuple[LinkItem, ...]
    malformed: int  # items left out because a field was missing or not text


class ReplyError(ValueError):
    """The reply is not an object holding lists of kinds and links."""


@dataclass(frozen=True, slots=True)
class Proposed:
    type: SuggestionType
    memory: PromptRow  # the new-row end: the held one, else the first
    target: PromptRow | None  # links only
    relation: str  # links only
    from_key: str  # kinds: memory.key
    to_key: str  # kinds: ""
    kind: str  # kinds only
    status: str  # kinds only
    reason: str
    quote: str  # links only
    said_by: SuggestionSaidBy


@dataclass(frozen=True, slots=True)
class Validated:
    kept: tuple[Proposed, ...]
    drops: Counter[str]  # why a suggestion was left out -> how many


def system_prompt(policy: str) -> str:
    """PROMPT under the operator's extraction policy, which it ends with."""
    return with_policy(PROMPT, policy)


def _kind_words(kind: str, status: str) -> str:
    return f"{kind}, {status}" if status else kind


def _label_line(row: PromptRow) -> str:
    """Who said a new row, and each row's kind with the status `validate` reads, so the
    model sees every planned experiment it may link only by `tests`."""
    if row.is_new:
        said = f"said by: {_SAID_WORDS[row.said_by or 'assistant']}"
        about = f"{said}; {_kind_words(row.kind, row.status)}" if row.kind else said
    elif row.kind:
        about = _kind_words(row.kind, row.status)
    elif row.pending_kind:
        about = f"{_kind_words(row.pending_kind, row.pending_status)}; suggested, not accepted"
    else:
        return f"[{row.label}]"
    return f"[{row.label}] ({about})"


def _fenced(rows: Sequence[PromptRow], nonce: str) -> list[str]:
    return [
        line for r in rows for line in (_label_line(r), prompt_fence.fence(r.label, r.value, nonce))
    ]


def render_prompt(
    new_rows: Sequence[PromptRow], candidates: Sequence[PromptRow], *, nonce: str
) -> str:
    """The user turn: per row, its label line, then its text fenced under its label. The
    label line sits outside the fence, so no stored text can forge one, and no key appears
    anywhere."""
    return "\n".join(
        ["New rows:", *_fenced(new_rows, nonce), "Stored rows:", *_fenced(candidates, nonce)]
    )


def prompt_digest(system: str, user: str, nonce: str) -> str:
    """The hash a recorded reply is replayed by: the prompt, RESPONSE_FORMAT and
    REASONING_EFFORT, so a change to any of them asks for a new recording. The nonce
    hangs on the deployment's secret, so it is read as `NONCE`."""
    text = "\x00".join(
        (system, user, json.dumps(RESPONSE_FORMAT, sort_keys=True), REASONING_EFFORT)
    )
    return sha256_text(text.replace(nonce, "NONCE"))


def _texts(item: object, fields: tuple[str, ...]) -> list[str] | None:
    """`item`'s values of `fields`, or None unless it is an object holding each as text."""
    if not isinstance(item, Mapping):
        return None
    texts = [v for v in (item.get(f) for f in fields) if isinstance(v, str)]
    return texts if len(texts) == len(fields) else None


def _items(payload: Mapping[str, Any], name: str) -> list[Any]:
    items = payload.get(name, [])
    if not isinstance(items, list):
        raise ReplyError(f"{name} is not a list")
    return items


def parse_reply(payload: object) -> Reply:
    """The kinds and links of a model reply. An item with a field missing or not text is
    left out and counted in `malformed`. Raises ReplyError when the reply is not an object, or
    when its `kinds` or `links` is there and not a list."""
    if not isinstance(payload, Mapping):
        raise ReplyError("the reply is not an object")
    kinds = [_texts(i, ("row", "kind", "status", "reason")) for i in _items(payload, "kinds")]
    links = [
        _texts(i, ("from", "to", "quote", "reason", "relation")) for i in _items(payload, "links")
    ]
    return Reply(
        kinds=tuple(KindItem(*k) for k in kinds if k is not None),
        links=tuple(LinkItem(*v) for v in links if v is not None),
        malformed=kinds.count(None) + links.count(None),
    )


def said_by_tag(tags: Iterable[str]) -> SuggestionSaidBy:
    """Who said a new row, from its `source_role:` tags: `user` and `mixed` as the tags
    say, anything else `assistant`, so a suggestion never names a person the roles do
    not show."""
    return said_by_of(tags) or "assistant"


def relation_allowed(relation: str, from_kind: str, to_kind: str) -> bool:
    """Whether `relation` may join a row of `from_kind` to one of `to_kind` ("" for a row
    of no kind)."""
    ends = _ENDS.get(relation)
    if ends is None:
        return False
    froms, tos = ends
    return (froms is None or from_kind in froms) and (tos is None or to_kind in tos)


def _kind(
    item: KindItem, rows: Mapping[str, PromptRow], kept: Mapping[str, Proposed]
) -> Proposed | str:
    """The suggestion `item` makes, or why it is left out."""
    row = rows.get(item.row)
    if row is None or not row.is_new:
        return "bad_ref"
    if item.kind not in KIND_TYPES:
        return "kind"
    if row.kind:
        return "has_kind"
    if row.label in kept:
        # The same row and kind again is the same suggestion, whatever its status.
        return "duplicate" if kept[row.label].kind == item.kind else "two_kinds"
    if item.status not in _SUGGESTED_STATUSES[item.kind]:
        return "status"
    reason = one_line(item.reason, REASON_CHARS)
    if not reason:
        return "no_reason"
    return Proposed(
        type="kind",
        memory=row,
        target=None,
        relation="",
        from_key=row.key,
        to_key="",
        kind=item.kind,
        status=item.status,
        reason=reason,
        quote="",
        said_by=row.said_by or "assistant",
    )


def _kind_and_status(row: PromptRow, suggested: Mapping[str, tuple[str, str]]) -> tuple[str, str]:
    """What a link end reads as: its stored kind, else the kind this reply suggests for
    it, else a pending suggestion's."""
    if row.kind:
        return row.kind, row.status
    return suggested.get(row.label) or (row.pending_kind, row.pending_status)


def _link(
    item: LinkItem, rows: Mapping[str, PromptRow], suggested: Mapping[str, tuple[str, str]]
) -> Proposed | str:
    """The suggestion `item` makes, or why it is left out."""
    a, b = rows.get(item.from_), rows.get(item.to)
    if a is None or b is None:
        return "bad_ref"
    if a.key == b.key:
        return "self_link"
    if not (a.is_new or b.is_new):
        return "no_new_end"
    if item.relation not in LINK_RELATIONS:
        return "relation"
    from_kind, from_status = _kind_and_status(a, suggested)
    to_kind = _kind_and_status(b, suggested)[0]
    if item.relation in _OUTCOMES and (from_kind, from_status) == ("experiment", "planned"):
        return "planned_outcome"
    if not relation_allowed(item.relation, from_kind, to_kind):
        return "direction"
    if not MIN_SPAN_CHARS <= len(collapse_ws(item.quote)) <= QUOTE_CHARS:
        return "quote"
    new_ends = [r for r in (a, b) if r.is_new]
    # Only the new rows' own text grounds a quote: one copied from a stored row fails. The
    # quote kept is the row's own words, which the reviewer reads.
    quote = document_span(item.quote, [r.value for r in new_ends])
    if not quote:
        return "ungrounded"
    reason = one_line(item.reason, REASON_CHARS)
    if not reason:
        return "no_reason"
    # Rejecting a held row drops the suggestions that name it as their memory end.
    memory, target = (b, a) if not a.is_new or (b.held and not a.held) else (a, b)
    said: set[SuggestionSaidBy] = {r.said_by or "assistant" for r in new_ends}
    return Proposed(
        type="link",
        memory=memory,
        target=target,
        relation=item.relation,
        from_key=a.key,
        to_key=b.key,
        kind="",
        status="",
        reason=reason,
        quote=quote,
        said_by=said.pop() if len(said) == 1 else "mixed",
    )


def validate(
    reply: Reply, new_rows: Sequence[PromptRow], candidates: Sequence[PromptRow]
) -> Validated:
    """The suggestions of `reply` a person may be shown, in the reply's order, kinds
    first, and every other one counted once by why it was left out."""
    rows = {r.label: r for r in (*new_rows, *candidates)}
    drops: Counter[str] = Counter()
    if reply.malformed:
        drops["shape"] = reply.malformed
    kinds: dict[str, Proposed] = {}
    for kind_item in reply.kinds:
        got = _kind(kind_item, rows, kinds)
        if isinstance(got, str):
            drops[got] += 1
        else:
            kinds[got.memory.label] = got
    # A kind this reply suggests counts as the row's kind for its links.
    suggested = {label: (p.kind, p.status) for label, p in kinds.items()}
    links: list[Proposed] = []
    per_row: Counter[str] = Counter()
    seen: set[tuple[str, str, str]] = set()
    for link_item in reply.links:
        got = _link(link_item, rows, suggested)
        if isinstance(got, str):
            drops[got] += 1
            continue
        fingerprint = (got.from_key, got.relation, got.to_key)
        if fingerprint in seen:
            drops["duplicate"] += 1
        elif per_row[got.memory.label] >= MAX_LINKS_PER_ROW:
            drops["row_cap"] += 1
        else:
            seen.add(fingerprint)
            per_row[got.memory.label] += 1
            links.append(got)
    kept = [*kinds.values(), *links]
    if len(kept) > MAX_PER_REPLY:
        drops["reply_cap"] += len(kept) - MAX_PER_REPLY
    return Validated(tuple(kept[:MAX_PER_REPLY]), drops)


def accept_group(type: str, relation: str) -> int:
    """The group an accept writes a suggestion in: 0 for a kind, 1 for a structural link,
    2 for an evidence link. Decide writes one group at a time, in that order."""
    return 0 if type == "kind" else _GROUPS[relation]


def order_for_accept[T](
    items: Sequence[T], type_and_relation: Callable[[T], tuple[str, str]]
) -> list[T]:
    """`items` in accept order (`accept_group`), each group in the order given."""
    return sorted(items, key=lambda item: accept_group(*type_and_relation(item)))
