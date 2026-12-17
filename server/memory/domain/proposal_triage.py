"""Which pending proposal of a key a decision is made on, and the codes that leave a key
undecided.

Several identities of a namespace can hold one key, so a key can hold several pending
proposals. A reviewer's decision names the one it read by that row's content hash; the
owner policy judges a key's graded record, not a text, and sends none.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

# The closed set a result's `code` is drawn from: "" for a decided key, else why the key
# is left as it is. `not_proposed` words its sentence with the status the row holds, and
# `checks_required` with the suite and what its checks say (`checks_reason`). A writer
# that decides in a namespace that is its own decides only the session memories it wrote
# (`not_writer`), and a reopen names a rejected proposal (`not_rejected`).
CHECKS_REQUIRED = "checks_required"
NOT_FOUND = "not_found"
NOT_PROPOSED = "not_proposed"
HASH_REQUIRED = "hash_required"
CHANGED = "changed"
AMBIGUOUS = "ambiguous"
NOT_INDEPENDENT = "not_independent"
PROPOSER_UNKNOWN = "proposer_unknown"
VALUE_REFUSED = "value_refused"
NOT_WRITER = "not_writer"
NOT_REJECTED = "not_rejected"

REASONS: dict[str, str] = {
    NOT_FOUND: "no memory holds this key",
    HASH_REQUIRED: "send the content hash of the text you read for this key",
    CHANGED: "the text changed since it was read; read it again",
    AMBIGUOUS: "several pending proposals of this key match",
    NOT_INDEPENDENT: (
        "the reviewer proposed it; another administrator accepts it, or the reviewer from "
        "the dashboard, the CLI or an SDK where the namespace does not require "
        "independent review"
    ),
    PROPOSER_UNKNOWN: (
        "no proposer is recorded, so it cannot be accepted; reject it and propose it again"
    ),
    VALUE_REFUSED: "the value is refused by an earlier deletion; delete the proposal",
    NOT_WRITER: (
        "here a writer decides only the session memories it wrote; an administrator decides "
        "the rest"
    ),
    NOT_REJECTED: "no rejected proposal holds this key",
}

Head = Mapping[str, Any]


def checks_reason(suite: str, revision: int, state: str, failed: int, unavailable: int) -> str:
    """The sentence of `checks_required`: the required suite that covers the key, at its
    current revision, and what its checks say of the proposed content. `state` is the
    content's state under the suite, not `satisfied`; `failed` and `unavailable` count
    the deciding set's cases. A set with a case that could not run and no set at all both
    read `missing`, and the sentence tells them apart."""

    def cases(n: int) -> str:
        return f"{n} case" if n == 1 else f"{n} cases"

    if state == "failed":
        what = f"{cases(failed)} failed for this content"
    elif state == "outdated":
        what = "its results are for other content or an earlier revision"
    elif unavailable:
        what = f"{cases(unavailable)} could not run for this content"
    else:
        what = "no results for this content"
    return f"suite {suite} (revision {revision}) is required: {what}"


def pick(pending: Sequence[Head], sent: str, bound: bool) -> tuple[Head | None, str]:
    """The pending row of one key that a decision is made on, or the code that leaves the
    key undecided. `pending` is every pending head of the key with its stored
    `content_sha256`, `sent` the hash the caller read, and `bound` whether the decision
    binds a text: a reviewer's does, the owner policy's does not.

    A bound decision takes the row whose stored hash equals `sent` when exactly one
    does, and is `ambiguous` when several do. When none does, a key with one pending row
    still names it: the caller compares `sent` on the whole row, whose served hash can
    differ from the stored one. An unbound decision takes a key's only pending row and
    leaves a shared key to a person."""
    if not bound:
        return (pending[0], "") if len(pending) == 1 else (None, AMBIGUOUS)
    if not sent:
        return None, HASH_REQUIRED
    named = [head for head in pending if head["content_sha256"] == sent]
    if len(named) == 1:
        return named[0], ""
    if named:
        return None, AMBIGUOUS
    return (pending[0], "") if len(pending) == 1 else (None, CHANGED)
