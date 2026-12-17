"""The typed path behind a memory and in front of it (`memory.chain`): the rows reached
over every relation from a seed, up to four edges away, each with its kind, status and
label, the edges between them as sentences, and the pending suggestions about them, kept
apart from the path. A key the caller cannot read is counted, never named.
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from server.memory.api.models_decision import DecisionRow
from server.memory.api.models_kinds import KindAssessment, KindStateOptional


class MemoryChainInput(BaseModel):
    """The rows a memory rests on and the evidence about it, or the rows resting on it.

    A key the caller cannot read is counted in `not_shown`, never named."""

    org: str
    namespace: str
    # The key of the row to start from.
    memory_key: str = Field(min_length=1, max_length=1024)
    # why: what it rests on and the evidence for and against it; impact: what rests on it;
    # both walks each; default why.
    direction: Literal["why", "impact", "both"] = "why"
    # How many edges to follow from the seed, 1 to 4; default 3.
    depth: int = Field(default=3, ge=1, le=4)


class ChainRow(KindStateOptional):
    # The row's id and writer identity.
    memory_id: str
    agent: str
    user_id: str
    session_id: str
    memory_type: str
    # The served label: refuted, set aside or undecided; '' for none.
    label: str = ""
    # The first 200 characters of its text; '' when the row reads high.
    excerpt: str = ""
    # Who wrote its current claim, and when; '' and null when its history is not read yet,
    # or is too long to read back to the claim's first version.
    written_by: str = ""
    written_at: datetime | None = None
    # Who refuted it or set it aside, and when; '' and null for a row that is neither, or
    # whose history is too long to read back to that state's first version.
    state_by: str = ""
    state_at: datetime | None = None
    # A hypothesis's assessments, every one that counts for its status, newest first; []
    # for any other row.
    assessments: list[KindAssessment] = Field(default_factory=list)


class ChainNode(BaseModel):
    memory_key: str
    # Edges from the seed; 0 for the seed.
    hop: int
    # seed, why or impact: the side of the seed the node was reached on.
    direction: Literal["seed", "why", "impact"]
    # The node's live rows you can read, at most 5, newest first.
    rows: list[ChainRow]


class ChainEdge(BaseModel):
    from_key: str
    to_key: str
    relation: str
    # Who linked it; '' when unknown.
    author: str = ""
    # When the edge was declared, else when it was written.
    at: datetime
    # The edge as one sentence, each end with its kind and status.
    sentence: str


class ChainSuggestion(BaseModel):
    # The id memory.suggestion_decide takes.
    suggestion_id: str
    # link: from_key may link to to_key; kind: from_key may be of suggested_kind.
    what: Literal["link", "kind"]
    from_key: str
    # The link's other end; '' for a kind.
    to_key: str = ""
    # The link's relation; '' for a kind.
    relation: str = ""
    # The kind suggested; '' for a link.
    suggested_kind: str = ""
    # Who said the rows it rests on: a person's name, "the assistant", or "<person> and the
    # assistant" when both did.
    said_by: str
    # The suggestion as one sentence, marked as not accepted.
    sentence: str


class MemoryChainOutput(BaseModel):
    # The key sent.
    seed: str
    # The seed's decision record, when the seed is a decision; else null.
    seed_decision: DecisionRow | None = None
    # Every node shown, the seed first, then by hop and key.
    nodes: list[ChainNode]
    # The edges whose two ends are both shown, newest first.
    edges: list[ChainEdge]
    # Pending suggestions about the shown nodes; never part of the path or its depth.
    suggested: list[ChainSuggestion] = Field(default_factory=list)
    # Keys reached that you cannot read, or that hold no live row; counted, never named.
    not_shown: int = 0
    # True when the walk stopped at 200 nodes a direction, or a hop held more edges than
    # one read takes.
    cut: bool = False
