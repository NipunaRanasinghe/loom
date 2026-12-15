"""The shipped-index surface: code.paths_ingest and code.paths_status, through which
another Loom instance (the indexer instance) ships the index of an entry this
deployment does not index itself.
"""

from __future__ import annotations

import uuid

from pydantic import BaseModel, Field, field_validator

from server.code.api.models_common import _CodeIdentity
from server.code.domain.index.path_snapshot import PathsHeader

# ============================================================
# code.paths_ingest / code.paths_status (an index another instance ships)
# ============================================================


class CodePathsIngestInput(_CodeIdentity):
    # The UUID every part of one shipment is uploaded under. Dashed and bare-hex
    # spellings both pass.
    batch_id: str = Field(min_length=8, max_length=64, json_schema_extra={"format": "uuid"})
    # This part's position in the batch, 0-based (`0 <= seq < header.total_parts`).
    seq: int = Field(ge=0)
    # What the shipment is: required on part 0, which starts the batch, and refused on
    # every other part.
    header: PathsHeader | None = None
    # Base64 of one gzip member: a slice of the batch's JSON Lines body, at most
    # 4,194,304 characters.
    payload: str = Field(min_length=1)

    # The staging tables key on a UUID column: a malformed id is refused here, not by
    # the insert.
    @field_validator("batch_id")
    @classmethod
    def _batch_uuid(cls, v: str) -> str:
        try:
            uuid.UUID(v)
        except ValueError:
            raise ValueError("must be a UUID") from None
        return v


class CodePathsIngestOutput(BaseModel):
    # The batch this part was stored under, as sent.
    batch_id: str
    # Distinct parts of the batch stored so far.
    parts_received: int
    # The batch's part count, from its header.
    total_parts: int
    # True once every part is stored; the apply worker then picks the batch up.
    complete: bool


class CodePathsStatusInput(_CodeIdentity):
    # The UUID the parts were uploaded under.
    batch_id: str


class CodePathsStatusOutput(BaseModel):
    # The batch asked about.
    batch_id: str
    status: str  # pending | applied | failed
    # Distinct parts of the batch stored so far.
    parts_received: int
    # The batch's part count, from its header.
    total_parts: int
    # The first 1000 part numbers not stored yet, ascending: what an uploader sends next.
    missing_parts: list[int] = Field(default_factory=list)
    # Path records the batch holds, from its header.
    paths: int = 0
    # Path records applied so far.
    paths_applied: int = 0
    # Why the apply failed, as Loom's own sentence or the failure's kind; '' unless
    # `status` is failed.
    error: str = ""
    # The commit the batch's rows are at.
    commit_sha: str = ""
    # When the apply worker applied the batch; '' until then.
    applied_at: str = ""
    # The namespace's indexed commit now; '' before its first applied shipment.
    git_head: str = ""
