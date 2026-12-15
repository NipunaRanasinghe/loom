"""org.set_retention / org.retention — wire models.

An org admin sets the retention every namespace of the org follows unless it sets its
own `retention_days`, on the tables a namespace's retention applies to. Rows keep their
own namespace's value and their org's apart, so a later change of either is exact.
"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field


class OrgSetRetentionInput(BaseModel):
    org: str
    # Days the rows of the org's namespaces without their own retention_days are kept;
    # 0 removes the default (each table's own default applies). Under the Postgres
    # authority a thread's title, metadata and run_id are deleted too, once unchanged for
    # this long with no turn of the thread left.
    retention_days: int = Field(ge=0, le=36500)


class OrgRetentionInput(BaseModel):
    org: str


class OrgRetentionOutput(BaseModel):
    org: str
    # The org's default retention in days; 0 when it sets none.
    retention_days: int = 0
    # Who made the last change; "" when it was never set.
    updated_by: str = ""
    # When the value last changed (UTC), None when it was never set.
    retention_changed_at: datetime | None = None
    # When a change of the value reaches the rows written before it, as an estimate
    # (UTC): a lengthening holds them at the next reconcile pass, a lowering deletes them
    # after their restamp and the TTL merge it schedules. Set only by org.set_retention
    # when it changes the value, and null when the estimate could not be read.
    retention_applies_by: datetime | None = None
