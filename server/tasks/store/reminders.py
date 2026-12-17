"""The removal of a reminder task just posted: one whose post was cut, or one an erasure
began beside."""

from __future__ import annotations

from server.core import pg
from server.core.repo_base import _CHClient, _default_client
from server.tasks.domain import outbox

_ONE_TASK = "WHERE org = {org:String} AND inbox = {inbox:String} AND task_id = {id:UUID}"

# Under the Postgres authority: the task's row, then its events the send pass has not
# sent, each once no send of it can land (`server.tasks.domain.outbox`).
_DELETE_PG_TASK = "DELETE FROM loom.tasks WHERE org = $1 AND task_id = $2"
_DELETE_UNSENT = outbox.delete_unsent(outbox.TASK)
_LEFT = outbox.left(outbox.TASK)


async def remove_posted(org: str, inbox: str, task_id: str, *, ch: _CHClient | None = None) -> None:
    """Delete one task's row versions and its events, each inside the (org, inbox) range
    of its table, and wait for every replica: the next pass, or the erasure that began
    meanwhile, then finds neither. Under the Postgres authority the row and its unsent
    events go from Postgres first, and the events in ClickHouse once no send can land."""
    ch = ch or _default_client()
    params = {"org": org, "inbox": inbox, "id": task_id}
    settings = {"lightweight_deletes_sync": 2}
    if pg.enabled():
        await _remove_pg(org, task_id)
    else:
        await ch.execute(f"DELETE FROM loom.tasks {_ONE_TASK}", params=params, settings=settings)
    await ch.execute(f"DELETE FROM loom.task_events {_ONE_TASK}", params=params, settings=settings)


async def _remove_pg(org: str, task_id: str) -> None:
    async with pg.transaction() as conn:
        await pg.bound_lock_waits(conn)
        await conn.execute(_DELETE_PG_TASK, org, task_id)
    # With its row gone no transition of the task commits another event.
    await pg.delete_unsent(_DELETE_UNSENT, _LEFT, (org, task_id))
