"""The statements that delete the task events not yet sent from `loom.task_outbox`
(server/tasks/store/pg_task_outbox.py) once no send of them can land, for
`pg.delete_unsent`: a namespace's erasure and the removal of a reminder just posted.

A send of a row starts before its lease's end, or before the fence parking kept (NULL for
a row never claimed), and lands within the insert bound, so a row goes once that is the
insert bound ago.
"""

from __future__ import annotations

SENDS_UNTIL = "GREATEST(NULLIF(lease_until, 'infinity'), fenced_until)"
# The scopes, each beside `org = $1`: a namespace's rows, found through outbox_inbox's
# org prefix, and one task's, through outbox_task's.
NAMESPACES = "namespace = ANY($2::text[])"
TASK = "task_id = $2"


def delete_unsent(scope: str) -> str:
    """The scope's rows no send can still land, deleted; the insert bound is `$3`."""
    return (
        f"WITH gone AS (DELETE FROM loom.task_outbox WHERE org = $1 AND {scope} "
        f"AND COALESCE({SENDS_UNTIL}, '-infinity') <= now() - make_interval(secs => $3) "
        "RETURNING 1) SELECT count(*) FROM gone"
    )


def left(scope: str) -> str:
    """The scope's rows left and the seconds until the latest send of them can start."""
    return (
        f"SELECT count(*) AS n, extract(epoch FROM max({SENDS_UNTIL}) - now()) AS left_s "
        f"FROM loom.task_outbox WHERE org = $1 AND {scope}"
    )
