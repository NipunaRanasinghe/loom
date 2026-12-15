"""The rebuild of ClickHouse's `loom.conversation_threads`, the projection of the Postgres
authority's thread heads, after a restore of either store (`loom reconcile`, once the
erasures ran again): the projected heads copied into a twin table in key order, the twin
exchanged in and the old table dropped. A row of a head the restore lost or rewound goes,
and so does each removal version of an expired head.

Until the boot's copy of ClickHouse's thread rows has ended (`threads_boot`), ClickHouse's
table is the only copy of the threads it has not read, so a rebuild from the heads would
lose them: the step then leaves the table as it is and starts the copy again from its
first key, and the next boot copies every live row, a newer version replacing a head the
restore rewound. It runs only with every process stopped, so no erasure and no
publication runs while the twin fills.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

from server.knowledge.app.thread_publish import PROJECTION, head_row
from server.knowledge.store import pg_threads, thread_turns

# not a setting: the heads one page reads and one insert sends, a bound on memory
PAGE_ROWS = 5000


@dataclass
class Rebuilt:
    # The heads the projection now holds a row of; None when the copy was restarted.
    rows: int | None
    line: str


async def rebuild(ch: Any, *, table: str = PROJECTION) -> Rebuilt:
    """Rebuild the projection `table` from the projected heads, or start the copy again
    when it has not ended."""
    if not await pg_threads.copy_ended():
        await pg_threads.restart_walk()
        return Rebuilt(
            None,
            f"{table}: left as it is, and its copy into the heads started again, since that "
            "copy had not ended; the next boot copies its live rows",
        )
    rows = await thread_turns.replace_table(table, _pages(), ch=ch)
    return Rebuilt(rows, f"{table}: rebuilt from {rows} projected thread heads")


async def _pages() -> AsyncIterator[list[dict[str, Any]]]:
    """The projected heads' rows in key order, a page at a time."""
    after = ("", "", "")
    while page := await pg_threads.projected_page(after, PAGE_ROWS):
        yield [head_row(h) for h in page]
        if len(page) < PAGE_ROWS:
            return
        after = (page[-1].org, page[-1].namespace, page[-1].thread_id)
