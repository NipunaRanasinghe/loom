"""Cache generations under the Postgres authority (`loom.cache_generations`): one counter
per (org, kind) of change a process cache keeps, bumped in the change's transaction and
announced on `loom_generation` once it commits; why it waits for the commit:
docs/architecture/storage-layout.md#cache-generations.

A notice is `kind:generation:org[:namespace]`, the namespace last so a reserved name that
holds ':' still parses.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Sequence
from typing import Any

from server.core import pg
from server.core.logging_config import log_value

log = logging.getLogger(__name__)

CHANNEL = "loom_generation"

_BUMP = (
    "INSERT INTO loom.cache_generations AS g (org, kind, generation) VALUES ($1, $2, 1) "
    "ON CONFLICT (org, kind) DO UPDATE SET generation = g.generation + 1 "
    "RETURNING generation"
)
# Its own transaction's commit waits for no WAL flush and no standby, so it holds the notify
# lock briefly.
_NOTIFY = (
    "SELECT set_config('synchronous_commit', 'off', true), pg_notify($1, n) "
    "FROM unnest($2::text[]) AS n"
)
READ_ALL = "SELECT org, kind, generation FROM loom.cache_generations"
_KIND = "SELECT org, generation FROM loom.cache_generations WHERE kind = $1"
_KIND_OF = f"{_KIND} AND org = ANY($2::text[])"


def notice(kind: str, generation: int, org: str, namespace: str = "") -> str:
    head = f"{kind}:{generation}:{org}"
    return f"{head}:{namespace}" if namespace else head


async def bump(conn: Any, org: str, kinds: Iterable[str], namespace: str = "") -> list[str]:
    """Bump `org`'s generation of each of `kinds` in the caller's transaction, in sorted
    order (the lock order: two transactions taking one org's rows never wait on each
    other in a cycle), and return the notices to send once it commits."""
    notices = []
    for kind in sorted(set(kinds)):
        generation = await conn.fetchval(_BUMP, org, kind)
        notices.append(notice(kind, int(generation), org, namespace))
    return notices


async def send(notices: Sequence[str]) -> None:
    """Send `notices` now, in a transaction of their own (`_NOTIFY`)."""
    await pg.execute(_NOTIFY, CHANNEL, list(notices))


async def notify(notices: Sequence[str], *, strict: bool = False) -> None:
    """Send `notices` after the commit that bumped them, tried twice, then logged. With
    `strict` the second failure raises instead, so the change answers an error rather than
    success unheard."""
    if not notices:
        return
    for attempt in (1, 2):
        try:
            await send(notices)
            return
        except Exception as e:  # logged: the TTL bounds a change; re-raised for a strict one
            if attempt == 2:
                if strict:
                    raise
                log.warning(
                    "cache generations: notices %s not sent: %s",
                    log_value(", ".join(notices)),
                    log_value(e),
                )


async def kind_rows(kind: str, orgs: Sequence[str] | None = None) -> dict[str, int]:
    """Each org's generation of `kind`, read on the pool: every org's, or only `orgs`' (by
    the primary key). An org with no row has generation 0 and is left out."""
    if orgs is None:
        rows = await pg.fetch(_KIND, kind)
    else:
        rows = await pg.fetch(_KIND_OF, kind, list(orgs))
    return {str(r["org"]): int(r["generation"]) for r in rows}
