"""The audit rows that say how a document left a namespace: the newest delete, bulk delete
or move of each address, and a source's retirement rows, which name no address. Read by
the decision cascade's cause inference and by `knowledge.list deleted_only`
(docs/architecture/decision-lineage.md).

Each read is on `loom.audit_log`'s `(org, namespace, event_type, ts)` prefix from a
lower time bound; a move's own row, written where the documents went, is found by the
namespace it names in `from_namespace`. An address's rows count only around its tombstone
(`RETIREMENT_MATCH`): a row from before it is of an earlier deletion a restore undid, and
a delete's row lands right after its own tombstone, so a later one is of a call that found
the document already gone, as after a move."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, Final

from server.core import ch_params
from server.core.datetimes import as_aware_utc
from server.core.repo_base import _CHClient, _default_client
from server.knowledge.domain.deleted_reasons import RETIREMENT_MATCH

# not a setting: a page spanning more retirement rows of its sources loses the rest
RETIREMENTS_MAX: Final = 10_000

_REMOVAL_EVENTS: Final = """SELECT src AS source_uri,
       argMax(kind, at) AS event_type, argMax(actor, at) AS actor, max(at) AS ts,
       argMax(dest, at) AS moved_to
FROM (
    SELECT ts AS at, actor, event_type AS kind, if(namespace = {ns:String}, '', namespace) AS dest,
           arrayJoin(if(JSONHas(subject, 'source_uris'),
                        JSONExtract(subject, 'source_uris', 'Array(String)'),
                        [JSONExtractString(subject, 'source_uri')])) AS src,
           -- ms from the address's tombstone to the row
           toUnixTimestamp64Milli(ts)
               - {deleted_ms:Array(Int64)}[indexOf({uris:Array(String)}, src)] AS lag
    FROM loom.audit_log
    WHERE org = {org:String} AND ts >= {since:DateTime64(3)}
      -- a delete's row is written where the document was; a move's own row where the
      -- documents went, naming where they came from and only the documents that moved
      -- (the row the transport writes here names every document the call asked for)
      AND ((namespace = {ns:String}
            AND event_type IN ('knowledge.delete', 'knowledge.bulk_delete'))
           OR (event_type = 'knowledge.move'
               AND JSONExtractString(subject, 'from_namespace') = {ns:String}))
)
WHERE src IN {uris:Array(String)}
  -- a move's own row lands once all the call's documents have moved: no upper bound
  AND lag >= -{match_ms:Int64} AND (kind = 'knowledge.move' OR lag <= {match_ms:Int64})
GROUP BY src
LIMIT {lim:UInt32}"""


async def removal_events(
    org: str,
    namespace: str,
    deleted_at: Mapping[str, datetime],
    *,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The newest `knowledge.delete`, `knowledge.bulk_delete` or `knowledge.move` row of
    each address that counts for its tombstone at `deleted_at[address]`, with its actor
    and time, and for a move the namespace it went to (`moved_to`, '' for a delete): one
    row per address that has one."""
    if not deleted_at:
        return []
    at = {u: as_aware_utc(t) for u, t in deleted_at.items()}
    ms = {u: int(t.timestamp() * 1000) for u, t in at.items()}
    match_ms = int(RETIREMENT_MATCH.total_seconds() * 1000)
    out: list[dict[str, Any]] = []
    for part in ch_params.chunks_multi(
        sorted(ms), widths=lambda u: (ch_params.rendered_width(u), ch_params.rendered_width(ms[u]))
    ):
        out += await (ch or _default_client()).query_all(
            _REMOVAL_EVENTS,
            {
                "org": org,
                "ns": namespace,
                "since": min(at[u] for u in part) - RETIREMENT_MATCH,
                "uris": part,
                "deleted_ms": [ms[u] for u in part],
                "match_ms": match_ms,
                "lim": len(part),
            },
        )
    return out


async def retirements(
    org: str,
    namespace: str,
    names: Sequence[str],
    *,
    since: datetime,
    until: datetime,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The `knowledge.delete` rows a retirement of the named sources wrote between `since`
    and `until`, oldest first: each names the source, the reason and the actor, never an
    address."""
    if not names:
        return []
    return await (ch or _default_client()).query_all(
        """SELECT JSONExtractString(subject, 'source_name') AS source_name,
               JSONExtractString(subject, 'reason') AS reason, actor, ts
        FROM loom.audit_log
        WHERE org = {org:String} AND namespace = {ns:String} AND event_type = 'knowledge.delete'
          AND ts >= {since:DateTime64(3)} AND ts <= {until:DateTime64(3)}
          AND JSONExtractString(subject, 'reason') != ''
          AND JSONExtractString(subject, 'source_name') IN {names:Array(String)}
        ORDER BY ts
        LIMIT {lim:UInt32}""",
        {
            "org": org,
            "ns": namespace,
            "since": since,
            "until": until,
            "names": sorted(set(names)),
            "lim": RETIREMENTS_MAX,
        },
    )


__all__ = ["RETIREMENTS_MAX", "removal_events", "retirements"]
