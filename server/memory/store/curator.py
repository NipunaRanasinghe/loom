"""The reads behind `curator.status`: a namespace's proposal queue in counts, its facts
with a harm report, the keys its failed graded runs relied on, the rows at the
identities its open problem reports name, its facts under a tag,
its pinned facts, the facts served on several days and the `used` labels of its pins.
Every statement of a section names one (org, namespace) and returns no value and no
content hash. One reads the value column, of the pinned rows alone, and returns the
length of the text the startup context prints for each. Two more locate the
namespace-wide facts that cite a document or are a definition taken from one, and read
from the stored citations of the first kind the documents they name, each with the
document hash it cited. The handler reads the hash a
finding cites with `finding_evidence.revisions_for`. Two statements are the scheduled
pass's: the namespaces whose mode lets it read them, and one namespace's mode. The last
two are the model step's: the pending proposals a model may be asked about, with the
stored hash of each and no value, and the text of the few it asks about, cut in the
statement. One more is a request's: the pending proposals among the ids it names, with
the mark and the scope that pass one over. One is the count of overridden opinions':
the decisions people made on the proposals it names, each with the content hash the
audit log recorded for it, which the handler compares and never serves."""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from datetime import date, timedelta
from typing import Any

from server.core import org_registry, pg_mirrors, pg_registry
from server.core.ch_params import chunks
from server.core.datetimes import naive_utc_now
from server.core.hashing import hash_text
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.knowledge.domain.citation_pointer import MAX_STORED_BYTES
from server.memory.domain.curator import MODE_OFF
from server.memory.domain.trust import HUMAN_PREFIX

# not a setting: bounds one read; a section whose read reaches it answers `too_large`
SCAN_CAP = 2000

# `age` counts the days that have passed whole; `dateDiff` counts the midnights between.
_PENDING_SQL = """
    SELECT count() AS pending,
           if(count() = 0, 0, age('day', min(created_at), now())) AS oldest_days
    FROM loom.memory FINAL
    WHERE org = {org:String} AND namespace = {ns:String}
      AND tombstoned_at IS NULL AND status = 'proposed'
"""

# A fact keeps its `created_at` through every version, so a version written as a proposal
# with a `created_at` inside the window is a proposal filed inside it, whatever its row
# says now. The history holds every version; the distinct count folds them.
_FILED_SQL = """
    SELECT uniqExact(memory_id) AS filed
    FROM loom.memory_versions
    WHERE org = {org:String} AND namespace = {ns:String}
      AND status = 'proposed'
      AND created_at >= now() - INTERVAL 7 DAY
"""

# The audit log's sort key is (org, namespace, event_type, ts): the two decision events
# of the window are two key ranges. One audit row is one decided proposal, whoever
# decided it and whatever identity the proposal was filed under.
_DECISIONS_SQL = """
    SELECT countIf(event_type = 'memory.proposal_accept'
                   AND ts >= now64(3) - INTERVAL 7 DAY) AS accepted_7d,
           countIf(event_type = 'memory.proposal_reject'
                   AND ts >= now64(3) - INTERVAL 7 DAY) AS rejected_7d,
           countIf(event_type = 'memory.proposal_accept') AS accepted_30d,
           countIf(event_type = 'memory.proposal_reject') AS rejected_30d
    FROM loom.audit_log
    WHERE org = {org:String} AND namespace = {ns:String}
      AND event_type IN ('memory.proposal_accept', 'memory.proposal_reject')
      AND ts >= now64(3) - INTERVAL 30 DAY
"""

# The decisions of the same two key ranges that a person made on the proposals named,
# no earlier than the window of `_DECISIONS_SQL` and than `since_ms`. The subject is the
# audit row's JSON: the id and the content hash of the decided proposal are read from
# it, and nothing else of it.
_DECISIONS_BY_PEOPLE_SQL = """
    SELECT event_type,
           toUnixTimestamp64Milli(ts) AS decided_ms,
           JSONExtractString(subject, 'memory_id') AS id,
           JSONExtractString(subject, 'content_sha256') AS content_sha256
    FROM loom.audit_log
    WHERE org = {org:String} AND namespace = {ns:String}
      AND event_type IN ('memory.proposal_accept', 'memory.proposal_reject')
      AND ts >= greatest(now64(3) - INTERVAL 30 DAY, fromUnixTimestamp64Milli({since_ms:Int64}))
      AND startsWith(actor, {person:String})
      AND JSONExtractString(subject, 'memory_id') IN {ids:Array(String)}
    LIMIT {lim:UInt32}
"""

# `AS id`, not `AS memory_id`: a same-name alias shadows the column the GROUP BY reads.
# Every recall, use and evidence event writes a total with no harm, which cannot change
# the sum: only the totals that hold a report or a retraction are grouped.
_HARMED_SQL = """
    SELECT toString(memory_id) AS id, sum(harm_count) AS harm
    FROM loom.memory_usage_totals
    WHERE org = {org:String} AND namespace = {ns:String}
      AND harm_count != 0
    GROUP BY memory_id
    HAVING harm > 0
    ORDER BY harm DESC, memory_id
    LIMIT {lim:UInt32}
"""

# A run counts once for each key it relied on, as `memory.proposals` counts graded runs.
# The empty key is dropped where the keys are unrolled, so the WHERE names no alias.
_FAILED_KEYS_SQL = """
    SELECT key AS memory_key, count() AS fails
    FROM loom.agent_runs FINAL
    ARRAY JOIN arrayFilter(k -> k != '', arrayDistinct(memories_used)) AS key
    WHERE org = {org:String} AND namespace = {ns:String}
      AND grade = 'fail'
    GROUP BY key
    ORDER BY fails DESC, key
    LIMIT {lim:UInt32}
"""

# `AS id`, not `AS memory_id`: a same-name alias shadows the column in every clause.
_ROW = "toString(memory_id) AS id, memory_key"
_LIVE = (
    "FROM loom.memory FINAL "
    "WHERE org = {org:String} AND namespace = {ns:String} "
    "AND tombstoned_at IS NULL AND status IN {statuses:Array(String)}"
)

# The length of a value as the startup context prints it (`context_pack._value_text`): a value
# stored as a JSON string is printed decoded, any other as stored, and the budget counts
# characters. The stored length counts bytes, and JSON writes a character outside ASCII as
# six of them. The rows are named by id and version and read without FINAL, so the value
# column is read for the granules that hold them and not for the namespace; a version
# two parts hold is one row.
_SHOWN_CHARS_SQL = """
    SELECT toString(memory_id) AS id,
           lengthUTF8(if(JSONType(value) = 'String', JSONExtractString(value), value)) AS chars
    FROM loom.memory
    WHERE org = {org:String} AND namespace = {ns:String}
      AND (memory_id, version) IN {pairs:Array(Tuple(UUID, UInt64))}
    LIMIT 1 BY memory_id, version
    LIMIT {lim:UInt32}
"""

# The served facts of the namespace-wide scope that can go stale with a document: those
# graded `cited`, and the definitions whose source is the address of a document row of
# the namespace. A definition whose source is a gap id or a query group is no part of
# the scan. The document rows are looked up by the sources the namespace's definitions
# name, a set of keys of the documents' sort key, so the read grows with the
# namespace's facts and not with its documents; any version of a definition names a
# key, which only widens the lookup. No value and no `evidence` is read under FINAL.
_CITING_ROWS_SQL = (
    "SELECT toString(memory_id) AS id, version, grounding, memory_type, source_resource_id "
    f"{_LIVE} AND user_id = '-' AND session_id = '-' "
    "AND (grounding = 'cited' OR (memory_type = 'definition' AND source_resource_id != '' "
    "AND source_resource_id IN (SELECT source_uri FROM loom.documents "
    "WHERE org = {org:String} AND namespace = {ns:String} "
    "AND source_uri IN (SELECT source_resource_id FROM loom.memory "
    "WHERE org = {org:String} AND namespace = {ns:String} "
    "AND memory_type = 'definition' AND source_resource_id != '')))) "
    "ORDER BY version DESC, memory_id LIMIT {lim:UInt32}"
)

# The references a `cited` row stores that a document head can be compared with: of kind
# `document`, holding the document row's hash, to a document of the row's own namespace
# (a reference that names no namespace names the row's). Each as its key and that hash,
# in stored order; no other field of a reference leaves the statement. The column is
# read as untrusted text: a value over the bound a writer keeps (`MAX_STORED_BYTES`) or
# of another shape gives no reference. The rows are named by id and version and read
# without FINAL, as `_SHOWN_CHARS_SQL` reads its rows.
_CITED_EVIDENCE_SQL = """
    WITH arrayFilter(
             r -> r.kind = 'document' AND r.doc_sha256 != ''
                  AND r.namespace IN ('', {ns:String}),
             JSONExtract(
                 if(length(evidence) <= {max_bytes:UInt32}, evidence, ''),
                 'citations',
                 'Array(Tuple(kind String, namespace String, key String, doc_sha256 String))'
             )
         ) AS judged
    SELECT toString(memory_id) AS id,
           arrayMap(r -> r.key, judged) AS keys,
           arrayMap(r -> r.doc_sha256, judged) AS hashes
    FROM loom.memory
    WHERE org = {org:String} AND namespace = {ns:String}
      AND (memory_id, version) IN {pairs:Array(Tuple(UUID, UInt64))}
    LIMIT 1 BY memory_id, version
    LIMIT {lim:UInt32}
"""

# The table holds one row for a memory, an agent label and a day. A caller chooses its
# agent label, so the days are counted over the memory alone. The sort key bounds the
# read to the namespace, and the month partitions to the window.
_SERVED_DAYS_SQL = """
    SELECT toString(memory_id) AS id, uniqExact(day) AS days
    FROM loom.memory_served_daily
    WHERE org = {org:String} AND namespace = {ns:String}
      AND day > {since:Date}
    GROUP BY memory_id
    HAVING days >= {min_days:UInt32}
    ORDER BY days DESC, memory_id
    LIMIT {lim:UInt32}
"""

# A range of the sort key (org, namespace, memory_id, agent, day) for each id, with the
# cutoff `_SERVED_DAYS_SQL` binds.
_SERVED_DAYS_OF_SQL = """
    SELECT toString(memory_id) AS id, uniqExact(day) AS days
    FROM loom.memory_served_daily
    WHERE org = {org:String} AND namespace = {ns:String}
      AND memory_id IN {ids:Array(UUID)}
      AND day > {since:Date}
    GROUP BY memory_id
    LIMIT {lim:UInt32}
"""

# The totals hold one row a memory, so the probe is bounded by the namespace's memories
# and not by its events.
_USAGE_LABELLED_SQL = """
    SELECT 1 AS labelled
    FROM loom.memory_usage_totals
    WHERE org = {org:String} AND namespace = {ns:String}
      AND used_count != 0
    LIMIT 1
"""

# A range of the sort key (org, namespace, memory_id, ts) for each id; the time bound keeps
# the read from the whole history of a pin, inside what a usage retention keeps (at least
# 31 days). A retracted label subtracts its count.
_USED_SQL = """
    SELECT toString(memory_id) AS id, sum(event_count) AS used
    FROM loom.memory_usage_events
    WHERE org = {org:String} AND namespace = {ns:String}
      AND memory_id IN {ids:Array(UUID)}
      AND ts >= now() - toIntervalDay({days:UInt32})
      AND event_type = 'used'
    GROUP BY memory_id
    HAVING used > 0
    LIMIT {lim:UInt32}
"""


async def proposal_queue(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> dict[str, int]:
    """The namespace's pending proposals: how many (`pending`) and the whole days the
    oldest has waited (`oldest_days`, 0 when none)."""
    row = await (ch or _default_client()).query_one(
        _PENDING_SQL, params={"org": org, "ns": namespace}
    )
    return {k: int((row or {}).get(k) or 0) for k in ("pending", "oldest_days")}


async def proposals_filed(org: str, namespace: str, *, ch: _CHClient | None = None) -> int:
    """Facts first written as a proposal in the last 7 days, decided since or not."""
    row = await (ch or _default_client()).query_one(
        _FILED_SQL, params={"org": org, "ns": namespace}
    )
    return int((row or {}).get("filed") or 0)


async def proposal_decisions(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> dict[str, int]:
    """The proposal decisions the audit log holds for the namespace: those accepted and
    those rejected in the last 7 days (`accepted_7d`, `rejected_7d`) and in the last 30
    (`accepted_30d`, `rejected_30d`)."""
    row = await (ch or _default_client()).query_one(
        _DECISIONS_SQL, params={"org": org, "ns": namespace}
    )
    return {
        k: int((row or {}).get(k) or 0)
        for k in ("accepted_7d", "rejected_7d", "accepted_30d", "rejected_30d")
    }


async def decisions_by_people(
    org: str,
    namespace: str,
    ids: Sequence[str],
    *,
    since_s: int,
    limit: int,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The decisions of the last 30 days, none before `since_s` (epoch seconds), that a
    person made on the proposals `ids`: each with its `event_type`, the millisecond it
    was made (`decided_ms`), the proposal's `id` and the `content_sha256` the decision
    recorded. An actor that does not begin with the person prefix made none of them.
    The ids are bound a slice at a time, and the read stops once it holds more than
    `limit` rows: an answer of more than `limit` was cut."""
    client = ch or _default_client()
    rows: list[dict[str, Any]] = []
    for part in chunks(sorted(set(ids))):
        rows += await client.query_all(
            _DECISIONS_BY_PEOPLE_SQL,
            params={
                "org": org,
                "ns": namespace,
                "since_ms": int(since_s) * 1000,
                "person": HUMAN_PREFIX,
                "ids": part,
                "lim": int(limit) + 1 - len(rows),
            },
        )
        if len(rows) > limit:
            break
    return [
        {
            "event_type": str(r["event_type"]),
            "decided_ms": int(r["decided_ms"]),
            "id": str(r["id"]),
            "content_sha256": str(r["content_sha256"]),
        }
        for r in rows
    ]


async def harmed(
    org: str, namespace: str, *, limit: int, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """Up to `limit` of the namespace's memory ids with a harm report left after
    retractions, most reports first: each with its `id` and `harm` count."""
    return await (ch or _default_client()).query_all(
        _HARMED_SQL, params={"org": org, "ns": namespace, "lim": int(limit)}
    )


async def failed_keys(
    org: str, namespace: str, *, limit: int, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """Up to `limit` of the keys the namespace's runs graded `fail` relied on, the key of
    the most runs first: each with its `memory_key` and `fails`, the number of those runs."""
    return await (ch or _default_client()).query_all(
        _FAILED_KEYS_SQL, params={"org": org, "ns": namespace, "lim": int(limit)}
    )


async def rows_by_key(
    org: str,
    namespace: str,
    keys: Sequence[str],
    *,
    statuses: Sequence[str],
    limit: int,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The namespace's live rows under `keys` whose status is one of `statuses`, every
    identity holding one: each with its `id` and `memory_key`. A key is held once by each
    agent, user and session that wrote it, so the read stops at `limit` rows for each
    slice of `keys` it sends."""
    if not keys:
        return []
    return await query_all_sliced(
        ch or _default_client(),
        f"SELECT {_ROW} {_LIVE} AND memory_key IN {{keys:Array(String)}} LIMIT {{lim:UInt32}}",
        {
            "org": org,
            "ns": namespace,
            "statuses": list(statuses),
            "keys": sorted(set(keys)),
            "lim": int(limit),
        },
        "keys",
    )


async def rows_by_identity(
    org: str,
    namespace: str,
    identities: Sequence[tuple[str, str, str, str]],
    *,
    statuses: Sequence[str],
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The namespace's live rows at `identities`, each an exact `(agent, user_id,
    session_id, memory_key)`, whose status is one of `statuses`: each with its `id` and
    the four columns that name it. An identity with no such row is absent, and another
    holder of its key is never returned. The identities are bound a slice at a time."""
    named = sorted(set(identities))
    if not named:
        return []
    return await query_all_sliced(
        ch or _default_client(),
        f"SELECT {_ROW}, agent, user_id, session_id {_LIVE} "
        "AND (agent, user_id, session_id, memory_key) "
        "IN {identities:Array(Tuple(String, String, String, String))} LIMIT {lim:UInt32}",
        {
            "org": org,
            "ns": namespace,
            "statuses": list(statuses),
            "identities": named,
            "lim": len(named),
        },
        "identities",
    )


async def rows_tagged(
    org: str,
    namespace: str,
    tag: str,
    *,
    statuses: Sequence[str],
    limit: int,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Up to `limit` of the namespace's live rows carrying `tag` whose status is one of
    `statuses`, the last written first: each with its `id` and `memory_key`."""
    return await (ch or _default_client()).query_all(
        f"SELECT {_ROW} {_LIVE} AND has(tags, {{tag:String}}) "
        "ORDER BY version DESC, memory_key LIMIT {lim:UInt32}",
        params={
            "org": org,
            "ns": namespace,
            "statuses": list(statuses),
            "tag": tag,
            "lim": int(limit),
        },
    )


async def pinned_rows(
    org: str,
    namespace: str,
    *,
    statuses: Sequence[str],
    limit: int,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Up to `limit` of the namespace's live pinned rows whose status is one of
    `statuses`, in key order: each with its `id` and the `version` that is live."""
    return await (ch or _default_client()).query_all(
        f"SELECT toString(memory_id) AS id, version {_LIVE} AND pinned = 1 "
        "ORDER BY memory_key, memory_id LIMIT {lim:UInt32}",
        params={"org": org, "ns": namespace, "statuses": list(statuses), "lim": int(limit)},
    )


async def shown_chars(
    org: str,
    namespace: str,
    rows: Sequence[Mapping[str, Any]],
    *,
    ch: _CHClient | None = None,
) -> dict[str, int]:
    """The characters of each row's value as the startup context prints it, by id.
    `rows` name a version each (`id`, `version`), as `pinned_rows` lists them; a version
    the table no longer holds has no entry."""
    pairs = sorted({(str(r["id"]), int(r["version"])) for r in rows})
    if not pairs:
        return {}
    found = await query_all_sliced(
        ch or _default_client(),
        _SHOWN_CHARS_SQL,
        {"org": org, "ns": namespace, "pairs": pairs, "lim": len(pairs)},
        "pairs",
    )
    return {str(r["id"]): int(r["chars"]) for r in found}


async def citing_rows(
    org: str,
    namespace: str,
    *,
    statuses: Sequence[str],
    limit: int,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Up to `limit` of the namespace-wide live rows, with a status of `statuses`, that
    are graded `cited` or are a definition whose source is the address of a document
    row of the namespace, the last written first:
    each with its `id`, live `version`, `grounding`, `memory_type` and
    `source_resource_id`."""
    return await (ch or _default_client()).query_all(
        _CITING_ROWS_SQL,
        params={"org": org, "ns": namespace, "statuses": list(statuses), "lim": int(limit)},
    )


async def cited_evidence(
    org: str,
    namespace: str,
    rows: Sequence[Mapping[str, Any]],
    *,
    ch: _CHClient | None = None,
) -> dict[str, list[tuple[str, str]]]:
    """The documents of the namespace each row cites with a document hash, by id: each
    as (key, hash), in stored order. `rows` name a version each (`id`, `version`), as
    `citing_rows` lists them; a version the table no longer holds has no entry, and a
    stored value longer than `MAX_STORED_BYTES` holds no citation."""
    pairs = sorted({(str(r["id"]), int(r["version"])) for r in rows})
    if not pairs:
        return {}
    found = await query_all_sliced(
        ch or _default_client(),
        _CITED_EVIDENCE_SQL,
        {
            "org": org,
            "ns": namespace,
            "pairs": pairs,
            "max_bytes": MAX_STORED_BYTES,
            "lim": len(pairs),
        },
        "pairs",
    )
    return {
        str(r["id"]): list(zip(map(str, r["keys"]), map(str, r["hashes"]), strict=True))
        for r in found
    }


async def unpinned_ids(
    org: str,
    namespace: str,
    ids: Sequence[str],
    *,
    statuses: Sequence[str],
    ch: _CHClient | None = None,
) -> set[str]:
    """Those of `ids` that are live rows of the namespace, not pinned, with a status of
    `statuses`."""
    if not ids:
        return set()
    rows = await query_all_sliced(
        ch or _default_client(),
        f"SELECT toString(memory_id) AS id {_LIVE} AND pinned = 0 "
        "AND memory_id IN {ids:Array(UUID)} LIMIT {lim:UInt32}",
        {
            "org": org,
            "ns": namespace,
            "statuses": list(statuses),
            "ids": sorted(set(ids)),
            "lim": len(ids),
        },
        "ids",
    )
    return {str(r["id"]) for r in rows}


async def served_days(
    org: str,
    namespace: str,
    *,
    window_days: int,
    min_days: int,
    limit: int,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Up to `limit` of the namespace's memory ids served on at least `min_days` of the
    last `window_days` days, today among them, the id of the most days first: each with
    its `id` and `days`. Whatever the row is now: the caller keeps the live ones."""
    return await (ch or _default_client()).query_all(
        _SERVED_DAYS_SQL,
        params={
            "org": org,
            "ns": namespace,
            "since": _served_since(window_days),
            "min_days": int(min_days),
            "lim": int(limit),
        },
    )


def _served_since(window_days: int) -> date:
    """The date before the first of the last `window_days` days, today among them.
    `day` is the UTC date a served row is written with; the cutoff is bound in it too."""
    return naive_utc_now().date() - timedelta(days=window_days)


async def served_days_of(
    org: str,
    namespace: str,
    ids: Sequence[str],
    *,
    window_days: int,
    ch: _CHClient | None = None,
) -> dict[str, int]:
    """The days of the last `window_days`, today among them, each of `ids` was served
    on: an id served on none has no entry."""
    if not ids:
        return {}
    rows = await query_all_sliced(
        ch or _default_client(),
        _SERVED_DAYS_OF_SQL,
        {
            "org": org,
            "ns": namespace,
            "ids": sorted(set(ids)),
            "since": _served_since(window_days),
            "lim": len(ids),
        },
        "ids",
    )
    return {str(r["id"]): int(r["days"]) for r in rows}


async def usage_labelled(org: str, namespace: str, *, ch: _CHClient | None = None) -> bool:
    """Whether any memory of the namespace has a `used` label: false where no caller
    labels what it used."""
    row = await (ch or _default_client()).query_one(
        _USAGE_LABELLED_SQL, params={"org": org, "ns": namespace}
    )
    return row is not None


async def used_since(
    org: str,
    namespace: str,
    ids: Sequence[str],
    *,
    days: int,
    ch: _CHClient | None = None,
) -> dict[str, int]:
    """The `used` labels each of `ids` got in the last `days` days, retractions
    subtracted: an id with none left has no entry."""
    if not ids:
        return {}
    rows = await query_all_sliced(
        ch or _default_client(),
        _USED_SQL,
        {"org": org, "ns": namespace, "ids": sorted(set(ids)), "days": int(days), "lim": len(ids)},
        "ids",
    )
    return {str(r["id"]): int(r["used"]) for r in rows}


# ---- the scheduled pass ---------------------------------------------------------------

# A namespace a scheduled pass may read: active, of kind `memory`, with a mode that is
# set and not `off`.
_OPTED_IN = "active AND kind = 'memory' AND curator_mode NOT IN ('', 'off')"

_PASS_MODE_SQL = f"""
    SELECT toString(curator_mode) AS mode
    FROM loom.namespaces FINAL
    WHERE org = {{org:String}} AND namespace = {{ns:String}} AND {_OPTED_IN}
    LIMIT 1
"""


async def opted_in(
    *, limit: int, refused: Collection[str], ch: _CHClient | None = None
) -> list[dict[str, str]]:
    """Up to `limit` of the namespaces a scheduled pass may read, in every org, by org
    and name: each with its `org`, its `namespace` and the `mode` its registry row
    holds. It is the worker's selection, the one statement here that names no org. The
    `refused` orgs' namespaces wait and take no slot."""
    params: dict[str, Any] = {"lim": limit}
    left_out = org_registry.ch_refused_sql("org", refused, params)
    with pg_registry.skipping() as registry:  # an org owing a delivery waits for a later pass
        left_out += await registry.term(params)
        rows = await (ch or _default_client()).query_all(
            f"""
            SELECT org, namespace, toString(curator_mode) AS mode
            FROM loom.namespaces FINAL
            WHERE {_OPTED_IN}{left_out}
            ORDER BY org, namespace
            LIMIT {{lim:UInt32}}
            """,
            params=params,
        )
    return [{k: str(r[k]) for k in ("org", "namespace", "mode")} for r in rows]


async def pass_mode(org: str, namespace: str, *, ch: _CHClient | None = None) -> str:
    """The mode a scheduled pass may read (org, namespace) under: the word its registry
    row holds, or `off` for a namespace that set none, is not active or is not of kind
    `memory`."""
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        row = await (ch or _default_client()).query_one(
            _PASS_MODE_SQL, params={"org": org, "ns": namespace}
        )
    return str(row["mode"]) if row else MODE_OFF


# ---- the model step of an `assist` pass -----------------------------------------------

# What a model may be asked about: a pending proposal of the namespace's shared scope
# that is not marked high. The status is not in the sort key, so the statement names no
# value column: under FINAL it would be read for every row scanned. `created_at` holds
# whole seconds, so the version, the nanosecond of the row's last write, orders the
# proposals of one second, and the id those of one version.
_OPINION_ROWS = """
    SELECT toString(memory_id) AS id, memory_key, version, content_sha256
    FROM loom.memory FINAL
    WHERE org = {org:String} AND namespace = {ns:String}
      AND tombstoned_at IS NULL AND status = 'proposed'
      AND user_id = '-' AND session_id = '-'
      AND sensitivity != 'high'"""
_OPINION_ROWS_ORDER = """
    ORDER BY created_at DESC, version DESC, memory_id
    LIMIT {lim:UInt32}
"""
_OPINION_ROWS_SQL = _OPINION_ROWS + _OPINION_ROWS_ORDER
# The same rows among the ids named: an id of a row that is decided, marked high, filed
# under a user or a session, or of another namespace answers nothing.
_OPINION_ROWS_BY_ID_SQL = (
    _OPINION_ROWS + "\n      AND memory_id IN {ids:Array(UUID)}" + _OPINION_ROWS_ORDER
)

# The text of the rows named, as the startup context prints a value, cut in the
# statement so a long value is never read into the server. The rows are named by id and
# version and read without FINAL, as `_SHOWN_CHARS_SQL` reads them. The predicates of
# `_OPINION_ROWS_SQL` are repeated: a row named here that is marked high, redacted or
# outside the shared scope answers nothing.
_OPINION_TEXTS_SQL = """
    SELECT toString(memory_id) AS id,
           substringUTF8(
               if(JSONType(value) = 'String', JSONExtractString(value), value),
               1, {chars:UInt32}
           ) AS text
    FROM loom.memory
    WHERE org = {org:String} AND namespace = {ns:String}
      AND (memory_id, version) IN {pairs:Array(Tuple(UUID, UInt64))}
      AND user_id = '-' AND session_id = '-'
      AND sensitivity != 'high' AND redacted_at IS NULL
    LIMIT 1 BY memory_id, version
    LIMIT {lim:UInt32}
"""


# The pending proposals of the namespace among the ids named, whatever their mark and
# scope, each with both as a flag: a request for opinions says why it passes one over.
# No value column is named, as in `_OPINION_ROWS`.
_CHOSEN_ROWS_SQL = """
    SELECT toString(memory_id) AS id, memory_key, version, content_sha256,
           sensitivity = 'high' AS high,
           (user_id != '-' OR session_id != '-') AS scoped
    FROM loom.memory FINAL
    WHERE org = {org:String} AND namespace = {ns:String}
      AND memory_id IN {ids:Array(UUID)}
      AND tombstoned_at IS NULL AND status = 'proposed'
    LIMIT {lim:UInt32}
"""


async def chosen_rows(
    org: str, namespace: str, ids: Sequence[str], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The namespace's pending proposals among `ids`, each a UUID: each with its `id`,
    `memory_key`, live `version`, the stored `content_sha256` as text, whether it is
    marked `high` and whether it is `scoped`, filed under a user or a session. An id of
    a decided or deleted row, or of another namespace, answers nothing. No value is
    read."""
    if not ids:
        return []
    rows = await (ch or _default_client()).query_all(
        _CHOSEN_ROWS_SQL, params={"org": org, "ns": namespace, "ids": list(ids), "lim": len(ids)}
    )
    return [
        {
            "id": str(r["id"]),
            "memory_key": str(r["memory_key"]),
            "version": int(r["version"]),
            "content_sha256": hash_text(r["content_sha256"]),
            "high": bool(r["high"]),
            "scoped": bool(r["scoped"]),
        }
        for r in rows
    ]


async def opinion_rows(
    org: str,
    namespace: str,
    *,
    limit: int,
    ids: Sequence[str] | None = None,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Up to `limit` of the namespace's pending proposals a model may be asked about,
    the newest first and, of those created in one second, the last written first: each
    with its `id`, `memory_key`, live `version` and the stored `content_sha256` as text.
    With `ids`, only those among the ids named. No value is read."""
    params: dict[str, Any] = {"org": org, "ns": namespace, "lim": int(limit)}
    sql = _OPINION_ROWS_SQL
    if ids is not None:
        sql, params["ids"] = _OPINION_ROWS_BY_ID_SQL, list(ids)
    rows = await (ch or _default_client()).query_all(sql, params=params)
    return [
        {
            "id": str(r["id"]),
            "memory_key": str(r["memory_key"]),
            "version": int(r["version"]),
            "content_sha256": hash_text(r["content_sha256"]),
        }
        for r in rows
    ]


async def opinion_texts(
    org: str,
    namespace: str,
    rows: Sequence[Mapping[str, Any]],
    *,
    chars: int,
    ch: _CHClient | None = None,
) -> dict[str, str]:
    """The first `chars` characters of the value of each of `rows`, by id. `rows` name a
    version each (`id`, `version`), as `opinion_rows` lists them; a version the table no
    longer holds, or one no model may be sent, has no entry."""
    pairs = sorted({(str(r["id"]), int(r["version"])) for r in rows})
    if not pairs:
        return {}
    found = await query_all_sliced(
        ch or _default_client(),
        _OPINION_TEXTS_SQL,
        {"org": org, "ns": namespace, "pairs": pairs, "chars": int(chars), "lim": len(pairs)},
        "pairs",
    )
    return {str(r["id"]): str(r["text"]) for r in found}
