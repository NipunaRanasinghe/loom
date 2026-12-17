"""The version reads of the upstream rule (`server.memory.domain.upstream`).

`ladder_versions` reads, for a list of keys, every identity's newest versions with the
columns the rule reads and no value: the identities holding each key from
`loom.memory_versions`' `by_key` projection, then their versions by full sort-key prefix,
as `past_time.ladder` does. The value of a version is read only where two hashes differ
(`past_time.version_rows`), and the kind state of a version only by `version_states`,
for a read that asks who refuted a row or set it aside: a column over `tags` on the
ladder would be read for every row. Under the Postgres authority `pg_head_versions` reads the
heads the history must hold for the read to be caught up. The worklist narrows the
upstream keys it evaluates to those whose rows changed after the first edge into them
(`changed_upstreams`). `keys_of_ids` finds the key a row named by id is stored at: where
a moved row went.

`decision_changes_since` and `decision_lapses_since` read a namespace's decision keys
whose rows or records took a version, or whose live rows lapsed, since a cursor: a check
costs the namespace's change rate, whatever number of its keys a caller watches.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from server.core import pg
from server.core.background import gather_or_cancel
from server.core.ch_params import chunks_multi, rendered_width
from server.core.datetimes import as_aware_utc, to_naive_utc_second
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.identity.domain.read_scope import ReadFilters, scope_and
from server.memory.domain import code_change
from server.memory.domain.decision_schema import SCHEMA_NAME
from server.memory.domain.delete_marks import AMEND_TRACE, MOVE_MARK, moved_from
from server.memory.domain.memory_types import KIND_TYPES
from server.memory.domain.record_kinds import state_sql
from server.memory.domain.temporal_sql import served_status_sql
from server.memory.domain.upstream import (
    NO_UNTIL,
    ChangeCursor,
    DecisionChanges,
    DecisionLapses,
    LapseCursor,
    Version,
    merge_change_reads,
)
from server.memory.store import pg_memory
from server.memory.store.past_time import LADDER_VERSIONS, KeyId
from server.memory.store.rows import version_time

_SCOPE = "/*scope*/"

# The identities that hold each of `keys`, from the `by_key` projection: what both reads
# below take their versions by.
_HOLDERS = """(agent, user_id, session_id, memory_key) IN (
              SELECT agent, user_id, session_id, memory_key
              FROM loom.memory_versions
              WHERE org = {org:String} AND namespace = {ns:String}
                AND memory_key IN {keys:Array(String)}/*scope*/
          )/*scope*/"""

# `past_time._LADDER_SQL` with the columns the rule reads. The move marker is cut out of
# the trace here, so no trace leaves the server; a `memory.amend` correction is flagged.
_LADDER_VERSIONS_SQL = (
    """
        SELECT agent, user_id, session_id, memory_key, toString(memory_id) AS memory_id,
               version, toString(status) AS status,
               toStringCutToZero(content_sha256) AS sha256, actor, memory_type,
               tombstoned_at, invalid_at, expires_at, valid_to, on_expire, superseded_by,
               duplicate_of, verified_by, verified_at, verified_sha256, redacted_at,
               redaction_reason, pinned, lock_mode, lock_until,
               startsWith(source_trace, {amend:String}) AS correction,
               if(position(source_trace, {marker:String}) > 0,
                  substring(source_trace,
                            position(source_trace, {marker:String}) + length({marker:String})),
                  '') AS moved
        FROM loom.memory_versions FINAL
        PREWHERE org = {org:String} AND namespace = {ns:String}
          AND """
    + _HOLDERS
    + """
        ORDER BY memory_key, version DESC
        LIMIT {per:UInt32} BY agent, user_id, session_id, memory_key
        """
)


def _version(r: dict[str, Any]) -> Version:
    sha = str(r["sha256"])
    return Version(
        memory_key=str(r["memory_key"]),
        memory_id=str(r["memory_id"]),
        agent=str(r["agent"]),
        user_id=str(r["user_id"]),
        session_id=str(r["session_id"]),
        version=int(r["version"]),
        stamped_at=as_aware_utc(version_time(int(r["version"]))),
        status=str(r["status"]),
        content_sha256=sha,
        actor=str(r["actor"] or ""),
        memory_type=str(r["memory_type"] or ""),
        tombstoned_at=as_aware_utc(r["tombstoned_at"]),
        invalid_at=as_aware_utc(r["invalid_at"]),
        expires_at=as_aware_utc(r["expires_at"]),
        valid_to=as_aware_utc(r["valid_to"]),
        on_expire=str(r["on_expire"] or ""),
        superseded_by=str(r["superseded_by"] or ""),
        duplicate_of=str(r["duplicate_of"] or ""),
        verified_by=str(r["verified_by"] or ""),
        verified_at=as_aware_utc(r["verified_at"]),
        verified_sha256=str(r["verified_sha256"] or ""),
        redacted_at=as_aware_utc(r["redacted_at"]),
        redaction_reason=str(r["redaction_reason"] or ""),
        moved_from=moved_from(MOVE_MARK + r["moved"]) if r["moved"] else None,
        correction=bool(r["correction"]),
        held=code_change.held(r | {"sha": sha}),
        pinned=bool(r["pinned"]),
    )


async def ladder_versions(
    org: str,
    namespace: str,
    keys: Sequence[str],
    *,
    scope: ReadFilters,
    ch: _CHClient | None = None,
) -> tuple[dict[str, list[Version]], set[KeyId]]:
    """The versions of each of `keys` inside `scope`, every identity's newest
    `LADDER_VERSIONS`, with no value; and the identities whose list of a key was cut,
    so a version older than its oldest listed one may be held. A key the history holds
    no version of maps to an empty list."""
    out: dict[str, list[Version]] = {k: [] for k in keys}
    if not keys:
        return out, set()
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "keys": sorted(set(keys)),
        "per": LADDER_VERSIONS + 1,
        "amend": AMEND_TRACE,
        "marker": MOVE_MARK,
    }
    sql = _LADDER_VERSIONS_SQL.replace(_SCOPE, scope_and(scope, params))
    listed: dict[KeyId, int] = {}
    cut: set[KeyId] = set()
    for r in await query_all_sliced(ch or _default_client(), sql, params, "keys"):
        key_id: KeyId = (str(r["agent"]), str(r["user_id"]), str(r["session_id"]), r["memory_key"])
        if listed.get(key_id, 0) >= LADDER_VERSIONS:
            cut.add(key_id)
            continue
        listed[key_id] = listed.get(key_id, 0) + 1
        out.setdefault(key_id[3], []).append(_version(r))
    return out, cut


# The kind state of each kind version of `keys` inside the scope, through the same holders
# and per-identity bound as the ladder: what `Version.state` holds.
_VERSION_STATES_SQL = (
    f"""
        SELECT toString(memory_id) AS memory_id, version, {state_sql()} AS kind_state
        FROM loom.memory_versions FINAL
        PREWHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND memory_type IN {{kinds:Array(String)}}
          AND """
    + _HOLDERS
    + """
        ORDER BY memory_key, version DESC
        LIMIT {per:UInt32} BY agent, user_id, session_id, memory_key
        """
)


async def version_states(
    org: str,
    namespace: str,
    keys: Sequence[str],
    *,
    scope: ReadFilters,
    ch: _CHClient | None = None,
) -> dict[tuple[str, int], str]:
    """The kind state (`record_kinds.state_value`) of each version of `keys` inside
    `scope` that holds one, by (memory_id, version), every identity's newest
    `LADDER_VERSIONS` kind versions read."""
    if not keys:
        return {}
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "keys": sorted(set(keys)),
        "kinds": sorted(KIND_TYPES),
        "per": LADDER_VERSIONS,
    }
    sql = _VERSION_STATES_SQL.replace(_SCOPE, scope_and(scope, params))
    rows = await query_all_sliced(ch or _default_client(), sql, params, "keys")
    return {
        (str(r["memory_id"]), int(r["version"])): str(r["kind_state"])
        for r in rows
        if r["kind_state"]
    }


async def pg_head_versions(
    org: str, namespace: str, keys: Sequence[str], *, scope: ReadFilters
) -> dict[KeyId, tuple[str, int]]:
    """Under the Postgres authority, the `(memory_id, version)` of each head at `keys`
    inside `scope`, by identity and key; empty under ClickHouse."""
    if not pg.enabled():
        return {}
    rows = await pg_memory.head_versions_at_keys(org, namespace, keys, scope=scope)
    return {
        (str(r["agent"]), str(r["user_id"]), str(r["session_id"]), str(r["memory_key"])): (
            str(r["memory_id"]),
            int(r["version"]),
        )
        for r in rows
    }


# The keys whose rows changed state (hash, status, deleted, or when the row stops being
# served) after the key's `since`, or whose expiry or stated end passed since then; each
# with its newest such time, newest first. A version whose state equals the one before it
# (a touch, a tag edit, a verification) changes no claim, so it neither lists a key nor
# moves it up. A new expiry or stated end is a new state: a row re-set after its expiry
# passed is served again under the same id and hash. A tuple holding a NULL compares as
# NULL, so the two times are read as 0 when unset. `{keys}` and `{sinces}` are parallel
# arrays.
_CHANGED_SQL = (
    """
        SELECT memory_key, max(ev) AS newest
        FROM (
            SELECT memory_key, ev, since, expires_at, valid_to, on_expire,
                   state, lagInFrame(state) OVER w AS before, row_number() OVER w AS n
            FROM (
                SELECT memory_key, memory_id, version, expires_at, valid_to, on_expire,
                       transform(memory_key, {keys:Array(String)}, {sinces:Array(DateTime)},
                                 toDateTime(0)) AS since,
                       greatest(fromUnixTimestamp64Nano(toInt64(version)),
                                ifNull(invalid_at, toDateTime(0)),
                                ifNull(tombstoned_at, toDateTime(0)),
                                ifNull(redacted_at, toDateTime(0))) AS ev,
                       tuple(toStringCutToZero(content_sha256), toString(status),
                             isNull(tombstoned_at), ifNull(expires_at, toDateTime(0)),
                             ifNull(valid_to, toDateTime(0)), on_expire) AS state
                FROM loom.memory_versions FINAL
                PREWHERE org = {org:String} AND namespace = {ns:String}
                  AND """
    + _HOLDERS
    + """
                ORDER BY memory_key, version DESC
                LIMIT {per:UInt32} BY agent, user_id, session_id, memory_key
            )
            WINDOW w AS (PARTITION BY memory_key, memory_id ORDER BY version
                         ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
        )
        WHERE (ev > since AND (n = 1 OR state != before))
           OR (on_expire != 'demote' AND expires_at > since AND expires_at <= now())
           OR (valid_to > since AND valid_to <= now())
        GROUP BY memory_key
        ORDER BY newest DESC, memory_key
        LIMIT {limit:UInt32}
        """
)


async def changed_upstreams(
    org: str,
    namespace: str,
    since: Mapping[str, datetime],
    *,
    scope: ReadFilters,
    limit: int,
    ch: _CHClient | None = None,
) -> list[tuple[str, datetime]]:
    """The keys of `since` whose rows inside `scope` changed state after the key's time,
    or whose expiry or stated end passed since then, each with its newest such time:
    newest first, then by key, at most `limit`. Every key whose claim can differ from
    its claim at that time is listed, unless `limit` cuts it."""
    pairs = sorted(since.items())
    if not pairs:
        return []
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "per": LADDER_VERSIONS + 1,
        "limit": int(limit),
    }
    sql = _CHANGED_SQL.replace(_SCOPE, scope_and(scope, params))
    found: list[tuple[str, datetime]] = []
    for part in chunks_multi(pairs, widths=lambda p: (rendered_width(p[0]), rendered_width(p[1]))):
        rows = await (ch or _default_client()).query_all(
            sql, params | {"keys": [k for k, _ in part], "sinces": [t for _, t in part]}
        )
        found += [(str(r["memory_key"]), as_aware_utc(r["newest"])) for r in rows]
    found.sort(key=lambda kt: (-kt[1].timestamp(), kt[0]))
    return found[:limit]


# The key each of a list of row ids is stored at: `memory_id` has a bloom filter index.
_ID_KEYS_SQL = """
        SELECT DISTINCT toString(memory_id) AS id, memory_key
        FROM loom.memory
        WHERE org = {org:String} AND namespace = {ns:String}
          AND memory_id IN {ids:Array(UUID)}/*scope*/
        """


async def keys_of_ids(
    org: str,
    namespace: str,
    ids: Sequence[str],
    *,
    scope: ReadFilters,
    ch: _CHClient | None = None,
) -> dict[str, str]:
    """The key each of `ids` is stored at inside `scope`, deleted rows included; an id no
    row in scope holds is absent."""
    wanted = sorted({str(UUID(i)) for i in ids})
    if not wanted:
        return {}
    params: dict[str, Any] = {"org": org, "ns": namespace, "ids": wanted}
    sql = _ID_KEYS_SQL.replace(_SCOPE, scope_and(scope, params))
    rows = await query_all_sliced(ch or _default_client(), sql, params, "ids")
    return {str(r["id"]): str(r["memory_key"]) for r in rows}


# The decision keys of a namespace whose newest row version in [{since}, {until}) comes
# after the cursor ({since}, {after}) in (version, key) order. PREWHERE reads the `version`
# column of the namespace's history (the sort-key prefix narrows to the namespace;
# `created_at`, the partition key, is kept across updates, so no partition is pruned) and
# `memory_key` only in the granules holding a version in the window. No FINAL: a version
# read twice names the same key. Oldest first with the key as tiebreak, so a read cut by
# the limit resumes after its last (version, key).
_DECISION_ROW_CHANGES_SQL = """
        SELECT memory_key, max(version) AS newest
        FROM loom.memory_versions
        PREWHERE org = {org:String} AND namespace = {ns:String}
          AND version >= {since:UInt64} AND version < {until:UInt64}
        WHERE startsWith(memory_key, {prefix:String})
        GROUP BY memory_key
        HAVING (newest, memory_key) > ({since:UInt64}, {after:String})
        ORDER BY newest ASC, memory_key ASC
        LIMIT {limit:UInt32}
        """

# The same over the record plane (decision.record and decision.outcome write a record
# version): the sort-key prefix (org, namespace, schema_name) holds decision records only.
_DECISION_RECORD_CHANGES_SQL = """
        SELECT memory_key, max(version) AS newest
        FROM loom.memory_record_versions
        PREWHERE org = {org:String} AND namespace = {ns:String} AND schema_name = {schema:String}
          AND version >= {since:UInt64} AND version < {until:UInt64}
        GROUP BY memory_key
        HAVING (newest, memory_key) > ({since:UInt64}, {after:String})
        ORDER BY newest ASC, memory_key ASC
        LIMIT {limit:UInt32}
        """

# A row standing as the upstream rule reads one (`upstream.standing`): a duplicate is not,
# so its lapse changes no key's state.
_LIVE_ROW = f"tombstoned_at IS NULL AND {served_status_sql()}"

# An expiry that demotes the row keeps it served (`upstream._ends`), so it is no lapse.
_LAPSING_EXPIRY = "if(on_expire != 'demote', expires_at, NULL)"

# The decision keys of a namespace whose live rows lapse (expiry, stated end or
# invalidation) after the cursor ({at}, {after}) and before {until}: each key once, at its
# first such lapse, oldest first with the key as tiebreak, so a read cut by the limit
# resumes after its last (lapse, key). PREWHERE reads the namespace's decision granules
# (`memory_type`, which the `type_skip` index prunes) and the three lapse columns;
# `memory_key` and the state columns, `on_expire` among them, only in the granules holding
# a lapse in the window. No FINAL: an older version's lapse names a key whose state then
# reads unchanged. Nothing writes a row when `valid_to` or `invalid_at` passes (the expiry
# worker acts on `expires_at` only), so this read, not the version history, finds those
# lapses.
_DECISION_LAPSES_SQL = f"""
        SELECT memory_key, min(t) AS first
        FROM (
            SELECT memory_key, arrayJoin([{_LAPSING_EXPIRY}, valid_to, invalid_at]) AS t
            FROM loom.memory
            PREWHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND memory_type = {{schema:String}}
              AND ((expires_at >= {{at:DateTime}} AND expires_at < {{until:DateTime}})
                   OR (valid_to >= {{at:DateTime}} AND valid_to < {{until:DateTime}})
                   OR (invalid_at >= {{at:DateTime}} AND invalid_at < {{until:DateTime}}))
            WHERE {_LIVE_ROW})
        WHERE (t > {{at:DateTime}} OR (t = {{at:DateTime}} AND memory_key > {{after:String}}))
          AND t < {{until:DateTime}}
        GROUP BY memory_key
        ORDER BY first ASC, memory_key ASC
        LIMIT {{limit:UInt32}}
        """

# The earliest lapse at or after {until} among the namespace's live decision rows (no
# FINAL, as above: an older version's lapse makes a caller look once for nothing). Each
# column is NULL when no row has one.
_DECISION_LAPSE_AHEAD_SQL = f"""
        SELECT minIf({_LAPSING_EXPIRY}, expires_at >= {{until:DateTime}}) AS e,
               minIf(valid_to, valid_to >= {{until:DateTime}}) AS v,
               minIf(invalid_at, invalid_at >= {{until:DateTime}}) AS i
        FROM loom.memory
        PREWHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND memory_type = {{schema:String}}
        WHERE {_LIVE_ROW}
        """


async def decision_changes_since(
    org: str,
    namespace: str,
    cursor: ChangeCursor,
    *,
    limit: int,
    until: int = NO_UNTIL,
    ch: _CHClient | None = None,
) -> DecisionChanges:
    """The decision keys whose rows or records took a version after `cursor` and below
    `until`, each with its newest such version, oldest first, at most `limit`. The two
    statements run concurrently, each with `limit`, and `merge_change_reads` joins them: a
    statement is cut when it answers `limit` rows, and the answer's `frontier` is where the
    next read starts. `limit` 0 reads nothing and answers the cursor as `frontier`."""
    if limit <= 0:
        return DecisionChanges([], cursor)
    ch = ch or _default_client()
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "since": cursor.version,
        "after": cursor.key,
        "until": until,
        "limit": limit,
    }
    reads = await gather_or_cancel(
        ch.query_all(_DECISION_ROW_CHANGES_SQL, params | {"prefix": f"{SCHEMA_NAME}:"}),
        ch.query_all(_DECISION_RECORD_CHANGES_SQL, params | {"schema": SCHEMA_NAME}),
    )
    return merge_change_reads(
        [
            ([(str(r["memory_key"]), int(r["newest"])) for r in rows], len(rows) >= limit)
            for rows in reads
        ],
        limit=limit,
    )


async def decision_lapses_since(
    org: str,
    namespace: str,
    cursor: LapseCursor,
    *,
    until: datetime,
    limit: int,
    ch: _CHClient | None = None,
) -> DecisionLapses:
    """The decision keys whose live rows lapse after `cursor` and before `until`, each at
    its first such lapse, oldest first, at most `limit`; cut when it answers `limit` rows
    (`frontier` its last (lapse, key)). Uncut, `ahead` is the earliest lapse at or after
    `until`, read concurrently. Times are naive UTC to the second; `limit` 0 reads nothing
    and answers the cursor as `frontier`."""
    if limit <= 0:
        return DecisionLapses([], cursor, None)
    ch = ch or _default_client()
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "schema": SCHEMA_NAME,
        "at": to_naive_utc_second(cursor.at),
        "after": cursor.key,
        "until": to_naive_utc_second(until),
        "limit": limit,
    }
    rows, ahead = await gather_or_cancel(
        ch.query_all(_DECISION_LAPSES_SQL, params),
        ch.query_all(_DECISION_LAPSE_AHEAD_SQL, params),
    )
    keys = [(str(r["memory_key"]), r["first"]) for r in rows]
    if len(rows) >= limit:
        last_key, last_at = keys[-1]
        return DecisionLapses(keys, LapseCursor(last_at, last_key), None)
    nexts = [t for r in ahead for t in (r["e"], r["v"], r["i"]) if t is not None]
    return DecisionLapses(keys, None, min(nexts, default=None))
