"""Which rows of loom.conversations are live turns, in both modes.

ClickHouse-only, a removed turn's rows carry a `tombstoned_at` stamp. Under the Postgres
authority a compaction or an undo commits a head instead, published to
`loom.conversation_states`: a turn is live when its rows carry no stamp and the projection
holds no tombstone version of its key (docs/architecture/storage-layout.md, "Conversation
state"). A tombstone version is terminal, so no read of the projection needs FINAL.

Each builder takes the mode as `heads` and, without it, returns the ClickHouse-only text.
`bound` is the projection's WHERE without its tombstone test, held to the keys, threads or
batch the statement reads.
"""

from __future__ import annotations

STATES = "loom.conversation_states"
# A message's key, in the projection's sort order.
KEY = ("org", "namespace", "thread_id", "agent", "msg_id")
_KEY_LIST = ", ".join(KEY)
# Rows of a key the projection tombstoned read 1 in this column of `gone_join`.
GONE = "gone"
# `gone_join`'s statements spill the tombstoned keys to disk past this many bytes instead of
# holding them in memory: the bound the session statistics rebuild groups under.
GONE_JOIN_SETTINGS = {"join_algorithm": "grace_hash", "max_bytes_in_join": 268435456}


def _tombstoned_keys(bound: str) -> str:
    return f"SELECT {_KEY_LIST} FROM {STATES} WHERE {bound} AND tombstoned_at IS NOT NULL"


def stamp_sql(alias: str = "") -> str:
    """The rows with no stamp: the whole test ClickHouse-only, and under the Postgres
    authority the first cut of a statement whose candidates are then checked by key
    against the projection, or of one that reads no projection by design."""
    p = f"{alias}." if alias else ""
    return f"{p}tombstoned_at IS NULL"


def live_sql(bound: str, *, heads: bool) -> str:
    """The live rows: no stamp and, under the Postgres authority, no tombstone version of
    the key in the projection within `bound`."""
    if not heads:
        return stamp_sql()
    return f"{stamp_sql()} AND ({_KEY_LIST}) NOT IN ({_tombstoned_keys(bound)})"


def tombstoned_sql(bound: str, *, heads: bool) -> str:
    """The removed rows, `live_sql`'s complement: a stamp or, under the Postgres
    authority, a tombstone version of the key in the projection within `bound`."""
    stamp = "tombstoned_at IS NOT NULL"
    if not heads:
        return stamp
    return f"({stamp} OR ({_KEY_LIST}) IN ({_tombstoned_keys(bound)}))"


def removed_at_sql(bound: str, *, heads: bool) -> str:
    """When the rows a statement aggregates were removed, NULL while live: their latest
    stamp or, under the Postgres authority when they carry none, the projection's
    tombstone of their key within `bound`."""
    if not heads:
        return "max(tombstoned_at)"
    return (
        "coalesce(max(tombstoned_at), (SELECT max(tombstoned_at) FROM "
        f"{STATES} WHERE {bound} AND tombstoned_at IS NOT NULL))"
    )


def gone_join(bound: str) -> str:
    """Under the Postgres authority, a LEFT JOIN that gives each row of loom.conversations
    `gone` = 1 and the tombstone's time `gone_at` when the projection tombstoned its key
    within `bound`, else 0 and NULL: the form of a statement that reads every live turn
    of a namespace, where the keys would not fit an IN set. The statement sends
    `GONE_JOIN_SETTINGS`, and its unqualified key columns read the left side's."""
    return (
        f" LEFT JOIN (SELECT {_KEY_LIST}, 1 AS {GONE}, max(tombstoned_at) AS gone_at"
        f" FROM {STATES} WHERE {bound} AND tombstoned_at IS NOT NULL GROUP BY {_KEY_LIST})"
        f" AS gone_keys USING ({_KEY_LIST})"
    )


def joined_live_sql() -> str:
    """The live rows of a statement that reads through `gone_join`."""
    return f"{stamp_sql()} AND {GONE} = 0"


def joined_tombstoned_column() -> str:
    """The `tombstoned_at` column of a row read through `gone_join`: when it was removed,
    NULL while live."""
    return "coalesce(tombstoned_at, gone_at) AS tombstoned_at"
