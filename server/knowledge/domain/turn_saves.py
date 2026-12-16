"""Whether a conversation turn is saved and whose it is: the predicates every reader of a
turn's saved state or user shares.

ClickHouse-only, a save rewrites the turn's rows: `is_saved`, `saved_at`, and `user_id` to
the saver. Under the Postgres authority the rows keep what their writer wrote, and the
saved state is a Postgres head published to `loom.conversation_states`. A turn is saved
when its key's latest version there is saved, and its user is that version's `user_id`
when it names one, else the row's own (docs/architecture/storage-layout.md, "Conversation
state").

Each builder takes the mode as `heads` (`pg.enabled()`, which the caller reads) and,
without it, returns the ClickHouse-only text. `bound` is the projection's WHERE: it binds
the org and holds the read to the keys or threads the statement reads, or, for a
namespace-wide read, to a user's claims or a namespace's saves (`claimed_bound`,
`saved_bound`), which the projection's skip indexes find.
"""

from __future__ import annotations

from server.knowledge.domain.turn_liveness import KEY, STATES

_KEY_LIST = ", ".join(KEY)


def _key(alias: str) -> str:
    p = f"{alias}." if alias else ""
    return ", ".join(p + column for column in KEY)


def _latest(bound: str, having: str) -> str:
    """The keys within `bound` whose latest version passes `having`."""
    return f"SELECT {_KEY_LIST} FROM {STATES} WHERE {bound} GROUP BY {_KEY_LIST} HAVING {having}"


def saved_sql(bound: str, *, heads: bool, alias: str = "") -> str:
    """The saved rows: the row's flag ClickHouse-only, and under the Postgres authority a
    key whose latest version within `bound` is saved."""
    p = f"{alias}." if alias else ""
    if not heads:
        return f"{p}is_saved"
    return f"({_key(alias)}) IN ({_latest(bound, 'argMax(is_saved, version)')})"


def user_is_sql(param: str, bound: str, *, heads: bool, alias: str = "") -> str:
    """The rows of the user `param` (a placeholder such as '{uid:String}'): the row's
    `user_id` ClickHouse-only, and under the Postgres authority also a key whose latest
    version within `bound` names the user. A row of another user is never claimed (a save
    checks the rows' owners first), so the row's own user needs no second test."""
    p = f"{alias}." if alias else ""
    own = f"{p}user_id = {param}"
    if not heads:
        return own
    claimed = _latest(bound, f"argMax(user_id, version) = {param}")
    return f"({own} OR ({_key(alias)}) IN ({claimed}))"


def saved_by_sql(param: str, bound: str, *, alias: str = "") -> str:
    """Under the Postgres authority, the rows whose key's latest version within `bound` is
    saved by the user `param`."""
    saved = _latest(bound, f"argMax(is_saved, version) AND argMax(user_id, version) = {param}")
    return f"({_key(alias)}) IN ({saved})"


def claimed_bound(scope: str, param: str) -> str:
    """A namespace-wide `bound` held to the keys the user `param` has a version of within
    `scope` (a WHERE over the projection's org and namespace), found by the projection's
    bloom filter on `user_id`; `user_is_sql` then confirms each on its latest version."""
    keys = f"SELECT {_KEY_LIST} FROM {STATES} WHERE {scope} AND user_id = {param}"
    return f"{scope} AND ({_KEY_LIST}) IN ({keys})"


def saved_bound(scope: str) -> str:
    """A namespace-wide `bound` held to the keys with a saved version within `scope`, found
    by the projection's minmax index on `is_saved`; `saved_sql` then confirms each on its
    latest version."""
    keys = f"SELECT {_KEY_LIST} FROM {STATES} WHERE {scope} AND is_saved"
    return f"{scope} AND ({_KEY_LIST}) IN ({keys})"


# `state_join`'s columns: the key's latest saver ('' with no version), whether that version
# is saved, and its `saved_at`.
SAVER = "state_user"
SAVED = "state_saved"
SAVED_AT = "state_saved_at"


def state_join(bound: str) -> str:
    """Under the Postgres authority, an ANY LEFT JOIN that gives each row of the
    loom.conversations read its key's latest version within `bound`: `SAVER`, `SAVED` and
    `SAVED_AT`, under the name `states` (no match reads '', false and NULL). It joins on
    the key with USING, so an unqualified key column reads the row's."""
    return (
        f" ANY LEFT JOIN (SELECT {_KEY_LIST}, argMax(user_id, version) AS {SAVER},"
        f" argMax(is_saved, version) AS {SAVED}, argMax(saved_at, version) AS {SAVED_AT}"
        f" FROM {STATES} WHERE {bound} GROUP BY {_KEY_LIST}) AS states USING ({_KEY_LIST})"
    )


def user_column(alias: str = "") -> str:
    """The message's user of a row read through `state_join`: the saver its key's latest
    version names, else the row's own `user_id` (of the table `alias`)."""
    p = f"{alias}." if alias else ""
    return f"if(states.{SAVER} NOT IN ('-', ''), states.{SAVER}, {p}user_id)"
