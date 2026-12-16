"""Views whose text depends on the storage mode.

Under the Postgres authority a compacted or undone turn's tombstone is a row of
`loom.conversation_states`, not a stamp on its `loom.conversations` rows, so the SQL
surface's conversation view reads both tables. The migrations define the ClickHouse-only
text; under Postgres the migration runner puts the variant here in its place after a file
that redefines the view and at the end of every run (`migrate.py`).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import TYPE_CHECKING

from server.core import ch_names

if TYPE_CHECKING:
    from clickhouse_connect.driver.client import Client


@dataclass(frozen=True)
class ModeView:
    select: str  # the Postgres-mode SELECT
    reads: tuple[str, ...]  # the loom tables it reads


# The SQL surface's scope: the namespaces the SQL user was granted, less restricted ones and
# the private ones. The same text as the migrations' views.
_SCOPE = """((org, namespace) IN (SELECT org, namespace FROM scope)
           OR org IN (SELECT org FROM scope WHERE namespace = '*')
           OR (SELECT count() FROM scope WHERE org = '*') > 0)
      AND (org, namespace) NOT IN (SELECT org, namespace FROM restricted)
      AND NOT match(namespace, '^(acl|crs)-[0-9a-f]{24}$')"""

# One row per message key, as the ClickHouse-only text gives. A key is left out when its
# rows carry the ClickHouse stamp or a state version tombstones it, and its user is the
# state row's when that names one (a saver). The merge join streams both sorted sides, so
# the view holds no hash table of the state rows. An outer filter on org, namespace or
# thread_id reaches both reads through the join keys.
_CONVERSATIONS = f"""WITH scope AS
(
    SELECT org, namespace FROM loom.sql_access FINAL
    WHERE user_name = currentUser() AND granted
),
restricted AS
(
    SELECT org, namespace FROM loom.namespaces FINAL WHERE classification = 'restricted'
    UNION ALL
    SELECT org, namespace FROM loom.code_repos FINAL WHERE classification = 'restricted'
)
SELECT
    c.org AS org, c.namespace AS namespace, c.agent AS agent,
    if(s.user_id NOT IN ('-', ''), s.user_id, c.user_id) AS user_id,
    c.thread_id AS thread_id, c.msg_id AS msg_id, c.role AS role, c.content AS content,
    c.tokens AS tokens, c.run_id AS run_id, c.ts AS ts
FROM
(
    SELECT
        org, namespace, thread_id, agent, msg_id,
        argMax(r.user_id, r.ts) AS user_id,
        argMax(r.role, r.ts) AS role,
        argMax(r.content, r.ts) AS content,
        max(r.tokens) AS tokens,
        argMax(r.run_id, r.ts) AS run_id,
        max(r.ts) AS ts
    FROM loom.conversations AS r
    WHERE {_SCOPE}
    GROUP BY org, namespace, thread_id, agent, msg_id
    HAVING countIf(r.tombstoned_at IS NOT NULL) = 0
) AS c
ANY LEFT JOIN
(
    SELECT
        org, namespace, thread_id, agent, msg_id,
        argMax(p.user_id, p.version) AS user_id,
        countIf(p.tombstoned_at IS NOT NULL) > 0 AS gone
    FROM loom.conversation_states AS p
    WHERE {_SCOPE}
    GROUP BY org, namespace, thread_id, agent, msg_id
) AS s ON c.org = s.org AND c.namespace = s.namespace AND c.thread_id = s.thread_id
    AND c.agent = s.agent AND c.msg_id = s.msg_id
WHERE NOT s.gone
SETTINGS join_algorithm = 'full_sorting_merge', join_use_nulls = 0"""

MODE_VIEWS: dict[str, ModeView] = {
    "sql_v1_conversations": ModeView(
        select=_CONVERSATIONS,
        reads=("conversations", "conversation_states", "sql_access", "namespaces", "code_repos"),
    ),
}

# How many of the tables the variant reads exist, and whether the stored view is the
# variant. Both texts go through the same server's formatter, so layout does not count.
_CHECK = """SELECT
    (SELECT count() FROM system.tables
     WHERE database = {db:String} AND name IN {reads:Array(String)}),
    (SELECT countIf(as_select = formatQuerySingleLine({select:String})) FROM system.tables
     WHERE database = {db:String} AND name = {name:String})"""


def redefined(sql: str) -> list[str]:
    """The MODE_VIEWS views a migration file's statements create or replace."""
    return [
        name
        for name in MODE_VIEWS
        if re.search(
            rf"\bCREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?loom\.{name}\b",
            sql,
            re.I,
        )
    ]


def stale(ch: Client) -> list[str]:
    """The MODE_VIEWS views not holding their variant whose tables all exist."""
    out = []
    for name, view in MODE_VIEWS.items():
        params = {
            "db": ch_names.database(),
            "reads": list(view.reads),
            "select": ch_names.qualify(view.select),
            "name": name,
        }
        present, same = ch.query(_CHECK, parameters=params).result_rows[0]
        if present == len(view.reads) and not same:
            out.append(name)
    return out


def statement(name: str) -> str:
    return (
        f"CREATE OR REPLACE VIEW loom.{name}\n"
        f"DEFINER = CURRENT_USER SQL SECURITY DEFINER\n"
        f"AS\n{MODE_VIEWS[name].select}"
    )
