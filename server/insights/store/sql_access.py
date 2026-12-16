"""Every ClickHouse statement of `loom sql-access` and of `insights.sql_access`:
the scope rows in `loom.sql_access` and the SQL users of the surface
(server.insights.domain.sql_surface)."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from server.core import pg, pg_code_repos, pg_mirrors, pg_registry
from server.core.ch import sequential_reads, uncaptured
from server.core.ch_names import database, quote
from server.core.repo_base import _CHClient, _default_client
from server.insights.domain import analysis as boundary
from server.insights.domain import sql_surface as surface

UserKind = Literal["", "surface", "other"]


def target_database() -> str:
    return quote(database())


async def held(
    user: str, *, ch: _CHClient | None = None
) -> tuple[set[tuple[str, str]], datetime | None]:
    """The (org, namespace) pairs `user` reads now, and the newest version any
    of its rows carries (None for none), read past every replica's lag so a
    rescope right after a grant sees it."""
    ch = ch or _default_client()
    with sequential_reads():
        rows = await ch.query_all(
            "SELECT org, namespace, granted, updated_at FROM loom.sql_access FINAL "
            "WHERE user_name = {u:String}",
            params={"u": user},
        )
    pairs = {(str(r["org"]), str(r["namespace"])) for r in rows if r["granted"]}
    return pairs, max((r["updated_at"] for r in rows), default=None)


async def grants(*, ch: _CHClient | None = None) -> list[dict[str, Any]]:
    """Every granted scope row, by user."""
    ch = ch or _default_client()
    return await ch.query_all(
        "SELECT user_name, org, namespace, updated_at FROM loom.sql_access FINAL "
        "WHERE granted ORDER BY user_name, org, namespace"
    )


async def covering(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The SQL users a granted scope row lets read `namespace` of `org`, by
    name, each once: `scope` is the widest of its covering rows (the row names
    the namespace, every namespace of the org, or the whole deployment) and
    `at` when that row was written. A row whose org is `*` covers it whatever
    namespace the row names, as the views admit it. One user more than an
    answer lists, so the caller can say the list stops. No other namespace of
    a user is read."""
    ch = ch or _default_client()
    return await ch.query_all(
        "SELECT user_name, multiIf(max(org = '*'), 'deployment', "
        "max(namespace = '*'), 'organization', 'namespace') AS scope, "
        "argMax(updated_at, (org = '*', namespace = '*')) AS at "
        "FROM loom.sql_access FINAL "
        "WHERE granted AND (org = '*' OR (org = {org:String} AND namespace IN ({ns:String}, '*'))) "
        "GROUP BY user_name ORDER BY user_name LIMIT {n:UInt32}",
        params={"org": org, "ns": namespace, "n": surface.LISTED_USERS + 1},
    )


_RESTRICTED_NAMESPACES = (
    "SELECT org, namespace FROM loom.namespaces FINAL "
    "WHERE classification = 'restricted' AND {org:String} IN ('*', org)"
)
_RESTRICTED_REPOS = (
    "SELECT org, namespace FROM loom.code_repos FINAL "
    "WHERE classification = 'restricted' AND {org:String} IN ('*', org)"
)


async def restricted(org: str, *, ch: _CHClient | None = None) -> set[tuple[str, str]]:
    """The namespaces of `org` (every org for ALL) the directory or the code
    registry classifies restricted; the views leave out the same. Under the Postgres
    authority the code registry's are read from its head, those its mirror is still owed
    included."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org}
    if not pg.enabled():
        sql = f"{_RESTRICTED_NAMESPACES} UNION ALL {_RESTRICTED_REPOS}"
        rows = await ch.query_all(sql, params=params)
        return {(str(r["org"]), str(r["namespace"])) for r in rows}
    found = await pg_code_repos.restricted(org)
    if org != surface.ALL:
        with pg_mirrors.reading(pg_mirrors.orgs([org])):
            rows = await ch.query_all(_RESTRICTED_NAMESPACES, params=params)
    else:
        # Every org: an org owing a registry delivery has its restricted names from the head.
        columns = ("org", "namespace", "classification")
        with pg_registry.patching(columns, "classification = 'restricted'") as registry:
            source = await registry.source(params)
            sql = _RESTRICTED_NAMESPACES.replace("loom.namespaces FINAL", source)
            rows = await ch.query_all(sql, params=params)
    return found | {(str(r["org"]), str(r["namespace"])) for r in rows}


async def write_rows(rows: list[dict[str, object]], *, ch: _CHClient | None = None) -> None:
    ch = ch or _default_client()
    await ch.insert("loom.sql_access", rows)


async def user_kind(user: str, *, ch: _CHClient | None = None) -> UserKind:
    """Whether a ClickHouse user named `user` exists, and if so whether it is
    a SQL user of the surface (it carries one of the surface's profiles)."""
    ch = ch or _default_client()
    row = await ch.query_one(
        "SELECT count() AS n FROM system.users WHERE name = {u:String}", params={"u": user}
    )
    if not row or not int(row["n"]):
        return ""
    own = await ch.query_one(
        "SELECT count() AS n FROM system.settings_profile_elements "
        "WHERE user_name = {u:String} AND inherit_profile IN {p:Array(String)}",
        params={"u": user, "p": list(surface.PROFILES)},
    )
    return "surface" if own and int(own["n"]) else "other"


async def views_of(users: list[str], *, ch: _CHClient | None = None) -> dict[str, tuple[str, ...]]:
    """The views each of `users` holds SELECT on, in the surface's order: an
    empty tuple for a user that holds none. ClickHouse's refusal of the read
    is raised as it is."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        "SELECT user_name, table FROM system.grants "
        "WHERE user_name IN {users:Array(String)} AND access_type = 'SELECT' "
        "AND database = {db:String} AND table IN {views:Array(String)} AND NOT is_partial_revoke",
        params={"users": users, "db": database(), "views": list(surface.VIEWS)},
    )
    held = {(str(r["user_name"]), str(r["table"])) for r in rows}
    return {u: tuple(v for v in surface.VIEWS if (u, v) in held) for u in users}


async def run(statements: list[str], *, ch: _CHClient | None = None) -> None:
    """Send access statements in order; the first refusal stops them. A
    statement may carry a password, so its text stays out of system.query_log
    and out of the statement capture file."""
    ch = ch or _default_client()
    with uncaptured():
        for sql in statements:
            await ch.execute(sql, settings=boundary.LOG_TEXT_CUT)
