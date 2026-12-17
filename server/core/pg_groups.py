"""Principal groups, their members and the collection tree under the Postgres authority:
`loom.principal_groups`, `loom.principal_group_members` and `loom.collections` are Postgres
heads. The first boot of this build copies the ClickHouse tables `loom.principal_groups`
and `loom.collections` into them, a group's `members` array as one member row each, and
leaves the ClickHouse rows frozen: no Postgres-mode statement reads or writes them but the
copy, run again after a Postgres restore to before it ended, and a user erasure, which
takes the user out of them too (rolling-upgrades rule 376 in
docs/architecture/rolling-upgrades.md).

A group or tree write is one `grant_cache.writing` transaction: the rows, each versioned by
Postgres under its row lock above the row it replaces, then the org's `groups` or
`collections` generation and its policy, so every process drops what the write made stale
and a memory write admitted under the old access starts over. A row is written whole, as
an insert replaces it in ClickHouse; a group's member rows are made equal to its `members`,
inserting and deleting only the ones that changed. A user erasure's blanking of a creator
(`forget_owner`) changes no access and moves no generation.

ClickHouse-only deployments never send these statements: each caller branches on
`pg.enabled()`.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from server.core import grant_cache, mode_steps, pg
from server.core.errors import ValidationError, caller_text
from server.core.logging_config import log_value

log = logging.getLogger(__name__)

GROUPS_TABLE = "loom.principal_groups"
MEMBERS_TABLE = "loom.principal_group_members"
COLLECTIONS_TABLE = "loom.collections"

# Every column of each ClickHouse table, in its order. The Postgres tables have the same
# columns, but for a group's `members`: each member is a row of `principal_group_members`.
GROUP_COLUMNS = (
    "org",
    "group_id",
    "display_name",
    "external_id",
    "members",
    "deleted",
    "created_at",
    "updated_at",
    "version",
)
COLLECTION_COLUMNS = ("org", "namespace", "parent", "owner", "created_at", "deleted", "version")
# The columns a writer sets: Postgres sets `version`, and members are rows.
_GROUP_WRITTEN = tuple(c for c in GROUP_COLUMNS if c not in ("members", "version"))
_COLLECTION_WRITTEN = tuple(c for c in COLLECTION_COLUMNS if c != "version")
_VERSION_MAX = 2**63 - 1
# Nanoseconds since the epoch on the Postgres clock, as the writers' `time.time_ns()`.
_NOW_NS = "(extract(epoch FROM clock_timestamp()) * 1000000000)::bigint"


def _params(n: int) -> str:
    return ", ".join(f"${i}" for i in range(1, n + 1))


def _checked(table: str, names: tuple[str, ...], row: Mapping[str, Any]) -> None:
    """ValidationError for a column `table` lacks or text Postgres cannot store, before
    anything is written."""
    for column in row:
        if column not in names:
            raise ValidationError(f"{table} has no column {column!r}")
    pg.refuse_unstorable(row)


def _time(value: Any) -> datetime:
    """A time as the head stores it: aware UTC, cut to the millisecond as a DateTime64(3)
    cuts it (Postgres would round), a naive one read as UTC."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if not isinstance(value, datetime):
        raise ValidationError(f"{value!r} is not a time")
    aware = value if value.tzinfo else value.replace(tzinfo=UTC)
    return aware.astimezone(UTC).replace(microsecond=value.microsecond // 1000 * 1000)


def group_values(row: Mapping[str, Any]) -> dict[str, Any]:
    """A group row as `scim_groups.group_row` builds it for ClickHouse, as the head's
    values: every written column, a left-out one at its default, and `members` sorted and
    distinct."""
    _checked(GROUPS_TABLE, GROUP_COLUMNS, row)
    now = datetime.now(UTC)
    out: dict[str, Any] = {"display_name": "", "external_id": "", "deleted": False}
    out |= {"created_at": now, "updated_at": now, **row}
    if not (out.get("org") and out.get("group_id")):
        raise ValidationError("a group row names its org and group")
    values = {c: out[c] for c in _GROUP_WRITTEN}
    values["created_at"] = _time(values["created_at"])
    values["updated_at"] = _time(values["updated_at"])
    values["members"] = sorted({str(m) for m in out.get("members") or ()})
    return values


def check_group(row: Mapping[str, Any]) -> None:
    """ValidationError for a group row the head cannot store, for a caller that must refuse
    it before its write begins."""
    group_values(row)


def collection_values(row: Mapping[str, Any]) -> dict[str, Any]:
    """A tree row as `collections.collection_row` builds it for ClickHouse, as the head's
    values: every written column, a left-out one at its default."""
    _checked(COLLECTIONS_TABLE, COLLECTION_COLUMNS, row)
    out = {"parent": "", "owner": "", "deleted": False, "created_at": datetime.now(UTC), **row}
    if not (out.get("org") and out.get("namespace")):
        raise ValidationError("a tree row names its org and collection")
    values = {c: out[c] for c in _COLLECTION_WRITTEN}
    values["created_at"] = _time(values["created_at"])
    return values


# -- groups -------------------------------------------------------------------------------

# A group row with its members, in the ClickHouse table's column order.
_GROUP = (
    "SELECT g.org, g.group_id, g.display_name, g.external_id,"
    " ARRAY(SELECT m.member FROM loom.principal_group_members m"
    " WHERE m.org = g.org AND m.group_id = g.group_id ORDER BY m.member) AS members,"
    " g.deleted, g.created_at, g.updated_at, g.version FROM loom.principal_groups g"
)
# The columns a SCIM list may filter on.
FILTERED = ("display_name", "external_id")


async def group(org: str, group_id: str) -> dict[str, Any] | None:
    """The live group `group_id` of `org` with its members, or None."""
    found = await pg.fetch_rows(
        f"{_GROUP} WHERE g.org = $1 AND g.group_id = $2 AND NOT g.deleted", org, group_id
    )
    return found[0] if found else None


async def group_page(
    org: str, filtered: tuple[str, str] | None, limit: int, offset: int
) -> tuple[int, list[dict[str, Any]]]:
    """How many live groups of `org` match `filtered` (a column of FILTERED and its value),
    and the page of `limit` of them from `offset`, in id order."""
    where, args = "g.org = $1 AND NOT g.deleted", [org]
    if filtered is not None:
        column, value = filtered
        if column not in FILTERED:
            raise ValueError(f"groups are not filtered on {column!r}")
        where += f" AND g.{column} = $2"
        args.append(value)
    if pg.unstorable(args):
        return 0, []
    total = await pg.fetchval(f"SELECT count(*) FROM loom.principal_groups g WHERE {where}", *args)
    n = len(args)
    page = await pg.fetch_rows(
        f"{_GROUP} WHERE {where} ORDER BY g.group_id LIMIT ${n + 1} OFFSET ${n + 2}",
        *args,
        limit,
        offset,
    )
    return int(total or 0), page


async def member_groups(org: str, member: str) -> list[str]:
    """The ids of the live groups of `org` that list `member`, on the members' index."""
    found = await pg.fetch_rows(
        "SELECT g.group_id FROM loom.principal_group_members m"
        " JOIN loom.principal_groups g ON g.org = m.org AND g.group_id = m.group_id"
        " WHERE m.org = $1 AND m.member = $2 AND NOT g.deleted ORDER BY g.group_id",
        org,
        member,
    )
    return [str(r["group_id"]) for r in found]


async def groups_with_members(org: str) -> list[str]:
    """The ids of the live groups of `org` that list a member, one row a group."""
    found = await pg.fetch_rows(
        "SELECT g.group_id FROM loom.principal_groups g WHERE g.org = $1 AND NOT g.deleted"
        " AND EXISTS (SELECT 1 FROM loom.principal_group_members m"
        " WHERE m.org = g.org AND m.group_id = g.group_id) ORDER BY g.group_id",
        org,
    )
    return [str(r["group_id"]) for r in found]


_UPSERT_GROUP = (
    f"INSERT INTO loom.principal_groups AS g ({', '.join(_GROUP_WRITTEN)}, version) "
    f"VALUES ({_params(len(_GROUP_WRITTEN))}, {_NOW_NS}) "
    "ON CONFLICT (org, group_id) DO UPDATE SET "
    + ", ".join(f"{c} = EXCLUDED.{c}" for c in _GROUP_WRITTEN[2:])
    + ", version = GREATEST(g.version + 1, EXCLUDED.version)"
)
# An anti join, hashed or merged and spilling to disk past work_mem, whichever plan the
# statement gets. In a custom plan whose list outgrows work_mem, `NOT IN` drops its hash
# and compares each member row with the whole list.
_DROP_MEMBERS = (
    "DELETE FROM loom.principal_group_members m WHERE org = $1 AND group_id = $2"
    " AND NOT EXISTS (SELECT 1 FROM unnest($3::text[]) AS k(member) WHERE k.member = m.member)"
)
_ADD_MEMBERS = (
    "INSERT INTO loom.principal_group_members (org, group_id, member)"
    " SELECT $1, $2, m FROM unnest($3::text[]) AS m ON CONFLICT DO NOTHING"
)


async def write_group(row: Mapping[str, Any]) -> None:
    """Write a group whole with its members, in one transaction that moves its org's
    groups generation. The group's row is locked first, then its member rows."""
    head = group_values(row)
    org, group_id, members = head["org"], head["group_id"], head["members"]
    async with grant_cache.writing() as w:
        await w.conn.execute(_UPSERT_GROUP, *(head[c] for c in _GROUP_WRITTEN))
        await w.conn.execute(_DROP_MEMBERS, org, group_id, members)
        await w.conn.execute(_ADD_MEMBERS, org, group_id, members)
        w.changing(org, kind=grant_cache.GROUPS)


async def remove_member(org: str, group_id: str, member: str) -> int:
    """Take `member` out of one live group (a user erasure), its row versioned above the
    one it replaces; how many groups changed (0 or 1)."""
    if pg.unstorable((org, group_id, member)):
        return 0
    async with grant_cache.writing() as w:
        held = await w.conn.fetchval(
            "SELECT 1 FROM loom.principal_groups WHERE org = $1 AND group_id = $2"
            " AND NOT deleted FOR UPDATE",
            org,
            group_id,
        )
        if held is None:
            return 0
        gone = await w.conn.fetchval(
            "DELETE FROM loom.principal_group_members"
            " WHERE org = $1 AND group_id = $2 AND member = $3 RETURNING member",
            org,
            group_id,
            member,
        )
        if gone is None:
            return 0
        await w.conn.execute(
            "UPDATE loom.principal_groups SET updated_at = clock_timestamp(),"
            f" version = GREATEST(version + 1, {_NOW_NS}) WHERE org = $1 AND group_id = $2",
            org,
            group_id,
        )
        w.changing(org, kind=grant_cache.GROUPS)
    return 1


# -- the collection tree ------------------------------------------------------------------

_COLLECTION = f"SELECT {', '.join(COLLECTION_COLUMNS)} FROM loom.collections"


async def collection(org: str, namespace: str) -> dict[str, Any] | None:
    """The collection's live tree row, or None."""
    found = await pg.fetch_rows(
        f"{_COLLECTION} WHERE org = $1 AND namespace = $2 AND NOT deleted", org, namespace
    )
    return found[0] if found else None


async def children(org: str, parent: str, owner: str = "") -> list[dict[str, Any]]:
    """The live tree rows whose parent is `parent`; with `owner`, only the ones it
    created."""
    mine = " AND owner = $3" if owner else ""
    args = (org, parent, owner) if owner else (org, parent)
    return await pg.fetch_rows(
        f"{_COLLECTION} WHERE org = $1 AND parent = $2 AND NOT deleted{mine} ORDER BY namespace",
        *args,
    )


async def tree_rows(org: str) -> list[dict[str, Any]]:
    """The org's live collections, each with its parent ('' for a root)."""
    return await pg.fetch_rows(
        "SELECT namespace, parent FROM loom.collections WHERE org = $1 AND NOT deleted", org
    )


async def owned(org: str, owner: str) -> list[str]:
    """The collections whose tree row, deleted or not, names `owner` as their creator."""
    found = await pg.fetch_rows(
        "SELECT namespace FROM loom.collections WHERE org = $1 AND owner = $2 ORDER BY namespace",
        org,
        owner,
    )
    return [str(r["namespace"]) for r in found]


_UPSERT_COLLECTION = (
    f"INSERT INTO loom.collections AS c ({', '.join(_COLLECTION_WRITTEN)}, version) "
    f"VALUES ({_params(len(_COLLECTION_WRITTEN))}, {_NOW_NS}) "
    "ON CONFLICT (org, namespace) DO UPDATE SET "
    + ", ".join(f"{c} = EXCLUDED.{c}" for c in _COLLECTION_WRITTEN[2:])
    + ", version = GREATEST(c.version + 1, EXCLUDED.version)"
)


async def write_collections(rows: Sequence[Mapping[str, Any]]) -> None:
    """Write tree rows whole, in key order (the lock order), in one transaction that moves
    each org's collections generation."""
    heads = sorted((collection_values(r) for r in rows), key=lambda h: (h["org"], h["namespace"]))
    if not heads:
        return
    async with grant_cache.writing() as w:
        for head in heads:
            await w.conn.execute(_UPSERT_COLLECTION, *(head[c] for c in _COLLECTION_WRITTEN))
        for org in sorted({h["org"] for h in heads}):
            w.changing(org, kind=grant_cache.COLLECTIONS)


async def forget_owner(w: grant_cache.Writing, org: str, owner: str) -> int:
    """Blank `owner` as the creator of every tree row that names it, in key order, each
    versioned above the row it replaces, in the `writing` transaction `w` (a user
    erasure's); how many. The tree a cache keeps holds parents alone, so no generation
    moves."""
    forgotten = await w.conn.fetch(
        "UPDATE loom.collections AS c SET owner = '',"
        f" version = GREATEST(c.version + 1, {_NOW_NS})"
        " FROM (SELECT namespace FROM loom.collections WHERE org = $1 AND owner = $2"
        " ORDER BY namespace FOR UPDATE) AS mine"
        " WHERE c.org = $1 AND c.namespace = mine.namespace RETURNING c.namespace",
        org,
        owner,
    )
    return len(forgotten)


# -- the boot's copies --------------------------------------------------------------------

_GROUP_PAGE = 100  # not a setting: groups a page of the copy reads, each with its members
_COLLECTION_PAGE = 1000  # not a setting: tree rows a page of the copy reads

# Copies one ClickHouse row at its version over a page's connection; whether it inserted.
_CopyRow = Callable[[Any, dict[str, Any], int], Awaitable[bool]]


def groups_copy_step(ch: Any) -> mode_steps.Step:
    """The one-time step that copies ClickHouse's groups into the head, deleted ones too,
    each with one member row a member, a page at a time in key order
    (`server.core.mode_steps`), at the first boot of this build. A group already copied is
    left as it is. The ClickHouse rows stay, frozen, so that a Postgres restored to before
    the copy ended, whose record of it is gone, copies them again (`loom reconcile`); a user
    erasure takes its user out of them as it does out of the head
    (`steps_principals.remove_from_frozen_groups`)."""
    return _copy_step(ch, GROUPS_TABLE, "group_id", _GROUP_PAGE, _copy_group)


def collections_copy_step(ch: Any) -> mode_steps.Step:
    """The one-time step that copies ClickHouse's tree rows into the head, deleted ones
    too, as `groups_copy_step` copies the groups; a user erasure blanks its user as a
    creator in the frozen rows too (`steps_principals.forget_frozen_owner`)."""
    return _copy_step(ch, COLLECTIONS_TABLE, "namespace", _COLLECTION_PAGE, _copy_collection)


def _copy_step(ch: Any, table: str, key: str, size: int, copy_row: _CopyRow) -> mode_steps.Step:
    """A step that copies `table`, read by (org, `key`), `size` rows a page, each row
    through `copy_row`."""

    async def page(after: Any) -> mode_steps.Page:
        # The cursor holds the key as JSON text, escaped: a jsonb value holds no NUL, and
        # the key of a row the copy skips may.
        org, last = json.loads(after) if after else ("", "")
        found = await ch.query_all(
            f"SELECT * FROM {table} FINAL WHERE (org, {key}) > ({{org:String}}, {{last:String}}) "
            f"ORDER BY org, {key} LIMIT {{n:UInt32}}",
            params={"org": org, "last": last, "n": size},
        )
        if not found:
            return mode_steps.Page(None, None)

        async def insert(conn: Any) -> int:
            return await _copy_rows(conn, table, key, found, copy_row)

        return mode_steps.Page(insert, json.dumps([str(found[-1]["org"]), str(found[-1][key])]))

    return mode_steps.Step(page)


async def _copy_rows(
    conn: Any, table: str, key: str, found: list[dict[str, Any]], copy_row: _CopyRow
) -> int:
    """Copy a page's rows, skipping a row whose key Postgres cannot store; how many."""
    copied = 0
    for source in found:
        where = f"{source['org']}/{source[key]}"
        if pg.unstorable((source["org"], source[key])):
            log.warning(
                "the copy of %s skips %s: Postgres cannot store its key", table, log_value(where)
            )
            continue
        try:
            copied += await copy_row(conn, source, _version(source))
        except ValidationError as e:
            raise ValidationError(f"{table} {where}: {caller_text(e)}") from e
    return copied


def _version(source: Mapping[str, Any]) -> int:
    version = int(source.get("version") or 0)
    if version > _VERSION_MAX:
        raise ValidationError(f"version {version} is past what Postgres stores")
    return version


_COPY_GROUP = (
    f"INSERT INTO loom.principal_groups ({', '.join(_GROUP_WRITTEN)}, version) "
    f"VALUES ({_params(len(_GROUP_WRITTEN) + 1)}) "
    "ON CONFLICT (org, group_id) DO NOTHING RETURNING group_id"
)
_COPY_COLLECTION = (
    f"INSERT INTO loom.collections ({', '.join(_COLLECTION_WRITTEN)}, version) "
    f"VALUES ({_params(len(_COLLECTION_WRITTEN) + 1)}) "
    "ON CONFLICT (org, namespace) DO NOTHING RETURNING namespace"
)


async def _copy_group(conn: Any, source: dict[str, Any], version: int) -> bool:
    members = [str(m) for m in source.get("members") or ()]
    # The access a member Postgres cannot store gave is lost: closed.
    kept = [m for m in members if not pg.unstorable(m)]
    texts = {c: pg.storable_text(str(source.get(c) or "")) for c in ("display_name", "external_id")}
    columns = {c: source[c] for c in _GROUP_WRITTEN if c in source}
    head = group_values({**columns, **texts, "members": kept})
    got = await conn.fetchval(_COPY_GROUP, *(head[c] for c in _GROUP_WRITTEN), version)
    if got is None:
        return False
    await conn.execute(_ADD_MEMBERS, head["org"], head["group_id"], head["members"])
    if kept != members or any(texts[c] != source.get(c, "") for c in texts):
        log.warning(
            "the group copy stored %s without text or members Postgres cannot hold",
            log_value(f"{source['org']}/{source['group_id']}"),
        )
    return True


async def _copy_collection(conn: Any, source: dict[str, Any], version: int) -> bool:
    # An owner Postgres cannot store is no one's; such a parent leaves the collection at
    # the top, reached by its own grants alone: closed.
    blanked = {c: "" for c in ("owner", "parent") if pg.unstorable(source.get(c))}
    columns = {c: source[c] for c in _COLLECTION_WRITTEN if c in source}
    head = collection_values({**columns, **blanked})
    got = await conn.fetchval(_COPY_COLLECTION, *(head[c] for c in _COLLECTION_WRITTEN), version)
    if got is None:
        return False
    if blanked:
        log.warning(
            "the tree copy stored %s with a blank owner or parent",
            log_value(f"{source['org']}/{source['namespace']}"),
        )
    return True
