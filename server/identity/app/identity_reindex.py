"""The reconcile of the router's email-to-org index (docs/architecture/cells.md, "Platform
sign-in"): `loom identity reindex` and the daily `identity_index_reconcile` worker run it
for each org the cell holds.

For one org: `reconcile_begin` answers `t0`, the directory's now less its grace. The pass
reads every active account with a contact email, in keyset pages, and posts each page
through `add` with `t0`: an account's row is `owner` where it holds the org's admin row,
else `member`, and verified as VERIFIED_EMAIL_SQL reads it. Then every email a live grant
of the org is stored under that no active account names, as an invited, unverified row.
A row seen before `t0` takes what the pass sends, so it lowers what an unlink or a removed
admin row left; the first post in a pass sets the row's seen time past `t0`, so another
account naming the same email only raises it. `reconcile_finish` then deletes the rows the
pass did not see, keeping a personal org's owner row only while the org's loom.namespaces
holds no row, active or not. The pass writes nothing wrong when another overlaps it. Each
page goes in posts that keep within the router's body limit (`POST_BYTES`).
"""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator, Iterator
from typing import TYPE_CHECKING, Any

from server.auth import identity_index
from server.core import org_admins, pg, pg_mirrors
from server.core.ch import get_client
from server.core.grant_sql import LIVE_GRANT, VERIFIED_EMAIL_SQL

if TYPE_CHECKING:
    import httpx

log = logging.getLogger(__name__)

PAGE = 500  # not a setting: rows a page reads
# The JSON one add posts at most: under the router's body limit of 64 KiB
# (`server/router/limits.MAX_BODY_BYTES`), with room for the rest of the body.
POST_BYTES = 48 * 1024
_ORGS_PAGE = 1000  # not a setting: orgs one read of loom.orgs lists

_ACCOUNTS = f"""
    SELECT namespace, owner_email, contact_email, {VERIFIED_EMAIL_SQL} AS verified
    FROM loom.namespaces FINAL
    WHERE org = {{org:String}} AND active = 1 AND contact_email != ''
      AND namespace > {{after:String}}
    ORDER BY namespace LIMIT {{page:UInt32}}
"""
_INVITED = f"""
    SELECT DISTINCT lower(subject) AS email FROM loom.namespace_grants FINAL
    WHERE org = {{org:String}} AND {LIVE_GRANT} AND position(subject, '@') > 0
      AND lower(subject) > {{after:String}}
      AND lower(subject) NOT IN (
          SELECT contact_email FROM loom.namespaces FINAL
          WHERE org = {{org:String}} AND active = 1 AND contact_email != '')
    ORDER BY email LIMIT {{page:UInt32}}
"""


async def _pages(sql: str, org: str, key: str) -> AsyncIterator[list[dict[str, Any]]]:
    """Each page of `sql`'s rows for `org`, keyed on column `key`."""
    after = ""
    while True:
        with pg_mirrors.reading(pg_mirrors.orgs([org])):
            rows = await get_client().query_all(
                sql, params={"org": org, "after": after, "page": PAGE}
            )
        if rows:
            yield rows
        if len(rows) < PAGE:
            return
        after = str(rows[-1][key])


def _posts(rows: list[dict[str, Any]]) -> Iterator[list[dict[str, Any]]]:
    """`rows` in posts of at most POST_BYTES of JSON, as the client sends it."""
    post: list[dict[str, Any]] = []
    size = 0
    for row in rows:
        n = len(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode()) + 1
        if post and size + n > POST_BYTES:
            yield post
            post, size = [], 0
        post.append(row)
        size += n
    if post:
        yield post


async def reconcile_org(org: str, client: httpx.AsyncClient | None = None) -> int:
    """One org's pass, its router calls through `client` when given; the rows its finish
    deleted."""
    t0 = await identity_index.reconcile_begin(org, client)
    admins = await org_admins.cell_admins(org)
    async for rows in _pages(_ACCOUNTS, org, "namespace"):
        page = [
            {
                "email": str(r["contact_email"]),
                "org": org,
                "role": "owner" if r["owner_email"] in admins else "member",
                "verified": bool(r["verified"]),
            }
            for r in rows
        ]
        for post in _posts(page):
            await identity_index.add_page(post, t0, org, client)
    async for rows in _pages(_INVITED, org, "email"):
        page = [
            {"email": str(r["email"]), "org": org, "role": "invited", "verified": False}
            for r in rows
        ]
        for post in _posts(page):
            await identity_index.add_page(post, t0, org, client)
    # A released or deleted account keeps its row: such an org is past its first account.
    keep_owner = not await identity_index.holds_registry_rows(org)
    return await identity_index.reconcile_finish(org, t0, keep_owner=keep_owner, client=client)


async def cell_orgs(after: str = "") -> AsyncIterator[str]:
    """Every org the cell holds that is not deleted, in name order from past `after`, from
    its loom.orgs."""
    while True:
        rows = await pg.fetch(
            "SELECT org FROM loom.orgs WHERE state <> 'deleted' AND org > $1 ORDER BY org LIMIT $2",
            after,
            _ORGS_PAGE,
        )
        for r in rows:
            after = str(r["org"])
            yield after
        if len(rows) < _ORGS_PAGE:
            return
