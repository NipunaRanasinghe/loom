"""The source-bound push registry; every read resolves complete version rows. In
Postgres mode it is the Postgres table of `pg_source_push`, one row a source; ClickHouse
keeps the rows the first boot copied (`server/knowledge/app/sources_boot.py`), which only
the erasure step and `loom secrets reseal` still reach."""

from __future__ import annotations

from dataclasses import asdict, fields
from typing import Any

from server.core import pg
from server.core.repo_base import _CHClient, _default_client
from server.knowledge.domain.source_push import PushRegistration
from server.knowledge.store import pg_source_push

TABLE = "loom.knowledge_source_push"
_COLUMNS = ", ".join(f.name for f in fields(PushRegistration))


def _registration(row: dict[str, Any]) -> PushRegistration:
    return PushRegistration(
        **{f.name: str(row.get(f.name) or "") for f in fields(PushRegistration)}
    )


async def get(
    org: str, namespace: str, source_id: str, *, ch: _CHClient | None = None
) -> PushRegistration | None:
    if pg.enabled():
        found = await pg_source_push.get(org, namespace, source_id)
        return _registration(found) if found else None
    row = await (ch or _default_client()).query_one(
        f"SELECT {_COLUMNS} FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "AND source_id = {source:String} LIMIT 1",
        params={"org": org, "ns": namespace, "source": source_id},
    )
    return _registration(row) if row else None


async def put(registration: PushRegistration, *, ch: _CHClient | None = None) -> None:
    if pg.enabled():
        await pg_source_push.put(asdict(registration))
        return
    row = {**asdict(registration), "source_class": "derived"}
    await (ch or _default_client()).insert(TABLE, [row])


async def drive_page(
    after: tuple[str, str, str], *, ch: _CHClient | None = None
) -> list[PushRegistration]:
    if pg.enabled():
        found = await pg_source_push.page("provider = 'gdrive' AND status = 'active'", after, 20)
        return [_registration(dict(row)) for row in found]
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_COLUMNS} FROM {TABLE} FINAL "
        "WHERE provider = 'gdrive' AND status = 'active' "
        "AND (org, namespace, source_id) > {after:Tuple(String, String, String)} "
        "ORDER BY org, namespace, source_id LIMIT 20",
        params={"after": after},
    )
    return [_registration(row) for row in rows]


async def sealed_page(
    after: tuple[str, str, str], *, ch: _CHClient | None = None
) -> list[PushRegistration]:
    if pg.enabled():
        found = await pg_source_push.page("secret_enc <> ''", after, 100)
        return [_registration(dict(row)) for row in found]
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_COLUMNS} FROM {TABLE} FINAL "
        "WHERE secret_enc != '' "
        "AND (org, namespace, source_id) > {after:Tuple(String, String, String)} "
        "ORDER BY org, namespace, source_id LIMIT 100",
        params={"after": after},
    )
    return [_registration(row) for row in rows]
