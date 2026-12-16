"""The mirror registry under the Postgres authority: loom.knowledge_mirrors, one row per
namespace and mirror (`server/knowledge/store/mirrors.py` branches here). Forgetting a
mirror marks its row `deleted`, which keeps its name until the namespace's erasure. A read
binding text Postgres cannot store answers as for no row; a write refuses it with 422."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from server.core import pg
from server.core.errors import ValidationError

TABLE = "loom.knowledge_mirrors"


async def mirrors_of(org: str, namespaces: Sequence[str], *, live_only: bool) -> dict[str, str]:
    names = [n for n in namespaces if not pg.unstorable(n)]
    if pg.unstorable(org) or not names:
        return {}
    live = " AND NOT deleted" if live_only else ""
    rows = await pg.fetch(
        f"SELECT mirror, namespace FROM {TABLE} WHERE org = $1 AND namespace = ANY($2::text[])"
        f"{live} ORDER BY mirror",
        org,
        names,
    )
    return {str(r["mirror"]): str(r["namespace"]) for r in rows}


async def any_live() -> bool:
    return await pg.fetchval(f"SELECT 1 FROM {TABLE} WHERE NOT deleted LIMIT 1") is not None


async def write(org: str, mirrors: Mapping[str, str], *, deleted: bool) -> None:
    """Each mirror ({mirror: namespace}) live, or `deleted`."""
    if pg.unstorable([org, dict(mirrors)]):
        raise ValidationError(
            "a mirror's org or namespace holds a NUL character or a lone surrogate, which "
            "Postgres cannot store"
        )
    await pg.execute(
        f"INSERT INTO {TABLE} (org, namespace, mirror, deleted) "
        "SELECT $1, ns, mirror, $4 FROM unnest($2::text[], $3::text[]) AS m(ns, mirror) "
        "ON CONFLICT (org, namespace, mirror) DO UPDATE SET deleted = EXCLUDED.deleted, "
        "written_at = now()",
        org,
        list(mirrors.values()),
        list(mirrors),
        deleted,
    )


async def copy(conn: Any, found: Sequence[tuple[str, str, str, bool, datetime]]) -> int:
    """Rows (org, namespace, mirror, deleted, written_at) Postgres does not hold yet."""
    if not found:
        return 0
    columns = [list(c) for c in zip(*found, strict=True)]
    inserted = await conn.fetch(
        f"INSERT INTO {TABLE} (org, namespace, mirror, deleted, written_at) SELECT * FROM "
        "unnest($1::text[], $2::text[], $3::text[], $4::boolean[], $5::timestamptz[]) "
        "ON CONFLICT (org, namespace, mirror) DO NOTHING RETURNING 1",
        *columns,
    )
    return len(inserted)
