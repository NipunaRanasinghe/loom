"""The push setup of document sources under the Postgres authority:
loom.knowledge_source_push, one row a source (`server/knowledge/store/source_push.py`
branches here). A put rewrites the row in place; every read is one key or keyset read.
A read binding text Postgres cannot store answers as for no row; a put refuses it with
422 before any statement."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from server.core import pg
from server.core.datetimes import as_aware_utc
from server.core.errors import ValidationError

TABLE = "loom.knowledge_source_push"
# The columns a registration holds, as ClickHouse names them.
COLUMNS = (
    "org",
    "namespace",
    "name",
    "source_id",
    "provider",
    "generation",
    "fingerprint",
    "provider_id",
    "status",
    "secret_enc",
    "agent",
    "user_id",
    "session_id",
    "actor",
)
_SELECT = ", ".join(COLUMNS)


async def get(org: str, namespace: str, source_id: str) -> dict[str, Any] | None:
    if pg.unstorable([org, namespace, source_id]):
        return None
    row = await pg.fetchrow(
        f"SELECT {_SELECT} FROM {TABLE} WHERE org = $1 AND namespace = $2 AND source_id = $3",
        org,
        namespace,
        source_id,
    )
    return dict(row) if row else None


async def put(row: Mapping[str, Any]) -> None:
    """The registration over its source's row, stamped now."""
    for col in COLUMNS:
        if pg.unstorable(row[col]):
            raise ValidationError(
                f"{col} holds a NUL character or a lone surrogate, which Postgres cannot store"
            )
    names = ", ".join(COLUMNS)
    values = ", ".join(f"${n}" for n in range(1, len(COLUMNS) + 1))
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS[4:])
    await pg.execute(
        f"INSERT INTO {TABLE} ({names}, source_class, updated_at) "
        f"VALUES ({values}, 'derived', now()) ON CONFLICT (org, namespace, source_id) "
        f"DO UPDATE SET name = EXCLUDED.name, {updates}, updated_at = EXCLUDED.updated_at",
        *(str(row[c]) for c in COLUMNS),
    )


async def page(where: str, after: tuple[str, str, str], limit: int) -> list[Any]:
    """The rows `where` matches past `after` (org, namespace, source id), in key order."""
    if pg.unstorable(list(after)):
        return []
    return await pg.fetch(
        f"SELECT {_SELECT} FROM {TABLE} WHERE {where} "
        "AND (org, namespace, source_id) > ($1, $2, $3) "
        "ORDER BY org, namespace, source_id LIMIT $4",
        *after,
        limit,
    )


async def copy(conn: Any, found: Sequence[tuple[Mapping[str, Any], datetime]]) -> int:
    """Rows (registration, updated_at) Postgres does not hold yet."""
    if not found:
        return 0
    columns: list[list[Any]] = [
        [str(row[c]) for row, _ in found] for c in (*COLUMNS, "source_class")
    ]
    columns.append([as_aware_utc(at) for _, at in found])
    unnest = ", ".join(f"${n}::text[]" for n in range(1, len(COLUMNS) + 2))
    inserted = await conn.fetch(
        f"INSERT INTO {TABLE} ({_SELECT}, source_class, updated_at) SELECT * FROM unnest("
        f"{unnest}, ${len(COLUMNS) + 2}::timestamptz[]) "
        "ON CONFLICT (org, namespace, source_id) DO NOTHING RETURNING 1",
        *columns,
    )
    return len(inserted)
