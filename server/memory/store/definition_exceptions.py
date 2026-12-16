"""The recorded pairs memory.definitions.disputes reads: the rows of
loom.conflict_allowlist that join two of the keys it serves, with the hashes each side
was recorded on. Under the Postgres authority, Postgres's table
(`server/memory/store/pg_conflict_allowlist.py`)."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from server.core import pg
from server.core.repo_base import _CHClient, _default_client
from server.memory.store import pg_conflict_allowlist


async def definition_exceptions(
    org: str, namespace: str, keys: Sequence[str], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The live pairs of `namespace` whose two keys are both among `keys`:
    `memory_key_a`, `memory_key_b`, `content_sha256_a`, `content_sha256_b`,
    `confirmed_sha256_a`, `confirmed_sha256_b`, `allowed_at`, `allowed_by` and `reason`,
    by key. The content hashes are set on a decision that both definitions apply, the
    confirmed hashes on a confirmation that they disagree, and all four are '' on a pair
    allowed while resolving a conflict. The table holds one live row per pair, so the
    pair count of `keys` bounds the answer; fewer than two keys, no statement."""
    if len(keys) < 2:
        return []
    if pg.enabled():
        return await pg_conflict_allowlist.among(org, namespace, keys)
    ch = ch or _default_client()
    return await ch.query_all(
        """
        SELECT memory_key_a, memory_key_b, content_sha256_a, content_sha256_b,
               confirmed_sha256_a, confirmed_sha256_b, allowed_at, allowed_by, reason
        FROM loom.conflict_allowlist FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND tombstoned_at IS NULL
          AND memory_key_a IN {keys:Array(String)}
          AND memory_key_b IN {keys:Array(String)}
        ORDER BY memory_key_a, memory_key_b
        LIMIT {pairs:UInt64}
        """,
        params={
            "org": org,
            "ns": namespace,
            "keys": list(keys),
            "pairs": len(keys) * (len(keys) - 1) // 2,
        },
    )
