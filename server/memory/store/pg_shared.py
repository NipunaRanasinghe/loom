"""Shared copies under the Postgres authority: each key's head (`loom.shared_current`), the
sources its current row was promoted from (`loom.shared_sources`), and the
`shared.publish` jobs that carry each commit's rows to ClickHouse, where loom.shared and
the scope='shared' vectors are the heads' projection (docs/architecture/storage-layout.md,
"Other heads").

A job's payload is indexed by what it carries, never through the head's current sources,
which the key's next commit replaces while the job may still wait. Part (i),
`memories[ns][u][h]`, holds the loom.shared row of one version of the key whose head is h,
and the writer's scope='shared' vector row when it built one, under u, the user the
version was promoted from (the fourth field of its first `promoted_from` entry; '-' for a
version-only head, which names none). Part (ii), `memories[ns][u][s]`, empty, names each
memory s the version was promoted from, under that entry's user. `head` and `sources`
name h and each s outside the maps the scrubs edit, and a job is sent only while every
part it was built with is still there (`unpack`): a key's, a user's or a source's scrub
(`jobs.scrub_memory`, `jobs.fence_user`) takes the version out whichever version the head
holds by then.

A ClickHouse-only deployment has none of this.
"""

from __future__ import annotations

import base64
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, NamedTuple
from uuid import UUID

import numpy as np

from server.core import jobs, pg
from server.core.ch import set_query_tag
from server.core.ch_params import chunks, chunks_multi, rendered_width
from server.core.ch_writes import (
    committed_insert_settings,
    mirrored_insert_settings,
    partition_blocks,
)
from server.core.datetimes import to_naive_utc_second
from server.core.errors import ValidationError
from server.core.repo_base import _CHClient
from server.core.schema import table_rebuild
from server.memory.domain.content_keys import SEALED, VALUE_LEN, key_sql, open_row
from server.memory.domain.excerpt import build_excerpt
from server.memory.domain.memory_types import is_searchable_type
from server.memory.domain.promotion_source import parse_promotion_source
from server.memory.domain.redaction_lineage import REDACTED_VALUE
from server.memory.domain.search_types import SHARED_AGENT
from server.memory.store.pg_memory import bfloat16_floats
from server.memory.store.rows import EMBEDDING_PERSISTED_COLS, build_embedding_row, created_month
from server.memory.store.shared import SHARED_PERSISTED_COLS
from server.memory.store.sql import _SEQUENTIAL
from server.observability import pg_pipeline

KIND = "shared.publish"

# loom.shared's time columns, kept as ISO text in a head's row and a job's payload.
_ROW_TIMES = ("promoted_at", "reversible_until", "tombstoned_at")
# A vector row's time columns.
_VECTOR_TIMES = ("created_at", "valid_at", "tombstoned_at")

# The scope='shared' vectors of one org's keys ({keys} (namespace, memory_key) pairs).
_SHARED_VECTORS = (
    "org = {org:String} AND scope = 'shared' AND agent = {agent:String} "
    "AND (namespace, memory_key) IN {keys:Array(Tuple(String, String))}"
)
# Every row of one namespace's keys with no head ({gone}), and the rows of its other keys
# above their head's version ({above_keys} at {above_versions}, matched by `transform`).
_OFF_HEADS = (
    "org = {org:String} AND namespace = {ns:String} AND (memory_key IN {gone:Array(String)} "
    "OR (memory_key IN {above_keys:Array(String)} AND version > transform(memory_key, "
    "{above_keys:Array(String)}, {above_versions:Array(UInt64)}, toUInt64(0))))"
)
_BELOW = (
    "org = {org:String} AND namespace = {ns:String} AND memory_key IN {keys:Array(String)} "
    "AND version < transform(memory_key, {keys:Array(String)}, {versions:Array(UInt64)}, "
    "toUInt64(0))"
)


class Version(NamedTuple):
    """One version a job carries: its key's head id, its loom.shared row and the vector
    row the writer built for it (None when it built none)."""

    org: str
    namespace: str
    memory_id: str
    row: dict[str, Any]
    vector: dict[str, Any] | None

    @property
    def key(self) -> tuple[str, str, str]:
        return (self.org, self.namespace, str(self.row["memory_key"]))


# --- Rows ---


def entry_user(entry: str) -> str:
    """The user a `promoted_from` entry names: its fourth field, as ClickHouse's
    `PROMOTED_FROM_USER` splits it."""
    parts = entry.split("/")
    return parts[3] if len(parts) > 3 else "-"


def version_only(row: Mapping[str, Any]) -> bool:
    """A no-publish demote's head: a tombstone that names no source, kept only so the
    key's next promotion lands above every row ClickHouse held. A promotion always names
    one."""
    return row.get("tombstoned_at") is not None and not row.get("promoted_from")


def _plain(col: str, val: Any) -> Any:
    if pg.unstorable(val):
        raise ValidationError(
            f"{col} holds a NUL character or a lone surrogate, which Postgres cannot store"
        )
    if isinstance(val, datetime):
        return to_naive_utc_second(val).isoformat()
    if isinstance(val, UUID):
        return str(val)
    return val


def encode_row(row: Mapping[str, Any]) -> dict[str, Any]:
    """A loom.shared row as JSON: what a head's `row` and a job's part (i) hold."""
    return {col: _plain(col, val) for col, val in row.items()}


def decode_row(stored: Mapping[str, Any]) -> dict[str, Any]:
    """The insertable loom.shared row back from its JSON."""
    out = dict(stored)
    for col in _ROW_TIMES:
        if isinstance(out.get(col), str):
            out[col] = datetime.fromisoformat(out[col])
    return out


def pack_vector(floats: Sequence[float]) -> str:
    """`floats` as little-endian BFloat16 in base64, each the upper half of its Float32, as
    ClickHouse and its driver narrow one: what `unpack_vector` reads back, so every send of
    a job sends the same vector, the one a direct write stores."""
    halves = (np.asarray(floats, dtype="<f4").view("<u4") >> 16).astype("<u2")
    return base64.b64encode(halves.tobytes()).decode()


def unpack_vector(packed: str) -> list[float]:
    return bfloat16_floats(base64.b64decode(packed)) if packed else []


def encode_vector(vector: Mapping[str, Any]) -> dict[str, Any]:
    """A scope='shared' memory_embeddings row as JSON, its vector packed."""
    out = {col: _plain(col, val) for col, val in vector.items() if col != "embedding"}
    out["embedding"] = pack_vector(vector.get("embedding") or [])
    return out


def decode_vector(stored: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(stored)
    out["embedding"] = unpack_vector(str(out.get("embedding") or ""))
    for col in _VECTOR_TIMES:
        if isinstance(out.get(col), str):
            out[col] = datetime.fromisoformat(out[col])
    return out


def stub_vector(
    org: str, namespace: str, row: Mapping[str, Any], content_sha256: str, source_class: str
) -> dict[str, Any] | None:
    """The scope='shared' vector row with no vector that a job built from a head carries,
    as a promote whose inline embedding failed writes it, for the embedding worker to
    repair (`shared_embedding_source` compares its excerpt with the source's); the sender
    names the embedding model. None for a type no search embeds."""
    if not is_searchable_type(str(row.get("memory_type") or "")):
        return None
    entries = list(row.get("promoted_from") or [])
    source = parse_promotion_source(entries[0]) if entries else None
    source_key = source["memory_key"] if source else str(row["memory_key"])
    return {
        "org": org,
        "namespace": namespace,
        "agent": SHARED_AGENT,
        "user_id": "-",
        "session_id": "-",
        "memory_key": row["memory_key"],
        "memory_type": row["memory_type"],
        "scope": "shared",
        "content_excerpt": build_excerpt(str(row.get("value") or ""), memory_key=source_key),
        "content_sha256": content_sha256,
        "embedding_model": "",
        "embedding_dim": 0,
        "embedding": [],
        "confidence": float(row.get("confidence") or 0),
        "tombstoned_at": None,
        "created_at": row.get("promoted_at"),
        "source_class": source_class,
        "version": int(row["version"]),
    }


# --- Jobs ---


def job_payload(
    namespace: str,
    memory_id: UUID | str,
    row: Mapping[str, Any],
    *,
    sources: Mapping[str, UUID | str | None] | None = None,
    vector: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """The `shared.publish` payload of one version of the head `memory_id`: its loom.shared
    `row` and `vector` (part (i)) and, for each of the row's `promoted_from` entries with
    a memory id in `sources`, that memory (part (ii))."""
    entries = list(row.get("promoted_from") or [])
    part: dict[str, Any] = {"row": encode_row(row)}
    if vector is not None:
        part["vector"] = encode_vector(vector)
    by_user: dict[str, dict[str, Any]] = {
        entry_user(entries[0]) if entries else "-": {str(memory_id): part}
    }
    named: list[str] = []
    for entry in entries:
        source_id = (sources or {}).get(entry)
        if source_id is not None:
            by_user.setdefault(entry_user(entry), {})[str(source_id)] = {}
            named.append(str(UUID(str(source_id))))
    payload: dict[str, Any] = {
        "head": str(UUID(str(memory_id))),
        "memories": {namespace: by_user},
    }
    if named:
        payload["sources"] = named
    return payload


def unpack(job: jobs.Job) -> Version | None:
    """The version `job` carries, or None once a scrub took a part it was built with, or
    when it carries no row (a vector repair's job, whose run sends the vector itself)."""
    by_user = (job.payload.get("memories") or {}).get(job.namespace) or {}
    held = {mid: part for ids in by_user.values() for mid, part in ids.items()}
    part = held.get(str(job.payload.get("head")))
    if not part or "row" not in part:
        return None
    if any(source not in held for source in job.payload.get("sources") or []):
        return None
    vector = part.get("vector")
    return Version(
        job.org,
        job.namespace,
        str(job.payload["head"]),
        decode_row(part["row"]),
        None if vector is None else decode_vector(vector),
    )


# The heads of (namespace, memory_key) pairs ($2, $3), with their content keys and their
# sources' memory ids by entry; a writer's placeholder has no row.
_HEADS = f"""
SELECT c.namespace, c.memory_key, c.memory_id, c.row, c.content_sha256, c.source_class,
    {key_sql("c")} AS content_key,
    coalesce((SELECT jsonb_object_agg(s.entry, s.source_id) FROM loom.shared_sources s
        WHERE s.org = c.org AND s.namespace = c.namespace AND s.memory_key = c.memory_key),
        '{{}}') AS sources
FROM loom.shared_current c
WHERE c.org = $1 AND (c.namespace, c.memory_key) IN (
    SELECT * FROM unnest($2::text[], $3::text[])) AND c.row IS NOT NULL
"""


def head_job(org: str, head: Mapping[str, Any]) -> jobs.Spec:
    """A ready job of a head read by `_HEADS`, built from it as a writer builds one; with
    no vector of the writer's, a live row carries the stub the sender sends only where
    ClickHouse holds no vector of the key at its version or above. A redacted row carries
    none: the redaction purges the copy's vectors and leaves no search row."""
    row = decode_row(open_row(head["row"], head["content_key"]))
    stub = None
    if row.get("tombstoned_at") is None and row.get("value") != REDACTED_VALUE:
        stub = stub_vector(
            org, head["namespace"], row, str(head["content_sha256"]), str(head["source_class"])
        )
    payload = job_payload(
        head["namespace"], head["memory_id"], row, sources=head["sources"] or {}, vector=stub
    )
    return jobs.Spec(org=org, kind=KIND, payload=payload, namespace=head["namespace"])


async def enqueue_head_jobs(conn: Any, org: str, keys: Sequence[tuple[str, str]]) -> int:
    """A ready job of each head of (namespace, memory_key) `keys`, in `conn`'s transaction;
    how many."""
    if not keys:
        return 0
    heads = await conn.fetch(_HEADS, org, [ns for ns, _ in keys], [k for _, k in keys])
    await jobs.enqueue_all([head_job(org, h) for h in heads], conn=conn)
    return len(heads)


async def head_versions(keys: Sequence[tuple[str, str, str]]) -> dict[tuple[str, str, str], int]:
    """The version each (org, namespace, memory_key) head holds; a key with no head is
    left out."""
    if not keys:
        return {}
    rows = await pg.fetch(
        "SELECT org, namespace, memory_key, version FROM loom.shared_current "
        "WHERE (org, namespace, memory_key) IN ("
        "SELECT * FROM unnest($1::text[], $2::text[], $3::text[])) AND row IS NOT NULL",
        [k[0] for k in keys],
        [k[1] for k in keys],
        [k[2] for k in keys],
    )
    return {(r["org"], r["namespace"], r["memory_key"]): int(r["version"]) for r in rows}


# The heads whose current row was promoted from `entry` ($2) and is its copy (content hash
# $3): the redaction's scrub of their value ($4), a sealed row's ciphertext with it, as
# `pg_memory` scrubs a memory row.
_REDACT_HEADS = f"""
UPDATE loom.shared_current c
SET row = (c.row - '{SEALED}' - '{VALUE_LEN}') || jsonb_build_object('value', $4::text),
    updated_at = now()
WHERE c.org = $1 AND c.content_sha256 = $3 AND c.row IS NOT NULL
  AND (c.namespace, c.memory_key) IN (
    SELECT s.namespace, s.memory_key FROM loom.shared_sources s
    WHERE s.org = $1 AND s.entry = $2)
"""
_COPIES_OF = (
    "SELECT DISTINCT namespace, memory_key FROM loom.shared_sources WHERE org = $1 AND entry = $2"
)


async def redact(conn: Any, org: str, entry: str, content_sha256: str, value: str) -> int:
    """In a redaction's transaction: each head whose current row is the redacted
    version's copy (promoted from `entry`, with its `content_sha256`; none for '') gets
    `value` in place of its text, and each head whose current sources name `entry` gets a
    ready job built from it as it now stands, so a head whose pending job the redaction's
    scrub emptied still reaches the projection. Returns the jobs enqueued."""
    if content_sha256:
        await conn.execute(_REDACT_HEADS, org, entry, content_sha256, value)
    copies = await conn.fetch(_COPIES_OF, org, entry)
    return await enqueue_head_jobs(conn, org, [(r["namespace"], r["memory_key"]) for r in copies])


# --- A restore's walk ---

# The boot step that copies loom.shared into the heads (`boot.MODE_STEPS`): until it has
# passed, the projection holds rows the heads do not.
COPY_STEP = "shared_copy"


async def head_namespaces() -> set[tuple[str, str]]:
    rows = await pg.fetch("SELECT DISTINCT org, namespace FROM loom.shared_current")
    return {(r["org"], r["namespace"]) for r in rows}


async def projection_namespaces(*, ch: _CHClient) -> set[tuple[str, str]]:
    rows = await ch.query_all("SELECT DISTINCT org, namespace FROM loom.shared")
    return {(str(r["org"]), str(r["namespace"])) for r in rows}


class Head(NamedTuple):
    """A head as the restore walk reads it."""

    memory_key: str
    version: int
    version_only: bool


async def head_page(org: str, namespace: str, after: str, limit: int) -> list[Head]:
    """Up to `limit` of the namespace's heads past the key `after`, by key. COLLATE "C"
    orders keys by their bytes, as ClickHouse orders a String."""
    rows = await pg.fetch(
        "SELECT memory_key, version, row->'tombstoned_at' AS tombstoned_at, "
        "row->'promoted_from' AS promoted_from FROM loom.shared_current WHERE org = $1 "
        "AND namespace = $2 AND memory_key > $3 AND row IS NOT NULL "
        "ORDER BY memory_key LIMIT $4",
        org,
        namespace,
        after,
        limit,
    )
    return [Head(r["memory_key"], int(r["version"]), version_only(r)) for r in rows]


async def projection_page(
    org: str, namespace: str, after: str, limit: int, *, ch: _CHClient
) -> list[tuple[str, int]]:
    """Up to `limit` of the namespace's keys in loom.shared past `after`, by key, each at
    its newest version, a tombstone's included."""
    rows = await ch.query_all(
        "SELECT memory_key, version FROM loom.shared FINAL WHERE org = {org:String} "
        "AND namespace = {ns:String} AND memory_key > {after:String} "
        "ORDER BY memory_key LIMIT {n:UInt32}",
        params={"org": org, "ns": namespace, "after": after, "n": limit},
    )
    return [(str(r["memory_key"]), int(r["version"])) for r in rows]


# --- Retention and backlog ---

_BACKLOG = (
    "SELECT (SELECT count(*) FROM (SELECT 1 FROM loom.jobs WHERE kind = $1 "
    "AND state IN ('ready', 'running') LIMIT $2) AS p) AS pending, 0 AS parked, "
    "(SELECT extract(epoch FROM now() - min(created_at)) FROM loom.jobs WHERE kind = $1 "
    "AND state IN ('ready', 'running')) AS oldest"
)


async def sweep_finished(limit: int, after: datetime | None = None) -> tuple[int, datetime | None]:
    """The retention worker's sweep of finished jobs, which nothing reads: up to `limit`,
    oldest first from `after`, each once no run may still send under it."""
    return await jobs.sweep(KIND, 0, limit=limit, after=after)


async def finished_age(after: datetime | None = None) -> float:
    """Seconds since the first job `sweep_finished` deletes from `after` became deletable;
    0 for none."""
    return await jobs.finished_age(KIND, after)


async def backlog(cap: int) -> pg_pipeline.Backlog:
    """The jobs not yet sent, for the pipeline gauges. A publish job is never given up,
    so none is parked."""
    return pg_pipeline.backlog_from(await pg.fetchrow(_BACKLOG, KIND, cap + 1), cap)


# --- ClickHouse ---


async def insert_rows(rows: Sequence[Mapping[str, Any]], *, ch: _CHClient) -> None:
    """One committed insert of full loom.shared version rows; a row short of a persisted
    column, or naming another, raises before anything is sent. `shared_versions_mv`
    copies each to the history of shared copies, so a retried block lands there once."""
    for row in rows:
        if set(row) != set(SHARED_PERSISTED_COLS):
            raise ValueError(
                f"loom.shared row ({row.get('memory_key', '?')!r}) is not a full version row"
            )
    set_query_tag("memory.shared_publish")
    await ch.insert("loom.shared", [dict(r) for r in rows], settings=mirrored_insert_settings())


async def insert_vectors(rows: Sequence[Mapping[str, Any]], *, ch: _CHClient) -> None:
    """Scope='shared' vector rows, each built as every embeddings write builds it, their
    vector index copies first (`vector_index.write_index_rows`), then one committed insert
    unless the rows span more months than an insert takes."""
    from server.memory.store import vector_index

    set_query_tag("memory.shared_publish")
    built = [build_embedding_row(**dict(r)) for r in rows]
    targets = await vector_index.read_targets(built)
    await vector_index.write_index_rows(built, targets, ch=ch)
    for block in partition_blocks(built, created_month):
        await ch.insert("loom.memory_embeddings", block, settings=committed_insert_settings())


def _by_org(keys: Sequence[tuple[str, str, str]]) -> dict[str, list[tuple[str, str]]]:
    out: dict[str, list[tuple[str, str]]] = {}
    for org, ns, key in sorted(set(keys)):
        out.setdefault(org, []).append((ns, key))
    return out


async def live_vectors(
    keys: Sequence[tuple[str, str, str]], *, ch: _CHClient
) -> list[dict[str, Any]]:
    """Every live scope='shared' vector row of the (org, namespace, memory_key) keys, every
    embedding model's, read sequentially: a vector another replica just wrote is seen."""
    out: list[dict[str, Any]] = []
    for org, pairs in _by_org(keys).items():
        for part in chunks(pairs):
            out += await ch.query_all(
                f"SELECT * FROM loom.memory_embeddings FINAL PREWHERE {_SHARED_VECTORS} "
                f"WHERE tombstoned_at IS NULL {_SEQUENTIAL}",
                params={"org": org, "agent": SHARED_AGENT, "keys": part},
            )
    return out


async def newest_vectors(
    keys: Sequence[tuple[str, str, str]], *, ch: _CHClient
) -> dict[tuple[str, str, str], int]:
    """The newest version among each key's scope='shared' vectors, a retired one included,
    read sequentially; a key with none is left out."""
    out: dict[tuple[str, str, str], int] = {}
    for org, pairs in _by_org(keys).items():
        for part in chunks(pairs):
            rows = await ch.query_all(
                "SELECT namespace, memory_key, max(version) AS v FROM loom.memory_embeddings "
                f"WHERE {_SHARED_VECTORS} GROUP BY namespace, memory_key {_SEQUENTIAL}",
                params={"org": org, "agent": SHARED_AGENT, "keys": part},
            )
            out.update(
                {(org, str(r["namespace"]), str(r["memory_key"])): int(r["v"]) for r in rows}
            )
    return out


def retired_copy(row: Mapping[str, Any], when: datetime, version: int) -> dict[str, Any]:
    """A live vector row retired at `version`, every other column kept, as a demote
    re-emits it."""
    kept = {c: v for c, v in row.items() if c in EMBEDDING_PERSISTED_COLS}
    return build_embedding_row(**{**kept, "tombstoned_at": when, "version": int(version)})


def retired_vector(org: str, namespace: str, row: Mapping[str, Any], model: str) -> dict[str, Any]:
    """The retired scope='shared' vector row of the current embedding model at a
    tombstone's version, with no text or vector, in the month the key's vector was
    written: a vector of an older version that lands later stays below it."""
    when = row["tombstoned_at"]
    return build_embedding_row(
        org=org,
        namespace=namespace,
        agent=SHARED_AGENT,
        user_id="-",
        session_id="-",
        scope="shared",
        memory_key=row["memory_key"],
        memory_type=row.get("memory_type") or "",
        embedding_model=model,
        created_at=row.get("promoted_at") or when,
        tombstoned_at=when,
        version=int(row["version"]),
    )


async def _delete_counted(table: str, where: str, params: dict[str, Any], ch: _CHClient) -> int:
    """A lightweight DELETE of `where`'s rows, sent only when a count finds one. The count
    reads sequentially, so it sees a row another replica just wrote, a send's own insert
    among them."""
    found = await ch.query_one(
        f"SELECT count() AS n FROM {table} WHERE {where} {_SEQUENTIAL}", params=params
    )
    n = int((found or {}).get("n") or 0)
    if n:
        await ch.execute(
            f"DELETE FROM {table} WHERE {where}",
            params=params,
            settings={"lightweight_deletes_sync": 2},
        )
    return n


def _pin_widths(pin: tuple[str, int]) -> tuple[int, int]:
    return rendered_width(pin[0]), rendered_width(pin[1])


async def delete_below(org: str, namespace: str, pins: Mapping[str, int], *, ch: _CHClient) -> int:
    """A no-publish demote's delete: each key's rows below its pin, in loom.shared and in
    the history of shared copies, so a read at a past record time serves no copy whose
    source cannot be proved. One statement a table for the namespace's keys that fit one
    bound field."""
    set_query_tag("memory.retire_orphan_shared")
    n = 0
    for part in chunks_multi(sorted(pins.items()), widths=_pin_widths):
        params = {
            "org": org,
            "ns": namespace,
            "keys": [k for k, _ in part],
            "versions": [int(v) for _, v in part],
        }
        for table in ("loom.shared", "loom.shared_versions"):
            n += await _delete_counted(table, _BELOW, params, ch)
    return n


def _off_head_widths(item: tuple[str, int | None]) -> tuple[int, int, int]:
    """What a key, with its head's version or None for none, adds to `gone`, `above_keys`
    and `above_versions`."""
    memory_key, version = item
    if version is None:
        return rendered_width(memory_key), 0, 0
    return 0, rendered_width(memory_key), rendered_width(version)


async def delete_off_heads(
    org: str, namespace: str, above: Mapping[str, int], gone: Sequence[str], *, ch: _CHClient
) -> int:
    """A restore's delete over one namespace: the loom.shared rows and scope='shared'
    vectors of each `above` key above its head's version, and every one of each `gone` key,
    which has no head. A version bound would keep a gone key's repaired vector: the
    embedding worker writes it one version above the stub it repairs. One statement a table
    for the keys that fit one bound field each, sent only when a count finds a row."""
    keys: list[tuple[str, int | None]] = sorted(
        [*((k, int(v)) for k, v in above.items()), *((k, None) for k in gone)]
    )
    if not keys:
        return 0
    set_query_tag("memory.shared_follow_heads")
    vectors = f"scope = 'shared' AND agent = {{agent:String}} AND {_OFF_HEADS}"
    n = 0
    for part in chunks_multi(keys, widths=_off_head_widths):
        params = {
            "org": org,
            "ns": namespace,
            "gone": [k for k, v in part if v is None],
            "above_keys": [k for k, v in part if v is not None],
            "above_versions": [v for _, v in part if v is not None],
            "agent": SHARED_AGENT,
        }
        n += await _delete_counted("loom.shared", _OFF_HEADS, params, ch)
        n += await _delete_counted("loom.memory_embeddings", vectors, params, ch)
    return n


# --- The rebuild without a partition key ---

TWIN = "shared" + table_rebuild.TWIN_SUFFIX
# Partitions of the old table one rebuild page copies.
_PAGE_PARTITIONS = 100  # not a setting: it bounds how long one copy statement runs


async def _columns(table: str, ch: _CHClient) -> dict[str, tuple[Any, ...]]:
    """`table_rebuild.columns` read through the async client."""
    rows = await ch.query_all(table_rebuild.COLUMNS_SQL, params={"t": table})
    return {
        str(r["name"]): (
            r["type"],
            r["default_kind"],
            r["default_expression"],
            r["compression_codec"],
        )
        for r in rows
    }


async def partitioned(ch: _CHClient) -> bool:
    row = await ch.query_one(
        "SELECT partition_key FROM system.tables "
        "WHERE database = currentDatabase() AND name = 'shared'"
    )
    return bool(row and str(row.get("partition_key") or ""))


async def unpartition_start(ch: _CHClient) -> None:
    """A twin of loom.shared from its live statement without its `PARTITION BY` line,
    a leftover twin dropped first; raises unless the twin has loom.shared's columns."""
    from server.core.ch_names import unqualify

    set_query_tag("memory.shared_unpartition")
    await ch.execute(f"DROP TABLE IF EXISTS loom.{TWIN} SYNC")
    row = await ch.query_one("SHOW CREATE TABLE loom.shared")
    stmt = unqualify(str(next(iter((row or {}).values()), "")))
    await ch.execute(
        table_rebuild.twin_statement(table_rebuild.without_partition_key(stmt), "shared", TWIN)
    )
    table_rebuild.require_same("shared", await _columns("shared", ch), await _columns(TWIN, ch))


async def unpartition_page(after: str | None, *, ch: _CHClient) -> str | None:
    """Copy the next `_PAGE_PARTITIONS` active partitions of loom.shared past `after` into
    the twin, every stored row as it is (tombstones with their values, the rows a boot
    copy left for an unfinished erasure); the last partition id copied, or None when none
    was left. A page run again inserts its rows twice, which the twin's merges collapse,
    and no view reads the twin."""
    set_query_tag("memory.shared_unpartition")
    rows = await ch.query_all(
        "SELECT DISTINCT partition_id FROM system.parts WHERE database = currentDatabase() "
        "AND table = 'shared' AND active AND partition_id > {after:String} "
        "ORDER BY partition_id LIMIT {n:UInt32}",
        params={"after": after or "", "n": _PAGE_PARTITIONS},
    )
    ids = [str(r["partition_id"]) for r in rows]
    if not ids:
        return None
    names = table_rebuild.insertable(await _columns("shared", ch))
    await ch.execute(
        table_rebuild.copy_sql("shared", TWIN, names, "_partition_id IN {ids:Array(String)}"),
        params={"ids": ids},
        settings=committed_insert_settings(),
    )
    return ids[-1]


async def unpartition_finish(ch: _CHClient) -> None:
    """Exchange the twin in, check that the history's view follows the name, then drop
    the old partitioned table."""
    set_query_tag("memory.shared_unpartition")
    await ch.execute(f"EXCHANGE TABLES loom.shared AND loom.{TWIN}")
    row = await ch.query_one(
        "SELECT dependencies_table FROM system.tables "
        "WHERE database = currentDatabase() AND name = 'shared'"
    )
    if "shared_versions_mv" not in list((row or {}).get("dependencies_table") or []):
        raise RuntimeError(
            f"after the exchange no view reads loom.shared: loom.{TWIN} holds the old table, "
            "left in place"
        )
    await ch.execute(f"DROP TABLE loom.{TWIN} SYNC")


async def unpartition(ch: _CHClient) -> bool:
    """Rebuild loom.shared without its partition key in one go, when it has one: what
    `loom reconcile --restored clickhouse` runs on a table restored from before the
    upgrade, with nothing serving. True when it rebuilt."""
    if not await partitioned(ch):
        await ch.execute(f"DROP TABLE IF EXISTS loom.{TWIN} SYNC")
        return False
    await unpartition_start(ch)
    after: str | None = None
    while (after := await unpartition_page(after, ch=ch)) is not None:
        pass
    await unpartition_finish(ch)
    return True
