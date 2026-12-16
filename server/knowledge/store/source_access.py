"""Read evidence for checked mirror legs; every key is scoped by org and namespace."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any, NamedTuple

from server.core import pg
from server.core.repo_base import _CHClient, _default_client
from server.knowledge.domain.serving import Serving
from server.knowledge.domain.source_bindings import WORKER_HISTORY
from server.knowledge.domain.source_fields import DATE_KEY, dated_at
from server.knowledge.store import pg_sources
from server.knowledge.store.pg_documents import decode_row

# Content and arbitrary metadata are read only after admission, at the checked version.
_METADATA = (
    "org",
    "namespace",
    "source_uri",
    "doc_id",
    "title",
    "tags",
    "version",
    "revision",
    "access_json",
    "superseded_at",
    "ingested_at",
    "content_sha256",
    "format",
    "parser",
    "coverage",
    "ingestion_id",
    "artifact_sha256",
    "blob_path",
    "blob_size",
    "blob_content_type",
    "original_filename",
    "blob_erased_at",
)


# A worker row whose raw registration (`mcp_worker_source.encode_worker_source`) asks for an
# owner-only copy; `decode_worker_source` still decides.
_REGISTRATION = "JSONExtractString(config_json, 'worker_registration')"
_COPIED_WORKER = (
    f"(credential_mode = 'worker' AND JSONExtractString({_REGISTRATION}, 'mode') "
    f"IN ('snapshot', 'selected_refresh') "
    f"AND JSONExtractString({_REGISTRATION}, 'reader_policy') = 'owner_only')"
)


def _copied_worker(config_json: str) -> bool:
    """`_COPIED_WORKER` over a worker row's config, read in Python for the Postgres rows."""
    try:
        outer = json.loads(config_json)
        raw = outer.get("worker_registration") if isinstance(outer, dict) else None
        registration = json.loads(raw) if isinstance(raw, str) else None
    except (ValueError, RecursionError):
        return False
    return (
        isinstance(registration, dict)
        and registration.get("mode") in ("snapshot", "selected_refresh")
        and registration.get("reader_policy") == "owner_only"
    )


# The one key of a head's metadata read before admission: the source's date, for the
# `dated_at` a ClickHouse row carries as a column (`metadata`).
_PG_SOURCE_DATE = (
    "CASE WHEN pg_input_is_valid(h.row ->> 'metadata', 'jsonb') "
    f"THEN (h.row ->> 'metadata')::jsonb ->> '{DATE_KEY}' END"
)


class ReadHead(NamedTuple):
    row: dict[str, Any]
    serving: Serving


def _dated(row: dict[str, Any], source_date: object) -> dict[str, Any]:
    """A head's row with its `dated_at`; a row with no write time gets none."""
    if isinstance(row.get("ingested_at"), datetime):
        row["dated_at"] = dated_at(source_date, row["ingested_at"])
    return row


async def active_sources(
    org: str, namespaces: list[str], *, workers: bool = False, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The active mirrored registrations; with `workers`, the worker rows whose stored
    registration names an owner-only copy mode too, which the caller decodes before it
    trusts one. A live worker row has no copy, so it is left out here."""
    if not namespaces:
        return []
    if pg.enabled():
        found = await pg_sources.mirrored_registrations(org, namespaces, workers=workers)
        return [
            {k: v for k, v in r.items() if k != "config_json"}
            for r in found
            if r["credential_mode"] != "worker" or _copied_worker(str(r["config_json"]))
        ]
    native = f"NOT {WORKER_HISTORY}"
    rows = f"({native} OR {_COPIED_WORKER})" if workers else native
    return await (ch or _default_client()).query_all(
        "SELECT namespace, name, credential_mode, toString(source_id) AS source_id, "
        "owner_subject FROM loom.knowledge_sources FINAL "
        "WHERE org = {org:String} AND namespace IN {names:Array(String)} "
        f"AND active AND access = 'mirrored' AND {rows} ORDER BY namespace, name",
        params={"org": org, "names": sorted(set(namespaces))},
    )


async def listings(
    org: str, pairs: list[tuple[str, str]], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    if not pairs:
        return []
    return await (ch or _default_client()).query_all(
        "SELECT namespace, source_id, started_at, crawl_generation "
        "FROM loom.knowledge_source_listings FINAL "
        "WHERE org = {org:String} AND (namespace, source_id) "
        "IN {pairs:Array(Tuple(String, String))} "
        "LIMIT {limit:UInt32}",
        params={"org": org, "pairs": sorted(set(pairs)), "limit": len(set(pairs))},
    )


async def metadata(
    org: str, pairs: list[tuple[str, str]], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    if not pairs:
        return []
    return await (ch or _default_client()).query_all(
        f"SELECT {', '.join(_METADATA)}, dated_at FROM loom.documents FINAL "
        "WHERE org = {org:String} AND (namespace, source_uri) "
        "IN {pairs:Array(Tuple(String, String))} "
        "LIMIT {limit:UInt32}",
        params={"org": org, "pairs": sorted(set(pairs)), "limit": len(set(pairs))},
    )


async def group_members(
    org: str, groups: list[tuple[str, str, str]], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    if not groups:
        return []
    return await (ch or _default_client()).query_all(
        "SELECT namespace, source_id, `group`, members, read_at, deleted "
        "FROM loom.knowledge_group_members FINAL WHERE org = {org:String} "
        "AND (namespace, source_id, `group`) IN {groups:Array(Tuple(String, String, String))} "
        "LIMIT {limit:UInt32}",
        params={"org": org, "groups": sorted(set(groups)), "limit": len(set(groups))},
    )


async def heads(org: str, pairs: list[tuple[str, str]]) -> dict[tuple[str, str], ReadHead]:
    pairs = sorted({p for p in pairs if not pg.unstorable(p)})
    if not pairs or pg.unstorable(org):
        return {}
    fields = ", ".join(f"'{col}', h.row -> '{col}'" for col in _METADATA)
    rows = await pg.fetch(
        f"SELECT h.namespace, h.source_uri, jsonb_build_object({fields}) AS row, "
        "h.deleted, h.revision, h.chunks_revision, h.chunks_version, "
        f"{_PG_SOURCE_DATE} AS source_date "
        "FROM loom.knowledge_heads h "
        "JOIN unnest($2::text[], $3::text[]) AS s(namespace, source_uri) "
        "ON (h.namespace, h.source_uri) = (s.namespace, s.source_uri) WHERE h.org = $1",
        org,
        [ns for ns, _ in pairs],
        [uri for _, uri in pairs],
    )
    return {
        (str(r["namespace"]), str(r["source_uri"])): ReadHead(
            _dated(decode_row(r["row"]), r["source_date"]),
            Serving(
                bool(r["deleted"]),
                int(r["revision"]),
                None if r["chunks_revision"] is None else int(r["chunks_revision"]),
                None if r["chunks_version"] is None else int(r["chunks_version"]),
            ),
        )
        for r in rows
    }
