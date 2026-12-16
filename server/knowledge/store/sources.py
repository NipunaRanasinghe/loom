"""Statements of the document-source registry (`loom.knowledge_sources`) and of
each source's sync state: a `loom.code_index_state` row under `knowledge_source:<name>`
on ClickHouse, and in Postgres mode a head of `loom.cursors` with its maps' entries in
`loom.cursor_entries` (`server/core/pg_cursors.py`), beside the `knowledge_heads` it
feeds. There each head names the registry source id it was written for, and every read
passes the id of the source it reads, so no source reads another's state.

The ClickHouse tables are ReplacingMergeTree(version): every write is a full version row
and every read uses FINAL. A registry row changes only on add, a worker source's registration or
assignment, update, rotate, remove and the retirement when its namespace goes (`code.repo.remove`,
`namespace.delete`, `collection.delete`, the erasure step `knowledge_sources.retire`),
all under the namespace's lease, and on `loom secrets reseal`. The reseal also takes the
lease, reads the row again under it, leaves one that was erased since its scan, and
writes the rest at version + 1; a crawl approval is resealed in place across its raw
versions, under the namespace's lease. The sync state is a separate row, so a sync never
rewrites the row that holds the credential.

In Postgres mode the registry is the Postgres table of `pg_sources`, one row a name, which
every function here reads and writes in its place. ClickHouse keeps the rows the first
boot copied (`server/knowledge/app/sources_boot.py`), frozen: only the erasure steps, the
owner deletions here and `loom secrets reseal` still reach them. The listings an owner's
deletion or a restore's cleanup works from read both stores: the copy kept each name's
newest row alone, so a frozen row Postgres no longer ties to its owner (an older binding,
a row the copy left as unstorable) is found, deleted and counted like the rest.

A source a build without items can read (`id_list_config` is not None) is written as
that build writes it, `kind`, `config_json` and the credential in `credential_enc`,
with `items_json` beside them. Any other is written with `kind` empty, its kind in
`source_kind` and its credential in `secret_enc`, so that build finds no probe and
no credential for it (docs/architecture/rolling-upgrades.md).

Which documents are a source's: see `SYNC_WORKER_ACTOR`.
"""

from __future__ import annotations

import hashlib
import json
import os
from collections import defaultdict
from collections.abc import Collection, Mapping, Sequence
from datetime import datetime
from typing import Any, Literal, NamedTuple

from server.core import ch_params, leases, pg, pg_cursors
from server.core.ch import own_write_reads, sequential_reads
from server.core.datetimes import as_aware_utc, naive_utc_now_seconds, to_naive_utc
from server.core.grant_sql import LIVE_GRANT
from server.core.hashing import hash_text
from server.core.naming import not_reserved_sql
from server.core.principals import COLLECTION_PREFIX, PERSONAL_PREFIX
from server.core.repo_base import _CHClient, _default_client
from server.knowledge.domain.assigned_source import (
    ASSIGNMENT,
    assigned_prefix,
    copy_source_sql,
    decode_assigned_source,
)
from server.knowledge.domain.live_chunks import has_live_chunks_sql, live_chunk_sql
from server.knowledge.domain.mcp_worker_source import decode_worker_source
from server.knowledge.domain.restore import RestoreRefused
from server.knowledge.domain.source_bindings import (
    NATIVE_ACCOUNT_BINDING,
    WORKER_ACCOUNT_ROWS,
    WORKER_HISTORY,
    WORKER_RESTORE_ROWS,
    WORKER_UNVERIFIABLE,
    worker_owner_rows,
)
from server.knowledge.domain.source_crawl import Options
from server.knowledge.domain.source_exclusions import STATE_KEY_PREFIX as EXCLUSIONS_PREFIX
from server.knowledge.domain.source_links import MAX_SLACK_TEAMS
from server.knowledge.domain.sources import (
    DOCUMENT_MAPS,
    MIRRORED_ACCESS,
    NAMESPACE_ACCESS,
    STATE_KEY_PREFIX,
    SYNC_STATE_CONSUMER,
    SYNC_STATE_COPY,
    SYNC_WORKER_ACTOR,
    KnowledgeSource,
    WorkerSourceHistory,
    id_list_config,
    is_worker_source,
    items_from_config,
    json_object,
    options_in,
    retired,
    state_key,
    stored_config,
    stored_items,
    worker_source_marker,
)
from server.knowledge.store import pg_sources
from server.settings import settings

TABLE = "loom.knowledge_sources"
STATE_TABLE = "loom.code_index_state"
# Documents `knowledge.source.inspect` lists, at most.
# not a setting: the op's wire contract (its description says 200)
DOCUMENTS_LIMIT = 200
# Rows one statement of a revision read returns; the read pages by address to the end.
REVISIONS_PAGE = 10_000  # not a setting: a bound on one statement
# Liveness of the chunks a statement here reads: those of the namespace it binds as `ns`.
_LIVE_SQL = live_chunk_sql(namespace="ns")

# A registry row without its version: the raw history read tells versions apart by
# what they hold.
_HISTORY_COLUMNS = (
    "org, namespace, name, source_id, kind, source_kind, config_json, items_json, "
    "credential_enc, secret_enc, access, credential_mode, owner_subject, connection_id, "
    "options_json, registrant_subject, approval_enc, crawl_generation, "
    "crawl_customer_id, crawl_credential_hash, worker_subject, "
    "created_by, active, pending_delete, created_at, "
    "updated_at"
)
_COLUMNS = f"{_HISTORY_COLUMNS}, version"


async def crawl_approval_page(
    after: tuple[str, str, str], *, maximum: int, ch: _CHClient | None = None
) -> list[tuple[str, str, str]]:
    if type(maximum) is not int or maximum <= 0:
        raise ValueError("crawl approval page bound refused")
    if pg.enabled():
        return await pg_sources.crawl_approval_page(after, limit=maximum)
    with own_write_reads():
        rows = await (ch or _default_client()).query_all(
            f"SELECT DISTINCT org, namespace, name FROM {TABLE} "
            "WHERE (org, namespace, name) > {after:Tuple(String, String, String)} "
            "AND approval_enc != '' ORDER BY org, namespace, name LIMIT {limit:UInt32}",
            params={"after": after, "limit": maximum},
        )
    keys = [(str(row["org"]), str(row["namespace"]), str(row["name"])) for row in rows]
    if len(keys) > maximum or keys != sorted(set(keys)) or any(key <= after for key in keys):
        raise RuntimeError("crawl_approval_page_unverified")
    return keys


async def crawl_approval_values(
    org: str,
    namespace: str,
    name: str,
    *,
    maximum: int,
    ch: _CHClient,
) -> list[dict[str, Any]]:
    if pg.enabled():
        rows = await pg_sources.crawl_approval_values(org, namespace, name, limit=maximum + 1)
        if len(rows) > maximum:
            raise RuntimeError("crawl_approval_history_bound")
        return rows
    rows = await ch.query_all(
        f"SELECT DISTINCT toString(source_id) AS source_id, approval_enc FROM {TABLE} "
        "WHERE org = {org:String} AND namespace = {ns:String} AND name = {name:String} "
        "AND credential_mode = 'crawl' AND approval_enc != '' LIMIT {limit:UInt32}",
        params={"org": org, "ns": namespace, "name": name, "limit": maximum + 1},
    )
    if len(rows) > maximum:
        raise RuntimeError("crawl_approval_history_bound")
    return rows


async def reseal_crawl_approval(
    org: str,
    namespace: str,
    source_id: str,
    before: str,
    after: str,
    *,
    ch: _CHClient,
) -> None:
    if pg.enabled():
        await pg_sources.reseal_crawl_approval(org, namespace, source_id, before, after)
        return
    where = (
        "org = {org:String} AND namespace = {ns:String} AND source_id = {id:String} "
        "AND credential_mode = 'crawl' AND approval_enc = {old:String}"
    )
    params = {"org": org, "ns": namespace, "id": source_id, "old": before, "new": after}
    await ch.execute(
        f"ALTER TABLE loom.knowledge_sources UPDATE approval_enc = {{new:String}} WHERE {where}",
        params=params,
        settings={"mutations_sync": 2},
    )
    residue = await ch.query_one(f"SELECT count() AS n FROM {TABLE} WHERE {where}", params=params)
    if residue is None or residue["n"]:
        raise RuntimeError("crawl_approval_reseal_residue")


async def crawl_history(
    org: str, *, maximum: int, ch: _CHClient | None = None
) -> list[KnowledgeSource]:
    """Raw registrations include retired sources and earlier names, not only FINAL rows."""
    if not isinstance(org, str) or not org or type(maximum) is not int or maximum <= 0:
        raise ValueError("crawl history scope refused")
    if pg.enabled():
        rows = await pg_sources.crawl_history(org, limit=maximum + 1)
    else:
        rows = await _crawl_history(org, maximum, ch)
    if len(rows) > maximum or any(
        row["org"] != org or row["credential_mode"] != "crawl" for row in rows
    ):
        raise RestoreRefused("crawl_history_unverified")
    return [_source(row) for row in rows]


async def _crawl_history(org: str, maximum: int, ch: _CHClient | None) -> list[dict[str, Any]]:
    with own_write_reads():
        return await (ch or _default_client()).query_all(
            f"SELECT DISTINCT {_HISTORY_COLUMNS} FROM {TABLE} WHERE org = {{org:String}} "
            "AND credential_mode = 'crawl' "
            "ORDER BY namespace, name, source_id, updated_at LIMIT {limit:UInt32}",
            params={"org": org, "limit": maximum + 1},
        )


async def crawl_orgs(*, maximum: int, ch: _CHClient) -> list[str]:
    """Every org with a crawl registration in raw history, retired ones included."""
    if maximum <= 0:
        raise RestoreRefused("crawl_restore_inventory_unverified")
    if pg.enabled():
        orgs = await pg_sources.crawl_orgs(limit=maximum + 1)
    else:
        with own_write_reads():
            rows = await ch.query_all(
                f"SELECT DISTINCT org FROM {TABLE} WHERE credential_mode = 'crawl' "
                "ORDER BY org LIMIT {limit:UInt32}",
                params={"limit": maximum + 1},
            )
        orgs = [row["org"] for row in rows]
    if (
        len(orgs) > maximum
        or orgs != sorted(set(orgs))
        or any(not isinstance(org, str) or not org or "\0" in org for org in orgs)
    ):
        raise RestoreRefused("crawl_restore_inventory_unverified")
    return orgs


async def invalidate_crawl_approvals(org: str, *, ch: _CHClient) -> None:
    """A restore never reactivates historical delegated source authority: every raw
    crawl version of the org loses its approval and generation."""
    if pg.enabled():
        await pg_sources.invalidate_crawl_approvals(org)
        return
    where = "org = {org:String} AND credential_mode = 'crawl'"
    stale = " AND (active OR approval_enc != '' OR crawl_generation != '')"
    await ch.execute(
        "ALTER TABLE loom.knowledge_sources UPDATE "
        f"active = 0, approval_enc = '', crawl_generation = '' WHERE {where}",
        params={"org": org},
        settings={"mutations_sync": 2},
    )
    residue = await ch.query_one(
        f"SELECT count() AS n FROM {TABLE} WHERE {where}{stale}", params={"org": org}
    )
    if residue is None or residue["n"]:
        raise RuntimeError("crawl_restore_approval_residue")


def _crawl_options(row: dict[str, Any]) -> dict[str, Any]:
    if row.get("credential_mode") != "crawl":
        return {}
    raw = str(row.get("options_json") or "{}")
    try:
        return Options.parse(json.loads(raw)).stored()
    except (ValueError, RecursionError):
        # A retired row holds none (this build's retirement writes {}, and an N-1 one the
        # column's default); crawl authority refuses a source whose options do not parse.
        return {}


def _source(row: dict[str, Any]) -> KnowledgeSource:
    created = row.get("created_at")
    updated = row.get("updated_at")
    legacy_kind = str(row.get("kind") or "")
    source_kind = str(row.get("source_kind") or "")
    kind = source_kind or legacy_kind
    mode = str(row.get("credential_mode") or "shared")
    raw_config = str(row.get("config_json") or "")
    raw_items = str(row.get("items_json") or "")
    # The raw columns, as WORKER_HISTORY tests them: the merged kind can hide a legacy mark.
    history: WorkerSourceHistory | None = None
    if worker_source_marker(source_kind, legacy_kind, mode):
        # Config and items stay empty; the raw bytes go into `WorkerSourceHistory`.
        config, items = {}, []
        options = str(row.get("options_json") or "")
        history = WorkerSourceHistory(legacy_kind, source_kind, raw_config, raw_items, options)
    else:
        legacy_config = json_object(raw_config)
        config = options_in(kind, legacy_config)
        # A row an older build wrote holds its items in its config alone.
        items = stored_items(raw_items) or items_from_config(kind, legacy_config)
    native = json_object(str(row.get("options_json") or "")) if history is None else {}
    return KnowledgeSource(
        org=str(row.get("org") or ""),
        namespace=str(row.get("namespace") or ""),
        name=str(row.get("name") or ""),
        kind=kind,
        source_id=str(row.get("source_id") or ""),
        config=config,
        items=items,
        worker_history=history,
        credential_enc=str(row.get("credential_enc") or ""),
        secret_enc=str(row.get("secret_enc") or ""),
        access=str(row.get("access") or NAMESPACE_ACCESS),
        credential_mode=mode,
        owner_subject=str(row.get("owner_subject") or ""),
        connection_id=str(row.get("connection_id") or ""),
        # A worker row's options are another build's bytes, kept only in its history.
        crawl_options={} if history is not None else _crawl_options(row),
        registrant_subject=str(row.get("registrant_subject") or ""),
        approval_enc=str(row.get("approval_enc") or ""),
        crawl_generation=str(row.get("crawl_generation") or ""),
        crawl_customer_id=str(row.get("crawl_customer_id") or ""),
        crawl_credential_hash=str(row.get("crawl_credential_hash") or ""),
        worker_subject=str(row.get("worker_subject") or ""),
        # Off only where a native row's options say so: a row without the key mines.
        mine_decisions=native.get("mine_decisions") is not False,
        repo=str(native.get("repo") or ""),
        created_by=str(row.get("created_by") or ""),
        active=bool(row.get("active")),
        pending_delete=bool(row.get("pending_delete")),
        created_at=created if isinstance(created, datetime) else None,
        updated_at=updated if isinstance(updated, datetime) else None,
        version=int(row.get("version") or 0),
    )


async def list_sources(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> list[KnowledgeSource]:
    """The namespace's active sources, by name."""
    if pg.enabled():
        return [_source(r) for r in await pg_sources.in_namespaces(org, [namespace], active=True)]
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_COLUMNS} FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND active "
        "ORDER BY name",
        params={"org": org, "ns": namespace},
    )
    return [_source(r) for r in rows]


async def reads_through(
    org: str, namespace: str, connection_ids: list[str], *, ch: _CHClient | None = None
) -> bool:
    """Whether an active source of the namespace reads through one of the connections."""
    if not connection_ids:
        return False
    if pg.enabled():
        return await pg_sources.reads_through(org, namespace, connection_ids)
    row = await (ch or _default_client()).query_one(
        f"SELECT 1 AS present FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND active "
        "AND connection_id IN {ids:Array(String)} LIMIT 1",
        params={"org": org, "ns": namespace, "ids": connection_ids},
    )
    return row is not None


async def sources_in(
    org: str, namespaces: list[str], *, ch: _CHClient | None = None
) -> list[tuple[str, str]]:
    """Every `(namespace, name)`, active or not, of `namespaces` the registry holds, sorted."""
    if not namespaces:
        return []
    if pg.enabled():
        return await pg_sources.names_in(org, namespaces)
    rows = await (ch or _default_client()).query_all(
        f"SELECT namespace, name FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace IN {names:Array(String)} "
        "ORDER BY namespace, name",
        params={"org": org, "names": namespaces},
    )
    return [(str(r["namespace"]), str(r["name"])) for r in rows]


async def active_sources_in(
    org: str, namespaces: list[str], *, ch: _CHClient | None = None
) -> list[KnowledgeSource]:
    """The active sources of `namespaces`, by namespace and name."""
    if not namespaces:
        return []
    if pg.enabled():
        return [_source(r) for r in await pg_sources.in_namespaces(org, namespaces, active=True)]
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_COLUMNS} FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace IN {names:Array(String)} AND active "
        "ORDER BY namespace, name",
        params={"org": org, "names": namespaces},
    )
    return [_source(r) for r in rows]


async def collection_sources(
    org: str, *, hidden: list[str], limit: int, ch: _CHClient | None = None
) -> list[tuple[str, str, str]]:
    """`(namespace, name, kind)` of at most `limit` active sources of the org's collections,
    personal ones and the `hidden` names aside, in `(namespace, name)` order. The kind is
    the one `knowledge.source.list` answers: `mcp` for a worker row."""
    if pg.enabled():
        rows = await pg_sources.collection_sources(
            org, collection=COLLECTION_PREFIX, personal=PERSONAL_PREFIX, hidden=hidden, limit=limit
        )
    else:
        rows = await _collection_sources(org, hidden, limit, ch)
    out = []
    for row in rows:
        legacy_kind, source_kind = str(row["kind"] or ""), str(row["source_kind"] or "")
        worker = worker_source_marker(source_kind, legacy_kind, str(row["credential_mode"] or ""))
        kind = "mcp" if worker else source_kind or legacy_kind
        out.append((str(row["namespace"]), str(row["name"]), kind))
    return out


async def _collection_sources(
    org: str, hidden: list[str], limit: int, ch: _CHClient | None
) -> list[dict[str, Any]]:
    not_hidden, bound = ch_params.none_of("namespace", hidden, "hidden")
    return await (ch or _default_client()).query_all(
        f"SELECT namespace, name, kind, source_kind, credential_mode FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND startsWith(namespace, {collection:String}) "
        "AND NOT startsWith(namespace, {personal:String}) AND active "
        f"AND {not_hidden} "
        "ORDER BY namespace, name LIMIT {lim:UInt32}",
        params={
            "org": org,
            "collection": COLLECTION_PREFIX,
            "personal": PERSONAL_PREFIX,
            **bound,
            "lim": limit,
        },
    )


async def connected_sources(
    org: str, subject: str, *, ch: _CHClient | None = None
) -> list[KnowledgeSource]:
    """Every native connected source the subject owns, including inactive rows whose
    cleanup may still be owed; worker-marked rows are left out."""
    if pg.enabled():
        limit = settings.knowledge_connected_registry_scan_limit
        rows = await pg_sources.connected_sources(org, subject, limit=limit + 1)
        if len(rows) > limit:
            raise RuntimeError("connected_source_owner_bound")
        return [_source(row) for row in rows]
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_COLUMNS} FROM {TABLE} FINAL WHERE org = {{org:String}} "
        "AND credential_mode = 'connected' AND owner_subject = {subject:String} "
        f"AND NOT {WORKER_HISTORY} ORDER BY namespace, name LIMIT {{limit:UInt64}}",
        params={
            "org": org,
            "subject": subject,
            "limit": settings.knowledge_connected_registry_scan_limit + 1,
        },
    )
    if len(rows) > settings.knowledge_connected_registry_scan_limit:
        raise RuntimeError("connected_source_owner_bound")
    return [_source(dict(row)) for row in rows]


async def all_active_sources(*, ch: _CHClient | None = None) -> list[KnowledgeSource]:
    """Every active source of every org, in (org, namespace, name) order: the sync
    worker's work list."""
    if pg.enabled():
        return [_source(r) for r in await pg_sources.rows("active")]
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_COLUMNS} FROM {TABLE} FINAL WHERE active ORDER BY org, namespace, name"
    )
    return [_source(r) for r in rows]


async def pending_delete_sources(*, ch: _CHClient | None = None) -> list[KnowledgeSource]:
    """Removed sources whose documents an admin asked to retire."""
    if pg.enabled():
        return [_source(r) for r in await pg_sources.rows("NOT active AND pending_delete")]
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_COLUMNS} FROM {TABLE} FINAL WHERE NOT active AND pending_delete "
        "ORDER BY org, namespace, name"
    )
    return [_source(r) for r in rows]


async def inactive_namespaces(
    pairs: list[tuple[str, str]], *, ch: _CHClient | None = None
) -> set[tuple[str, str]]:
    """The (org, namespace) pairs among `pairs` whose directory row is inactive."""
    if not pairs:
        return set()
    rows = await (ch or _default_client()).query_all(
        "SELECT org, namespace FROM loom.namespaces FINAL "
        "WHERE (org, namespace) IN {keys:Array(Tuple(String, String))} AND active = false",
        params={"keys": pairs},
    )
    return {(str(r["org"]), str(r["namespace"])) for r in rows}


class DirectoryRow(NamedTuple):
    """What a source's refusal reads of a namespace's directory row."""

    inactive: bool
    # Self-signup and agent sign-up write the namespace itself as its owner.
    claimed_at_signup: bool


async def directory_row(org: str, namespace: str, *, ch: _CHClient | None = None) -> DirectoryRow:
    """The namespace's directory row as a source's refusal reads it; no row is neither."""
    row = await (ch or _default_client()).query_one(
        "SELECT active, owner_email = namespace AS claimed FROM loom.namespaces FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} LIMIT 1",
        params={"org": org, "ns": namespace},
    )
    if row is None:
        return DirectoryRow(inactive=False, claimed_at_signup=False)
    active = bool(row["active"])
    return DirectoryRow(inactive=not active, claimed_at_signup=active and bool(row["claimed"]))


async def get_source(
    org: str, namespace: str, name: str, *, ch: _CHClient | None = None
) -> KnowledgeSource | None:
    """The active source of that name, or None."""
    if pg.enabled():
        found = await pg_sources.by_key(org, namespace, name, active=True)
        return _source(found) if found else None
    row = await (ch or _default_client()).query_one(
        f"SELECT {_COLUMNS} FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND name = {name:String} "
        "AND active LIMIT 1",
        params={"org": org, "ns": namespace, "name": name},
    )
    return _source(row) if row else None


async def latest_source(
    org: str, namespace: str, name: str, *, ch: _CHClient | None = None
) -> KnowledgeSource | None:
    """The latest row of that name, active or not, or None."""
    if pg.enabled():
        found = await pg_sources.by_key(org, namespace, name, active=False)
        return _source(found) if found else None
    row = await (ch or _default_client()).query_one(
        f"SELECT {_COLUMNS} FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND name = {name:String} "
        "LIMIT 1",
        params={"org": org, "ns": namespace, "name": name},
    )
    return _source(row) if row else None


async def active_count(
    org: str,
    namespace: str,
    *,
    connected: bool = False,
    owner_subject: str = "",
    ch: _CHClient | None = None,
) -> int:
    """The namespace's active sources of one quota class: with `connected`, the sources on a
    person's own account, connected and worker sources alike; otherwise the rest, a
    source assigned to a worker subject among them, which has no owner."""
    if pg.enabled():
        return await pg_sources.active_count(
            org, namespace, connected=connected, owner_subject=owner_subject
        )
    row = await (ch or _default_client()).query_one(
        f"SELECT count() AS n FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND active "
        "AND (credential_mode IN ('connected', 'worker') AND owner_subject != '') "
        "= {connected:Bool} "
        "AND ({owner:String} = '' OR owner_subject = {owner:String})",
        params={"org": org, "ns": namespace, "connected": connected, "owner": owner_subject},
    )
    return int((row or {}).get("n") or 0)


async def connected_owner_namespaces(
    org: str, subject: str, kind: str, *, ch: _CHClient | None = None
) -> list[str]:
    """Include historical bindings hidden by a newer source of a different owner. In
    Postgres mode the frozen ClickHouse rows' namespaces are listed too (the module
    docstring)."""
    maximum = settings.knowledge_connected_registry_scan_limit
    rows = await (ch or _default_client()).query_all(
        f"SELECT DISTINCT namespace FROM {TABLE} "
        "WHERE org = {org:String} AND owner_subject = {owner:String} "
        f"AND {NATIVE_ACCOUNT_BINDING} ORDER BY namespace LIMIT {{limit:UInt64}}",
        params={"org": org, "owner": subject, "kind": kind, "limit": maximum + 1},
    )
    names = [str(row["namespace"]) for row in rows]
    if pg.enabled():
        held = await pg_sources.connected_owner_namespaces(org, subject, kind, limit=maximum + 1)
        names = sorted({*names, *held})
    if len(names) > maximum:
        raise RuntimeError("connected_source_owner_bound")
    return names


async def erase_connected_owner(
    org: str, namespace: str, subject: str, kind: str, *, ch: _CHClient | None = None
) -> None:
    """The caller holds the stopped account and this namespace's source lease. In
    Postgres mode the Postgres rows go first, then main's delete of the ClickHouse rows the
    first boot copied."""
    if pg.enabled():
        await pg_sources.erase_connected_owner(org, namespace, subject, kind)
    await (ch or _default_client()).execute(
        f"DELETE FROM {TABLE} WHERE org = {{org:String}} AND namespace = {{ns:String}} "
        f"AND owner_subject = {{owner:String}} AND {NATIVE_ACCOUNT_BINDING}",
        params={"org": org, "ns": namespace, "owner": subject, "kind": kind},
        settings={"lightweight_deletes_sync": 2},
    )


async def worker_owner_namespaces(
    org: str, subject: str, *, before: int | None, ch: _CHClient | None = None
) -> list[str]:
    """The namespaces holding a raw worker row `worker_owner_rows(before)` matches,
    read with sequential consistency so a row written on another replica is found. In
    Postgres mode the frozen ClickHouse rows' namespaces are listed too (the module
    docstring)."""
    maximum = settings.knowledge_connected_registry_scan_limit
    with sequential_reads():
        rows = await (ch or _default_client()).query_all(
            f"SELECT DISTINCT namespace FROM {TABLE} WHERE {worker_owner_rows(before)} "
            "ORDER BY namespace LIMIT {limit:UInt64}",
            params={"org": org, "owner": subject, "before": before, "limit": maximum + 1},
        )
    names = [str(row["namespace"]) for row in rows]
    if pg.enabled():
        held = await pg_sources.worker_owner_namespaces(
            org, subject, before=before, limit=maximum + 1
        )
        names = sorted({*names, *held})
    if len(names) > maximum:
        raise RuntimeError("worker_source_owner_bound")
    return names


async def worker_owner_sources(
    org: str, namespace: str, subject: str, *, before: int | None, ch: _CHClient | None = None
) -> list[KnowledgeSource]:
    """Each distinct registration, by name and id, among the namespace's raw worker rows
    `worker_owner_rows(before)` matches: what retirement needs to find its copies. In
    Postgres mode the frozen ClickHouse rows' registrations are listed too (the module
    docstring)."""
    rows = await _worker_owner_sources(org, namespace, subject, before, ch)
    pairs = [(str(row["name"]), str(row["source_id"])) for row in rows]
    if pg.enabled():
        held = await pg_sources.worker_owner_sources(org, namespace, subject, before=before)
        pairs = sorted({*pairs, *held})
    return [
        KnowledgeSource(
            org=org,
            namespace=namespace,
            name=name,
            kind="mcp",
            source_id=source_id,
            access=MIRRORED_ACCESS,
            credential_mode="worker",
            owner_subject=subject,
            active=False,
        )
        for name, source_id in pairs
    ]


async def _worker_owner_sources(
    org: str, namespace: str, subject: str, before: int | None, ch: _CHClient | None
) -> list[dict[str, Any]]:
    with sequential_reads():
        return await (ch or _default_client()).query_all(
            "SELECT DISTINCT name, toString(source_id) AS source_id "
            f"FROM {TABLE} WHERE namespace = {{ns:String}} AND {worker_owner_rows(before)} "
            "ORDER BY name, source_id",
            params={"org": org, "ns": namespace, "owner": subject, "before": before},
        )


async def erase_worker_owner(
    org: str, namespace: str, subject: str, *, before: int | None, ch: _CHClient | None = None
) -> None:
    """Delete every raw version of the owner's worker rows in the namespace that
    `worker_owner_rows(before)` matches. The caller holds this namespace's source lease,
    after the owner's Postgres worker rows are gone. In Postgres mode the registry's
    Postgres rows go first, then main's delete of the ClickHouse rows the first boot
    copied."""
    if pg.enabled():
        await pg_sources.erase_worker_owner(org, namespace, subject, before=before)
    await (ch or _default_client()).execute(
        f"DELETE FROM {TABLE} WHERE namespace = {{ns:String}} AND {worker_owner_rows(before)}",
        params={"org": org, "ns": namespace, "owner": subject, "before": before},
        settings={"lightweight_deletes_sync": 2},
    )


def _history_columns(src: KnowledgeSource, history: WorkerSourceHistory) -> dict[str, str]:
    """A worker row's raw columns, its history unchanged except a crawl row's selected
    addresses, which retirement clears as it does a native crawl's."""
    return {
        "kind": history.legacy_kind,
        "source_kind": history.source_kind,
        "config_json": history.config_json,
        "items_json": history.items_json,
        "options_json": "{}" if src.credential_mode == "crawl" else history.options_json,
    }


def _raw_columns(src: KnowledgeSource) -> dict[str, str]:
    """The columns whose bytes another build may own. A worker row is written here only
    inactive; `insert_worker_registration` and `insert_assigned_source` write the
    active ones."""
    if is_worker_source(src):
        history = src.worker_history
        if src.active or history is None:
            raise ValueError("only inactive worker source history may be written")
        return _history_columns(src, history)
    # A live crawl source's options are written strictly; retirement and restore write a
    # retired one with none.
    retired_without = not src.active and not src.crawl_options
    stored = (
        Options.parse(src.crawl_options).stored()
        if src.credential_mode == "crawl" and not retired_without
        else {}
    )
    if src.credential_mode != "crawl":
        # A crawl source's options are its selectors alone: it is mirrored, never mined
        # or tagged.
        stored = {
            **({"mine_decisions": False} if not src.mine_decisions else {}),
            **({"repo": src.repo} if src.repo else {}),
        }
    return {
        "kind": src.kind if id_list_config(src) is not None else "",
        "source_kind": src.kind,
        "config_json": json.dumps(stored_config(src), sort_keys=True),
        "items_json": json.dumps(src.items, sort_keys=True),
        "options_json": json.dumps(stored, sort_keys=True, separators=(",", ":")),
    }


async def insert_source(src: KnowledgeSource, *, ch: _CHClient | None = None) -> None:
    """Write `src` as a new full version row; `created_at` is carried forward. The
    version is left to the column's DEFAULT, the ClickHouse servers' clocks, not the
    writing replica's: the lease-serialized writes stay ordered while those clocks
    differ by less than the lease's handoff between writes."""
    await _insert(src, _raw_columns(src), ch=ch)


async def insert_worker_registration(src: KnowledgeSource, *, ch: _CHClient | None = None) -> None:
    """Write a new worker source registration: the only active worker row any path
    writes, and only one that decodes as a current registration. Every other write of a
    worker row goes through `insert_source`, which writes it inactive."""
    history = src.worker_history
    if not src.active or history is None:
        raise ValueError("only an active worker source registration may be written here")
    # Raises WorkerSourceRefused, a ValueError, for anything but a current registration.
    decode_worker_source(src)
    await _insert(src, _history_columns(src, history), ch=ch)


async def insert_assigned_source(src: KnowledgeSource, *, ch: _CHClient | None = None) -> None:
    """Write a source assigned to a worker subject, new or changed: the only writer of an
    active assigned row, and only of one that decodes as a current assignment."""
    history = src.worker_history
    if not src.active or history is None:
        raise ValueError("only an active assigned source may be written here")
    # Raises AssignedSourceRefused, a ValueError, for anything but a current assignment.
    decode_assigned_source(src)
    await _insert(src, _history_columns(src, history), ch=ch)


async def is_agent_home(
    org: str, namespace: str, *, tag: str, agent: str, ch: _CHClient | None = None
) -> bool:
    """Whether the namespace's directory row is active, carries `tag` and names `agent`
    as its owner: the row `auth.agents.ensure_namespace` writes for an agent's own
    namespace."""
    row = await (ch or _default_client()).query_one(
        "SELECT 1 AS x FROM loom.namespaces FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND active "
        "AND has(tags, {tag:String}) AND owner_email = {agent:String} LIMIT 1",
        params={"org": org, "ns": namespace, "tag": tag, "agent": agent},
    )
    return row is not None


async def trust_made(
    org: str, namespace: str, *, prefix: str, claim_tag: str, ch: _CHClient | None = None
) -> bool:
    """Whether the namespace's directory row, active or released, carries a tag that
    starts with `prefix` and is not `claim_tag`: the mark a workload trust leaves on
    each agent's own namespace (`auth.agents.tag`), which no caller can set. An agent
    claim's mark starts the same way and names no trust."""
    row = await (ch or _default_client()).query_one(
        "SELECT 1 AS x FROM loom.namespaces FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "AND arrayExists(t -> startsWith(t, {prefix:String}) AND t != {claim:String}, tags) "
        "LIMIT 1",
        params={"org": org, "ns": namespace, "prefix": prefix, "claim": claim_tag},
    )
    return row is not None


async def lent_by(org: str, namespace: str, subject: str, *, ch: _CHClient | None = None) -> bool:
    """Whether the namespace holds a live grant `subject` made to another subject
    (`grants.share_agent` writes the lending agent as `granted_by`). The admin grant an
    agent's own namespace starts with names the agent on both sides and is no share."""
    row = await (ch or _default_client()).query_one(
        "SELECT 1 AS x FROM loom.namespace_grants FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        f"AND granted_by = {{by:String}} AND subject != {{by:String}} AND {LIVE_GRANT} LIMIT 1",
        params={"org": org, "ns": namespace, "by": subject},
    )
    return row is not None


async def holds_assigned(org: str, namespace: str, *, ch: _CHClient | None = None) -> bool:
    """Whether the namespace holds an active source assigned to a worker subject."""
    if pg.enabled():
        return await pg_sources.holds_assigned(org, namespace)
    row = await (ch or _default_client()).query_one(
        f"SELECT 1 AS x FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND active "
        f"AND credential_mode = 'worker' AND access = '{NAMESPACE_ACCESS}' "
        "AND worker_subject != '' LIMIT 1",
        params={"org": org, "ns": namespace},
    )
    return row is not None


class AssignedStamp(NamedTuple):
    """An active assigned source as the check of its copies' freshness reads it: its
    key, its id and when it was created."""

    namespace: str
    name: str
    source_id: str
    created_at: datetime


async def assigned_in(
    org: str, namespaces: list[str], *, limit: int, ch: _CHClient | None = None
) -> list[AssignedStamp]:
    """The active sources assigned to a worker subject in `namespaces` of `org`, by
    namespace and name, `limit` at most: a read on the sorting key prefix
    `(org, namespace)`, under the predicate of `holds_assigned`. One statement for the
    names one parameter carries (`ch_params`), and one more for each further such list."""
    if pg.enabled():
        rows = await pg_sources.assigned_in(org, namespaces, limit=limit)
    else:
        rows = await _assigned_in(org, namespaces, limit, ch)
    return [
        AssignedStamp(
            str(r["namespace"]), str(r["name"]), str(r["source_id"]), as_aware_utc(r["created_at"])
        )
        for r in rows
    ]


async def _assigned_in(
    org: str, namespaces: list[str], limit: int, ch: _CHClient | None
) -> list[dict[str, Any]]:
    client = ch or _default_client()
    rows: list[dict[str, Any]] = []
    for names in ch_params.chunks(namespaces):
        rows += await client.query_all(
            "SELECT namespace, name, toString(source_id) AS source_id, created_at "
            f"FROM {TABLE} FINAL "
            "WHERE org = {org:String} AND namespace IN {names:Array(String)} AND active "
            f"AND credential_mode = 'worker' AND access = '{NAMESPACE_ACCESS}' "
            "AND worker_subject != '' ORDER BY namespace, name LIMIT {limit:UInt32}",
            params={"org": org, "names": names, "limit": limit - len(rows)},
        )
        if len(rows) >= limit:
            break
    return rows


async def assigned_to(
    org: str, namespace: str, subject: str, *, limit: int, ch: _CHClient | None = None
) -> list[KnowledgeSource]:
    """The namespace's active sources assigned to the worker subject `subject`, by name,
    `limit` at most: one read of the namespace's key range."""
    if pg.enabled():
        found = await pg_sources.assigned_to(org, namespace, subject, limit=limit)
        return [_source(r) for r in found]
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_COLUMNS} FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND active "
        f"AND credential_mode = 'worker' AND access = '{NAMESPACE_ACCESS}' "
        "AND worker_subject = {subject:String} AND worker_subject != '' "
        "ORDER BY name LIMIT {limit:UInt32}",
        params={"org": org, "ns": namespace, "subject": subject, "limit": limit},
    )
    return [_source(r) for r in rows]


# Sources one worker subject is offered across an org: a subject serves no more, and
# further sources take another subject.
SUBJECT_SOURCES_MAX = 2000  # not a setting: a bound on one statement


class SubjectSource(NamedTuple):
    """An active source assigned to a worker subject as that subject's poll reads it:
    its key, its row version, its registration without its items, and its id."""

    namespace: str
    name: str
    version: int
    config_json: str
    source_id: str


async def assigned_across(
    org: str, subject: str, *, ch: _CHClient | None = None
) -> list[SubjectSource]:
    """The org's active sources assigned to the worker subject `subject`, whichever
    namespace holds them, by namespace and name, SUBJECT_SOURCES_MAX at most: the poll of
    a subject with no namespace of its own. One read on the sorting key prefix `org`
    that answers only rows naming `subject`, and never their items."""
    if pg.enabled():
        rows = await pg_sources.assigned_across(org, subject, limit=SUBJECT_SOURCES_MAX)
    else:
        rows = await _assigned_across(org, subject, ch)
    return [
        SubjectSource(
            str(r["namespace"]),
            str(r["name"]),
            int(r["version"]),
            str(r["config_json"] or ""),
            str(r["source_id"]),
        )
        for r in rows
    ]


async def _assigned_across(org: str, subject: str, ch: _CHClient | None) -> list[dict[str, Any]]:
    return await (ch or _default_client()).query_all(
        "SELECT namespace, name, version, config_json, toString(source_id) AS source_id "
        f"FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND active "
        f"AND credential_mode = 'worker' AND access = '{NAMESPACE_ACCESS}' "
        "AND worker_subject = {subject:String} AND worker_subject != '' "
        f"ORDER BY namespace, name LIMIT {SUBJECT_SOURCES_MAX}",
        params={"org": org, "subject": subject},
    )


# Rows one scan of the assigned sources returns; the scan resumes past the last.
ASSIGNED_PAGE_SIZE = 1000  # not a setting: a bound on one statement


class AssignedRow(NamedTuple):
    """An active assigned source as the copy age scan reads it: its identity, when it
    was created, its org's SHA-256 in hex, which the scan orders and resumes by (an org
    is up to 2,048 bytes, a worker's resume cursor 512 characters), and whether its
    assignment is paused."""

    org: str
    namespace: str
    name: str
    source_id: str
    created_at: datetime
    org_cursor: str
    paused: bool


async def assigned_sources_page(
    after: tuple[str, str, str], *, ch: _CHClient | None = None
) -> list[AssignedRow]:
    """The active sources assigned to a worker subject, of every org, past `after` (an
    org's hash, a namespace, a name) in that order, ASSIGNED_PAGE_SIZE at most: the
    retirement worker's discovery, which reads the assignment's pause flag and no other
    part of the config, no item and no subject."""
    if pg.enabled():
        found = await pg_sources.assigned_page(after, limit=ASSIGNED_PAGE_SIZE)
        rows = [{**r, "paused": _paused(str(r["config_json"]))} for r in found]
    else:
        rows = await _assigned_sources_page(after, ch)
    return [
        AssignedRow(
            str(r["org"]),
            str(r["namespace"]),
            str(r["name"]),
            str(r["source_id"]),
            as_aware_utc(r["created_at"]),
            str(r["org_cursor"]),
            bool(r["paused"]),
        )
        for r in rows
    ]


def _paused(config_json: str) -> bool:
    """The assignment's pause flag, as ClickHouse reads it:
    `JSONExtractBool(JSONExtractString(config_json, ASSIGNMENT), 'paused')`."""
    try:
        outer = json.loads(config_json)
        inner = json.loads(outer[ASSIGNMENT]) if isinstance(outer, dict) else None
    except (ValueError, KeyError, TypeError, RecursionError):
        return False
    return isinstance(inner, dict) and inner.get("paused") is True


async def _assigned_sources_page(
    after: tuple[str, str, str], ch: _CHClient | None
) -> list[dict[str, Any]]:
    return await (ch or _default_client()).query_all(
        "SELECT org, namespace, name, source_id, created_at, hex(SHA256(org)) AS org_cursor, "
        "JSONExtractBool(JSONExtractString(config_json, {key:String}), 'paused') AS paused "
        f"FROM {TABLE} FINAL "
        f"WHERE active AND credential_mode = 'worker' AND access = '{NAMESPACE_ACCESS}' "
        "AND worker_subject != '' "
        "AND (org_cursor, namespace, name) > ({org_hash:String}, {ns:String}, {name:String}) "
        f"ORDER BY org_cursor, namespace, name LIMIT {ASSIGNED_PAGE_SIZE}",
        params={"org_hash": after[0], "ns": after[1], "name": after[2], "key": ASSIGNMENT},
    )


async def turn_holder(lease_name: str, *, ch: _CHClient | None = None) -> leases.HolderRow | None:
    """Who holds a source's turn lease (`domain.turn_lease_name`), since when, and whether
    the hold has lapsed, on the lease store's clock; None when nobody holds it."""
    return await leases.holder_row(lease_name, ch=ch)


async def release_turn(lease_name: str, holder: str, *, ch: _CHClient | None = None) -> None:
    """Delete a source's turn lease while `holder` holds it: a turn a worker subject
    claimed is released by a later request, which holds no `Lease` of it."""
    await leases.release_as(lease_name, holder, ch=ch)


async def _insert(src: KnowledgeSource, raw: dict[str, str], *, ch: _CHClient | None) -> None:
    row = _row(src, raw)
    if pg.enabled():
        await pg_sources.upsert(row)
        return
    await (ch or _default_client()).insert(TABLE, [row])


def _row(src: KnowledgeSource, raw: dict[str, str]) -> dict[str, Any]:
    now = naive_utc_now_seconds()
    return {
        "org": src.org,
        "namespace": src.namespace,
        "name": src.name,
        "source_id": src.source_id,
        **raw,
        "credential_enc": src.credential_enc,
        "secret_enc": src.secret_enc,
        "access": src.access,
        "credential_mode": src.credential_mode,
        "owner_subject": src.owner_subject,
        "connection_id": src.connection_id,
        "registrant_subject": src.registrant_subject,
        "approval_enc": src.approval_enc,
        "crawl_generation": src.crawl_generation,
        "crawl_customer_id": src.crawl_customer_id,
        "crawl_credential_hash": src.crawl_credential_hash,
        "worker_subject": src.worker_subject,
        "created_by": src.created_by,
        "active": src.active,
        "pending_delete": src.pending_delete,
        "created_at": src.created_at or now,
        "updated_at": now,
    }


async def retire_frozen(org: str, namespaces: list[str], *, ch: _CHClient | None = None) -> int:
    """In Postgres mode, the namespace erasure's ClickHouse leg: each row of `namespaces`
    the first boot copied into Postgres and left here that is still active or holds a
    credential, written retired (`domain.retired`) as on a ClickHouse-only deployment, so a
    Postgres restore that copies them again finds them retired. How many."""
    if not namespaces:
        return 0
    client = ch or _default_client()
    rows = await client.query_all(
        f"SELECT {_COLUMNS} FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace IN {names:Array(String)} "
        "AND (active OR credential_enc != '' OR secret_enc != '' OR approval_enc != '')",
        params={"org": org, "names": namespaces},
    )
    written = []
    for row in rows:
        src = retired(_source(row), bool(row.get("pending_delete")))
        written.append(_row(src, _raw_columns(src)))
    if written:
        await client.insert(TABLE, written)
    return len(written)


async def read_states(
    org: str,
    namespace: str,
    sources: Mapping[str, str],
    *,
    maps: bool = False,
    entries: Mapping[str, Mapping[str, Collection[str]]] | None = None,
    ch: _CHClient | None = None,
) -> dict[str, dict[str, str]]:
    """{name: {state_value, detail}} of the sources that have a sync state, `sources`
    being {name: source id}. In Postgres mode a state written for another source id is
    none, and `detail` holds the maps keyed by document (`DOCUMENT_MAPS`) only with
    `maps`, or the entries `entries` names ({name: {map: keys}}); a read that feeds a
    write of the state passes `maps`, or the write would drop them. ClickHouse-only
    ignores the ids, `maps` and `entries`: its rows carry every field."""
    if not sources:
        return {}
    if pg.enabled():
        states = await _pg_states(
            [(org, namespace, name, source_id) for name, source_id in sources.items()],
            maps=maps,
            entries=entries,
        )
        return {name: state for (_, _, name), state in states.items()}
    keys = {state_key(n): n for n in sources}
    rows = await (ch or _default_client()).query_all(
        f"SELECT state_key, state_value, detail FROM {STATE_TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "AND state_key IN {keys:Array(String)}",
        params={"org": org, "ns": namespace, "keys": list(keys)},
    )
    return {
        keys[str(r["state_key"])]: {
            "state_value": str(r.get("state_value") or ""),
            "detail": str(r.get("detail") or ""),
        }
        for r in rows
    }


async def read_states_by_id(
    org: str,
    namespace: str,
    sources: Collection[tuple[str, str]],
    *,
    entries: Mapping[str, Mapping[str, Collection[str]]] | None = None,
) -> dict[tuple[str, str], dict[str, str]]:
    """{(name, source id): {state_value, detail}} of the `sources` pairs that have a sync
    state, as `read_states` reads them, where a name may come with more than one id. In
    Postgres mode a state is read for the id it was written for, so each further id of a
    name takes one more read; ClickHouse-only keeps one state a name, which one read
    serves to each of its ids."""
    if not pg.enabled():
        states = await read_states(org, namespace, dict(sources), entries=entries)
        return {(name, sid): states[name] for name, sid in sources if name in states}
    rounds: list[dict[str, str]] = []
    for name, source_id in sorted(sources):
        free = next((r for r in rounds if name not in r), None)
        if free is None:
            free = {}
            rounds.append(free)
        free[name] = source_id
    found: dict[tuple[str, str], dict[str, str]] = {}
    for asked in rounds:
        states = await read_states(org, namespace, asked, entries=entries)
        found |= {(name, sid): states[name] for name, sid in asked.items() if name in states}
    return found


async def read_states_of(
    org: str,
    sources: Mapping[tuple[str, str], str],
    *,
    maps: bool = False,
    ch: _CHClient | None = None,
) -> dict[tuple[str, str], dict[str, str]]:
    """{(namespace, name): {state_value, detail}} of the sources of `org` that have a sync
    state, `sources` being {(namespace, name): source id}, as `read_states` reads them:
    one statement for sources that span namespaces. On ClickHouse it reads the sorting
    key `(org, namespace, state_key)`, one more statement for each further list of keys
    one parameter carries (`ch_params`)."""
    if not sources:
        return {}
    if pg.enabled():
        states = await _pg_states(
            [(org, ns, name, source_id) for (ns, name), source_id in sources.items()], maps=maps
        )
        return {(ns, name): state for (_, ns, name), state in states.items()}
    keys = {(namespace, state_key(name)): (namespace, name) for namespace, name in sources}
    client = ch or _default_client()
    rows: list[dict[str, Any]] = []
    for some in ch_params.chunks(list(keys)):
        rows += await client.query_all(
            f"SELECT namespace, state_key, state_value, detail FROM {STATE_TABLE} FINAL "
            "WHERE org = {org:String} "
            "AND (namespace, state_key) IN {keys:Array(Tuple(String, String))}",
            params={"org": org, "keys": some},
        )
    return {
        keys[(str(r["namespace"]), str(r["state_key"]))]: {
            "state_value": str(r.get("state_value") or ""),
            "detail": str(r.get("detail") or ""),
        }
        for r in rows
    }


# Keys one Postgres read of the sync pass binds.
STATES_PAGE = 10_000  # not a setting: a bound on one statement


async def read_states_across(
    sources: Mapping[tuple[str, str, str], str], *, maps: bool = False
) -> dict[tuple[str, str, str], dict[str, str]]:
    """{(org, namespace, name): {state_value, detail}} of sources of any org, `sources`
    being {(org, namespace, name): source id}, as `read_states` reads them: the sync
    pass's read. In Postgres mode one statement each STATES_PAGE keys; on ClickHouse one
    `read_states` a namespace, in turn."""
    out: dict[tuple[str, str, str], dict[str, str]] = {}
    if pg.enabled():
        keys = [(org, ns, name, source_id) for (org, ns, name), source_id in sources.items()]
        for start in range(0, len(keys), STATES_PAGE):
            out |= await _pg_states(keys[start : start + STATES_PAGE], maps=maps)
        return out
    by_namespace: dict[tuple[str, str], dict[str, str]] = {}
    for (org, ns, name), source_id in sources.items():
        by_namespace.setdefault((org, ns), {})[name] = source_id
    for (org, ns), names in sorted(by_namespace.items()):
        for name, state in (await read_states(org, ns, names)).items():
            out[(org, ns, name)] = state
    return out


# The team id of each Slack source of a namespace, active or removed, in the two places
# `slack_sources.config_of` reads it: the registry row's config, and the copy in its sync
# state, which an older build's rewrite of the row leaves in place. Only a Slack source
# holds either key, so neither leg names a kind.
_ROW_TEAMS = (
    f"SELECT JSONExtractString(config_json, 'team_id') AS team_id FROM {TABLE} FINAL "
    "WHERE org = {org:String} AND namespace = {ns:String}"
)
_STATE_TEAMS = (
    f"SELECT JSONExtractString(detail, 'slack_config', 'team_id') AS team_id "
    f"FROM {STATE_TABLE} FINAL "
    "WHERE org = {org:String} AND namespace = {ns:String} AND startsWith(state_key, {p:String})"
)


async def slack_team_ids(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> tuple[str, ...]:
    """The distinct team ids of the namespace's Slack sources, sorted, MAX_SLACK_TEAMS at
    most: a source's row's and its sync state's copy, the empty one left out. On ClickHouse
    one statement over both tables, each leg on its sorting-key prefix; the prefix's colon
    keeps out the governance, exclusions and retirement rows. In Postgres mode the copies
    are read from the namespace's heads of loom.cursors."""
    params: dict[str, Any] = {"org": org, "ns": namespace, "lim": MAX_SLACK_TEAMS}
    legs = _ROW_TEAMS
    if not pg.enabled():
        legs += f" UNION ALL {_STATE_TEAMS}"
        params["p"] = STATE_KEY_PREFIX
    rows = await (ch or _default_client()).query_all(
        f"SELECT DISTINCT team_id FROM ({legs}) WHERE team_id != '' "
        "ORDER BY team_id LIMIT {lim:UInt32}",
        params=params,
    )
    teams = {str(r["team_id"]) for r in rows}
    if pg.enabled():
        await pg_cursors.require_done(SYNC_STATE_COPY)
        details = await pg_cursors.details(SYNC_STATE_CONSUMER, org, namespace)
        teams.update(map(_state_team, details))
    return tuple(sorted(teams - {""})[:MAX_SLACK_TEAMS])


def _state_team(detail: str) -> str:
    """The team id of a sync state's `slack_config` copy; '' when it holds none."""
    copy = json_object(detail).get("slack_config")
    team = copy.get("team_id") if isinstance(copy, dict) else None
    return team if isinstance(team, str) else ""


async def _pg_states(
    keys: list[tuple[str, str, str, str]],
    *,
    maps: bool,
    entries: Mapping[str, Mapping[str, Collection[str]]] | None = None,
) -> dict[tuple[str, str, str], dict[str, str]]:
    """The heads of `keys` ((org, namespace, scope, source id)) with the members the read
    asks for spliced into their detail, by (org, namespace, scope)."""
    await pg_cursors.require_done(SYNC_STATE_COPY)
    # No Postgres row holds a key it cannot store.
    heads = await pg_cursors.get_many(
        SYNC_STATE_CONSUMER, [k for k in keys if not pg.unstorable(k)]
    )
    held: dict[tuple[str, str, str], list[tuple[str, str]]] = {}
    if maps:
        for h in heads:
            key = (h.org, h.namespace, h.scope)
            held[key] = await pg_cursors.members(SYNC_STATE_CONSUMER, *key)
    elif entries:
        wanted = [
            (h.org, h.namespace, h.scope, name, member_entry(k))
            for h in heads
            for name, named in (entries.get(h.scope) or {}).items()
            for k in named
        ]
        for m in await pg_cursors.entries(SYNC_STATE_CONSUMER, wanted):
            held.setdefault((m.org, m.namespace, m.scope), []).append((m.map, m.member))
    return {
        (h.org, h.namespace, h.scope): {
            "state_value": h.value,
            "detail": spliced(h.detail, held.get((h.org, h.namespace, h.scope), [])),
        }
        for h in heads
    }


def member_entry(key: Any) -> str:
    """The `entry` of a map's entry in loom.cursor_entries: the hex SHA-256 of its JSON key
    text, a fixed 64 bytes whatever the length of the address it names."""
    return hashlib.sha256(_key_text(key).encode()).hexdigest()


def _key_text(key: Any) -> str:
    # A key json.dumps would write as text: a str as it is, anything else as its JSON.
    return json.dumps(key if isinstance(key, str) else json.dumps(key))


def state_row(source_id: str, state_value: str, detail: dict[str, Any]) -> pg_cursors.Row:
    """A sync state as a loom.cursors row: each map keyed by document (`DOCUMENT_MAPS`)
    that holds an object goes to the members, one an entry, and the rest to `detail` as
    the ASCII JSON text ClickHouse stores; the typed columns are read from `detail` here,
    so Postgres parses no JSON. An empty map writes no member and reads back absent."""
    members: dict[str, dict[str, str]] = {}
    rest: dict[str, Any] = {}
    for name, value in detail.items():
        if name in DOCUMENT_MAPS and isinstance(value, dict):
            members[name] = {
                member_entry(k): f"{_key_text(k)}:{json.dumps(v, sort_keys=True)}"
                for k, v in value.items()
            }
        else:
            rest[name] = value
    status = detail.get("status")
    return pg_cursors.Row(
        source_id=source_id,
        # A stamp is an RFC 3339 time or ''; one Postgres cannot store lists in full next.
        value="" if pg.unstorable(state_value) else state_value,
        detail=json.dumps(rest, sort_keys=True),
        status=status if isinstance(status, str) and not pg.unstorable(status) else "",
        last_synced_at=_synced_at(detail.get("last_synced_at")),
        verified_gap_s=_gap(detail.get("verified_gap_s")),
        members={name: held for name, held in members.items() if held},
    )


def _synced_at(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        at = datetime.fromisoformat(value)
    except ValueError:
        return None
    return as_aware_utc(at)


def _gap(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool) and 0 <= value < 2**63:
        return value
    return None


def spliced(detail: str, members: list[tuple[str, str]]) -> str:
    """`detail` with `members` ((map, member text)) as its maps, one JSON object text
    built with no parse; `detail` as stored when there are none."""
    if not members:
        return detail
    maps: dict[str, list[str]] = {}
    for name, text in members:
        maps.setdefault(name, []).append(text)
    parts = ", ".join(f"{json.dumps(name)}: {{{', '.join(texts)}}}" for name, texts in maps.items())
    body = detail.strip()
    if body in ("", "{}"):
        return "{" + parts + "}"
    return f"{body[:-1]}, {parts}}}"


class GapSource(NamedTuple):
    """An active assigned source and the seconds between its last two verified turns."""

    org: str
    namespace: str
    name: str
    gap_seconds: int


# The active sources assigned to a worker subject, of every org.
_ASSIGNED_WHERE = (
    f"active AND credential_mode = 'worker' AND access = '{NAMESPACE_ACCESS}' "
    "AND worker_subject != ''"
)


async def sources_with_gap_above(
    bound: int, *, limit: int, ch: _CHClient | None = None
) -> tuple[int, list[GapSource]]:
    """How many active sources assigned to a worker subject, of every org, hold a gap
    between their last two verified turns (`verified_gap_s` of the sync state) above
    `bound` seconds, and `limit` of them in the order of org, namespace and name. On
    ClickHouse one statement: the registry's active assignments select their state rows
    by the state table's sorting key `(org, namespace, state_key)`, so what it reads
    follows the assigned sources and not the rows the state table holds. In Postgres mode
    one statement joins the registry's active assignments to their heads. A source whose
    state holds no gap is left out."""
    if pg.enabled():
        await pg_cursors.require_done(SYNC_STATE_COPY)
        found, gaps = await pg_sources.gap_above(SYNC_STATE_CONSUMER, bound, limit=limit)
        return found, [GapSource(*gap) for gap in gaps]
    rows = await (ch or _default_client()).query_all(
        "SELECT org, namespace, substring(state_key, {start:UInt64}) AS source_name, "
        "JSONExtractUInt(detail, 'verified_gap_s') AS gap, count() OVER () AS found "
        f"FROM {STATE_TABLE} FINAL "
        "WHERE (org, namespace, state_key) IN ("
        "SELECT org, namespace, concat({prefix:String}, name) "
        f"FROM {TABLE} FINAL "
        f"WHERE {_ASSIGNED_WHERE}) "
        "AND JSONExtractUInt(detail, 'verified_gap_s') > {bound:UInt64} "
        "ORDER BY org, namespace, state_key LIMIT {limit:UInt64}",
        params={
            "prefix": STATE_KEY_PREFIX,
            "start": len(STATE_KEY_PREFIX) + 1,
            "bound": bound,
            "limit": limit,
        },
    )
    found = int(rows[0]["found"]) if rows else 0
    return found, [
        GapSource(str(r["org"]), str(r["namespace"]), str(r["source_name"]), int(r["gap"]))
        for r in rows
    ]


# The statuses of a last turn that did not fail, in both modes: `provider_removed` ends
# only a meet recording source's turn, which the sync does not count as failed.
_PASSED_STATUSES = ("", "ok", "provider_removed")


# The org's sources shown to every reader of their namespace (`domain.served`) whose last
# turn failed, newest failure first, each row with how many there are. The state of a
# removed source stays, so the registry's active row is joined in; a mirror's own state rows
# and a mirrored or worker source's are left out. `pg_sources._failing` repeats these
# filters for the Postgres read: a filter changed here changes there too.
def _failing_sources_sql(scope: str) -> str:
    return f"""
SELECT
    namespace,
    substring(state_key, {{start:UInt64}}) AS source_name,
    JSONExtractString(detail, 'status') AS status,
    count() OVER () AS failing
FROM {STATE_TABLE} FINAL
WHERE org = {{org:String}}
  AND startsWith(state_key, {{prefix:String}})
  AND {not_reserved_sql()}{scope}
  AND JSONExtractString(detail, 'status') NOT IN {{passed:Array(String)}}
  AND (namespace, state_key) IN (
      SELECT namespace, concat({{prefix:String}}, name)
      FROM {TABLE} FINAL
      WHERE org = {{org:String}} AND active
        AND access = '{NAMESPACE_ACCESS}' AND credential_mode = 'shared'
        AND NOT {WORKER_HISTORY}
  )
  AND namespace NOT IN (
      SELECT namespace FROM loom.namespaces FINAL
      WHERE org = {{org:String}} AND active = false
  )
ORDER BY JSONExtractString(detail, 'last_synced_at') DESC, namespace, source_name
LIMIT {{limit:UInt64}}
"""


async def failing_sources(
    org: str,
    *,
    sample: int,
    scope: str,
    scope_params: dict[str, Any],
    ch: _CHClient | None = None,
) -> tuple[int, list[dict[str, str]]]:
    """How many of the org's sources shown to their namespace's readers ended their last
    turn failing, and `sample` of them ({namespace, name, status}), the latest first.
    `scope` is a WHERE fragment on `namespace` with its `scope_params`: the collections
    the caller cannot read (`collection_clause`), `""` only for a caller that reads
    every one. In Postgres mode the org's inactive namespaces from ClickHouse, then one
    statement joins the registry to the heads."""
    if pg.enabled():
        return await _pg_failing_sources(org, sample, scope, scope_params, ch)
    rows = await (ch or _default_client()).query_all(
        _failing_sources_sql(scope),
        params={
            **scope_params,
            "org": org,
            "prefix": STATE_KEY_PREFIX,
            "start": len(STATE_KEY_PREFIX) + 1,
            "passed": list(_PASSED_STATUSES),
            "limit": sample,
        },
    )
    failing = int(rows[0]["failing"]) if rows else 0
    return failing, [
        {
            "namespace": str(r["namespace"]),
            "name": str(r["source_name"]),
            "status": str(r["status"]),
        }
        for r in rows
    ]


async def _pg_failing_sources(
    org: str, sample: int, scope: str, scope_params: dict[str, Any], ch: _CHClient | None
) -> tuple[int, list[dict[str, str]]]:
    # The Postgres statement spells `collection_clause`'s scope again from its two
    # parameters; any other scope refuses rather than reading past it.
    if scope and scope_params.keys() != {"col_prefix", "col_readable"}:
        raise ValueError("failing_sources takes collection_clause's scope alone")
    await pg_cursors.require_done(SYNC_STATE_COPY)
    if pg.unstorable(org):
        return 0, []
    # The directory is a ClickHouse table: its inactive names are bound as a parameter.
    inactive = await (ch or _default_client()).query_all(
        "SELECT namespace FROM loom.namespaces FINAL WHERE org = {org:String} AND active = false",
        params={"org": org},
    )
    return await pg_sources.failing_sources(
        org,
        SYNC_STATE_CONSUMER,
        inactive=[str(r["namespace"]) for r in inactive],
        readable=scope_params if scope else None,
        passed=_PASSED_STATUSES,
        limit=sample,
    )


async def write_state(
    org: str,
    namespace: str,
    name: str,
    *,
    source_id: str,
    state_value: str,
    detail: dict[str, Any],
    ch: _CHClient | None = None,
) -> None:
    """Write the source's sync state; `source_id` is the registry source it is written
    for, held by the caller under the namespace's sources lease. On ClickHouse a new full
    version row, its version the column's DEFAULT, the ClickHouse servers' clocks, like the
    registry's; every writer of the `knowledge_source:*` keys leaves it out, and their rows
    stay ordered while those clocks differ by less than the lease's handoff between writes.
    In Postgres mode the head and its members (`state_row`), the last commit under the lease
    being the latest."""
    if pg.enabled():
        await pg_cursors.require_done(SYNC_STATE_COPY)
        row = state_row(source_id, state_value, detail)
        await pg_cursors.put(org, SYNC_STATE_CONSUMER, namespace, name, row)
        return
    await (ch or _default_client()).insert(
        STATE_TABLE,
        [
            {
                "org": org,
                "namespace": namespace,
                "state_key": state_key(name),
                "state_value": state_value,
                "detail": json.dumps(detail, sort_keys=True),
                "updated_at": naive_utc_now_seconds(),
            }
        ],
    )


async def read_backfill_state(
    org: str, namespace: str, key: str, *, ch: _CHClient | None = None
) -> dict[str, Any]:
    """The turn backfill's state of one source (`domain.backfill_state_at`); {} when it
    has none. A ClickHouse row under either storage authority."""
    row = await (ch or _default_client()).query_one(
        f"SELECT detail FROM {STATE_TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND state_key = {key:String}",
        params={"org": org, "ns": namespace, "key": key},
    )
    return json_object(str((row or {}).get("detail") or ""))


async def write_backfill_state(
    org: str, namespace: str, key: str, detail: dict[str, Any], *, ch: _CHClient | None = None
) -> None:
    """A new full version of a source's turn backfill state; its one writer holds the
    source's turn lease."""
    await (ch or _default_client()).insert(
        STATE_TABLE,
        [
            {
                "org": org,
                "namespace": namespace,
                "state_key": key,
                "state_value": "",
                "detail": json.dumps(detail, sort_keys=True),
                "updated_at": naive_utc_now_seconds(),
            }
        ],
    )


async def sources_changed_since(
    after: datetime, *, ch: _CHClient | None = None
) -> list[KnowledgeSource]:
    """The active sources whose registry row, exclusion list or sync row (under its name,
    or under its mirror and id) ClickHouse wrote at or after `after`, by org, namespace and
    name: what a Postgres restore to before then may have lost the full request of. In
    Postgres mode the registry row is in Postgres and rewinds with the restore, so only the
    ClickHouse rows written since name the sources, which Postgres then answers."""
    if pg.enabled():
        names, ids = await _state_written_since(after, ch)
        return [_source(r) for r in await pg_sources.active_by(names, ids)]
    with sequential_reads():
        rows = await (ch or _default_client()).query_all(
            f"SELECT {_COLUMNS} FROM {TABLE} FINAL WHERE active AND ("
            "updated_at >= {after:DateTime} "
            "OR (org, namespace, concat({lists:String}, name)) IN ("
            f"SELECT org, namespace, state_key FROM {STATE_TABLE} FINAL "
            "WHERE startsWith(state_key, {lists:String}) AND updated_at >= {after:DateTime}) "
            "OR (org, namespace, concat({states:String}, name)) IN ("
            f"SELECT org, namespace, state_key FROM {STATE_TABLE} FINAL "
            "WHERE startsWith(state_key, {states:String}) AND updated_at >= {after:DateTime}) "
            "OR (org, concat({states:String}, toString(source_id))) IN ("
            f"SELECT org, state_key FROM {STATE_TABLE} FINAL "
            "WHERE startsWith(state_key, {states:String}) AND updated_at >= {after:DateTime})"
            ") ORDER BY org, namespace, name",
            params={
                "after": to_naive_utc(after),
                "lists": EXCLUSIONS_PREFIX,
                "states": STATE_KEY_PREFIX,
            },
        )
    return [_source(r) for r in rows]


async def _state_written_since(
    after: datetime, ch: _CHClient | None
) -> tuple[list[tuple[str, str, str]], list[tuple[str, str]]]:
    """The sources named by an exclusion list or a sync row ClickHouse wrote at or after
    `after`: (org, namespace, name) by a list or a row under its name, and (org, source id)
    by a row under its mirror and id."""
    with sequential_reads():
        rows = await (ch or _default_client()).query_all(
            f"SELECT org, namespace, state_key FROM {STATE_TABLE} FINAL "
            "WHERE (startsWith(state_key, {lists:String}) "
            "OR startsWith(state_key, {states:String})) AND updated_at >= {after:DateTime}",
            params={
                "after": to_naive_utc(after),
                "lists": EXCLUSIONS_PREFIX,
                "states": STATE_KEY_PREFIX,
            },
        )
    names: list[tuple[str, str, str]] = []
    ids: list[tuple[str, str]] = []
    for r in rows:
        org, namespace, key = str(r["org"]), str(r["namespace"]), str(r["state_key"])
        if key.startswith(EXCLUSIONS_PREFIX):
            names.append((org, namespace, key.removeprefix(EXCLUSIONS_PREFIX)))
        else:
            names.append((org, namespace, key.removeprefix(STATE_KEY_PREFIX)))
            ids.append((org, key.removeprefix(STATE_KEY_PREFIX)))
    return names, ids


async def source_documents(
    org: str, namespace: str, tag: str, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The live documents the sync wrote under `tag` (`domain.home`), newest first, at
    most DOCUMENTS_LIMIT.
    A tag filter over the namespace's key prefix: `metadata` is a JSON string
    the table's key does not cover."""
    rows = await (ch or _default_client()).query_all(
        "SELECT source_uri, title, tags, "
        "JSONExtractString(metadata, 'source_revision') AS source_revision, "
        "JSONExtractString(metadata, 'source_document_id') AS document_id, "
        "JSONExtractString(metadata, 'source_modified_at') AS source_modified_at, ingested_at "
        "FROM loom.documents FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND has(tags, {tag:String}) "
        "AND actor = {actor:String} AND superseded_at IS NULL "
        "ORDER BY ingested_at DESC, source_uri "
        f"LIMIT {DOCUMENTS_LIMIT}",
        params={"org": org, "ns": namespace, "tag": tag, "actor": SYNC_WORKER_ACTOR},
    )
    return [dict(r) for r in rows]


async def copies_at(
    org: str, namespace: str, tag: str, uris: list[str], *, ch: _CHClient | None = None
) -> dict[str, bool]:
    """Which of `uris` hold a live document the sync wrote under `tag`, every one asked
    for however many the namespace holds, each with whether its metadata names the
    host's document (`source_document_id`), which a search hit's `synced_from` needs."""
    if not uris:
        return {}
    rows = await (ch or _default_client()).query_all(
        "SELECT source_uri, JSONExtractString(metadata, 'source_document_id') != '' AS named "
        "FROM loom.documents FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "AND source_uri IN {uris:Array(String)} AND has(tags, {tag:String}) "
        "AND actor = {actor:String} AND superseded_at IS NULL "
        "LIMIT {limit:UInt32}",
        params={
            "org": org,
            "ns": namespace,
            "uris": sorted(set(uris)),
            "tag": tag,
            "actor": SYNC_WORKER_ACTOR,
            "limit": len(set(uris)),
        },
    )
    return {str(r["source_uri"]): bool(r["named"]) for r in rows}


async def copies_named(
    org: str,
    namespace: str,
    uris: list[str],
    *,
    tag: str = "",
    prefix: str = "",
    ch: _CHClient | None = None,
) -> dict[str, tuple[str, str]]:
    """{address: (title, the host's document id)} of the live documents the sync wrote
    at `uris` that are one source's own: under `tag` for a source whose documents carry
    its tag (`domain.home`), inside the key range `prefix` for an assigned source
    (`assigned_prefix`). The id is '' for a copy whose metadata names none. Points of
    the documents' sorting key inside `(org, namespace)`; no document's text is read."""
    if not uris:
        return {}
    rows = await (ch or _default_client()).query_all(
        "SELECT source_uri, title, "
        "JSONExtractString(metadata, 'source_document_id') AS document_id "
        "FROM loom.documents FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "AND source_uri IN {uris:Array(String)} AND startsWith(source_uri, {prefix:String}) "
        "AND ({tag:String} = '' OR has(tags, {tag:String})) "
        "AND actor = {actor:String} AND superseded_at IS NULL "
        "LIMIT {limit:UInt32}",
        params={
            "org": org,
            "ns": namespace,
            "uris": sorted(set(uris)),
            "prefix": prefix,
            "tag": tag,
            "actor": SYNC_WORKER_ACTOR,
            "limit": len(set(uris)),
        },
    )
    return {
        str(r["source_uri"]): (str(r.get("title") or ""), str(r.get("document_id") or ""))
        for r in rows
    }


# A reference definition whose destination is a picture's bytes, as a native
# document's raw export holds it (`convert.exported_markdown` removes them).
_INLINE_PICTURE = r"(?m)^ {0,3}\[[^\]\n]+\]:[ \t]*<?data:"


async def every_copy(
    org: str, namespace: str, tag: str, *, ch: _CHClient | None = None
) -> list[dict[str, str]]:
    """Every live document the sync wrote under `tag`, as `source_revisions` reads
    them, each with `searchable` ("1" or "") saying whether its chunks are live and its
    permission list (`access_json`); one read where a mirrored turn needs both."""
    return await _revisions(org, namespace, tag, searchable="flag", pictures=False, ch=ch)


async def source_revisions(
    org: str,
    namespace: str,
    tag: str,
    *,
    searchable_only: bool = True,
    pictures: bool = False,
    ch: _CHClient | None = None,
) -> list[dict[str, str]]:
    """Each live document the sync wrote under `tag` (`domain.home`): its address, the
    store's file id it came from, the revision stamp of the ingested copy, and for a kind
    that keeps them (else "") when the copy was read (`read_at`) and the exact hash of what
    was written (`text_sha256`). With `pictures`, also whether the stored text still holds a
    picture's bytes as a reference definition (`inline_pictures`, "1" or ""), as a native
    document stored by an earlier conversion does, and the SHA-256 of the stored text
    (`stored_content_sha256`): that reads every document's text, so only a full listing
    asks; the hash is computed only for a flagged copy. A tag filter over the namespace's
    key prefix like `source_documents`, read in pages of `REVISIONS_PAGE` by address, so no
    document is left out.

    With `searchable_only`, only a document whose chunks are live counts: a write cut
    between its document row and its chunks leaves a version nobody can search, and
    its revision must not let the next turn skip the file. Its chunks are those of its
    version or of its revision, since a rewrite of the row alone (a new list, a
    metadata edit) keeps the revision and its chunks. Without it every live document
    counts, which is what removal needs."""
    searchable: Literal["only", "ignore"] = "only" if searchable_only else "ignore"
    return await _revisions(org, namespace, tag, searchable=searchable, pictures=pictures, ch=ch)


async def _revisions(
    org: str,
    namespace: str,
    tag: str,
    *,
    searchable: Literal["only", "flag", "ignore"],
    pictures: bool,
    ch: _CHClient | None,
) -> list[dict[str, str]]:
    """`source_revisions` and `every_copy`: the copies whose chunks are live
    (`only`), every copy flagged `searchable` (`flag`), or every copy (`ignore`)."""
    has_live_chunks = has_live_chunks_sql(
        "org = {org:String} AND namespace = {ns:String} AND has(tags, {tag:String}) "
        "AND source_uri > {after:String}",
        _LIVE_SQL,
    )
    only = f"AND {has_live_chunks} " if searchable == "only" else ""
    # A mirror's flagged read also takes each copy's list, which no other caller reads.
    flag = f"{has_live_chunks} AS searchable, access_json, " if searchable == "flag" else ""
    checks = (
        "match(content, {pic:String}) AS inline_pictures, "
        "if(inline_pictures, lower(hex(SHA256(content))), '') AS stored_content_sha256"
        if pictures
        else "0 AS inline_pictures, '' AS stored_content_sha256"
    )
    sql = (
        "SELECT source_uri, JSONExtractString(metadata, 'ingested_from') AS file_id, "
        "JSONExtractString(metadata, 'source_revision') AS source_revision, "
        "JSONExtractString(metadata, 'read_at') AS read_at, "
        "JSONExtractString(metadata, 'text_sha256') AS text_sha256, "
        # A Slack copy's figures (JSON numbers: JSONExtractString would answer '').
        "toString(JSONExtractInt(metadata, 'source_message_count')) AS message_count, "
        "toString(JSONExtractInt(metadata, 'source_reply_count')) AS reply_count, "
        "JSONExtractString(metadata, 'source_last_message_ts') AS last_message_ts, "
        "JSONExtractString(metadata, 'source_first_message_at') AS first_message_at, "
        "JSONExtractString(metadata, 'source_listing_sha256') AS listing_sha256, "
        f"{flag}{checks} "
        "FROM loom.documents FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND has(tags, {tag:String}) "
        "AND actor = {actor:String} AND superseded_at IS NULL "
        "AND source_uri > {after:String} "
        f"{only}ORDER BY source_uri LIMIT {REVISIONS_PAGE}"
    )
    params = {
        "org": org,
        "ns": namespace,
        "tag": tag,
        "actor": SYNC_WORKER_ACTOR,
        **({"pic": _INLINE_PICTURE} if pictures else {}),
    }
    client = ch or _default_client()
    rows: list[dict[str, Any]] = []
    after = ""
    while True:
        page = await client.query_all(sql, params={**params, "after": after})
        rows.extend(page)
        if len(page) < REVISIONS_PAGE:
            break
        after = str(page[-1]["source_uri"])
    found = []
    for r in rows:
        doc = {
            "source_uri": str(r.get("source_uri") or ""),
            "file_id": str(r.get("file_id") or ""),
            "source_revision": str(r.get("source_revision") or ""),
            "read_at": str(r.get("read_at") or ""),
            "text_sha256": str(r.get("text_sha256") or ""),
            "message_count": str(r.get("message_count") or "0"),
            "reply_count": str(r.get("reply_count") or "0"),
            "last_message_ts": str(r.get("last_message_ts") or ""),
            "first_message_at": str(r.get("first_message_at") or ""),
            "listing_sha256": str(r.get("listing_sha256") or ""),
            "inline_pictures": "1" if r.get("inline_pictures") else "",
            "stored_content_sha256": str(r.get("stored_content_sha256") or ""),
        }
        if searchable == "flag":
            doc["searchable"] = "1" if r.get("searchable") else ""
            doc["access_json"] = str(r.get("access_json") or "")
        found.append(doc)
    return found


async def count_documents(
    org: str, namespace: str, tag: str, *, ch: _CHClient | None = None
) -> int:
    """How many live documents the sync wrote under `tag` (`domain.home`)."""
    row = await (ch or _default_client()).query_one(
        "SELECT count() AS n FROM loom.documents FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND has(tags, {tag:String}) "
        "AND actor = {actor:String} AND superseded_at IS NULL",
        params={"org": org, "ns": namespace, "tag": tag, "actor": SYNC_WORKER_ACTOR},
    )
    return int((row or {}).get("n") or 0)


# An assigned source's live copies: its own key range of the documents table
# (`assigned_prefix`) and the sync's actor. Never the `source:<name>` tag: a source
# assigned again under the name owns no copy of the earlier one, and a document a member
# wrote at a look-alike address is that member's.
_ASSIGNED_COPIES = (
    "FROM loom.documents FINAL "
    "WHERE org = {org:String} AND namespace = {ns:String} "
    "AND startsWith(source_uri, {prefix:String}) "
    "AND actor = {actor:String} AND superseded_at IS NULL"
)


async def assigned_copies(
    org: str,
    namespace: str,
    source_id: str,
    after: str,
    limit: int,
    *,
    ch: _CHClient | None = None,
) -> list[str]:
    """The addresses of the live copies the assigned source `source_id` owns, in address
    order past `after`, at most `limit`."""
    rows = await (ch or _default_client()).query_all(
        f"SELECT source_uri {_ASSIGNED_COPIES} AND source_uri > {{after:String}} "
        "ORDER BY source_uri LIMIT {limit:UInt32}",
        params={
            "org": org,
            "ns": namespace,
            "prefix": assigned_prefix(source_id),
            "actor": SYNC_WORKER_ACTOR,
            "after": after,
            "limit": limit,
        },
    )
    return [str(r["source_uri"]) for r in rows]


# What a turn reads of a copy: its address, the host's document id and revision its
# metadata names, and its document hash.
_STORED_COLUMNS = (
    "source_uri, "
    "JSONExtractString(metadata, 'source_document_id') AS document_id, "
    "JSONExtractString(metadata, 'source_revision') AS source_revision, "
    "content_sha256"
)


def _stored_copy(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "source_uri": str(row["source_uri"]),
        "document_id": str(row.get("document_id") or ""),
        "source_revision": str(row.get("source_revision") or ""),
        "content_sha256": hash_text(row.get("content_sha256")),
        "searchable": bool(row.get("searchable")),
    }


async def assigned_stored(
    org: str,
    namespace: str,
    source_id: str,
    after: str,
    limit: int,
    *,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """One page of what the assigned source `source_id` holds (`assigned_copies`), in
    address order past `after`: each live copy's address, the host's document id and
    revision its metadata names, its document hash, and whether its chunks are live
    (`searchable`): a write cut between its document row and its chunks leaves a copy
    nobody can search. No document text is read.

    Two statements: the page's addresses, then the copies, with the chunks read up to
    the page's last address, so a page reads its own chunks and not the rest of the
    source's. When a copy of the page is retired between the two, the copy that takes
    its place lies past that address and reads as not searchable: its next upload is
    answered `unchanged`."""
    client = ch or _default_client()
    uris = await assigned_copies(org, namespace, source_id, after, limit, ch=client)
    if not uris:
        return []
    has_live_chunks = has_live_chunks_sql(
        "org = {org:String} AND namespace = {ns:String} "
        "AND startsWith(source_uri, {prefix:String}) "
        "AND source_uri > {after:String} AND source_uri <= {last:String}",
        _LIVE_SQL,
    )
    rows = await client.query_all(
        f"SELECT {_STORED_COLUMNS}, {has_live_chunks} AS searchable "
        f"{_ASSIGNED_COPIES} AND source_uri > {{after:String}} "
        "ORDER BY source_uri LIMIT {limit:UInt32}",
        params={
            "org": org,
            "ns": namespace,
            "prefix": assigned_prefix(source_id),
            "actor": SYNC_WORKER_ACTOR,
            "after": after,
            "last": uris[-1],
            "limit": limit,
        },
    )
    return [_stored_copy(r) for r in rows]


async def assigned_stored_at(
    org: str, namespace: str, source_id: str, uris: list[str], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """What the assigned source `source_id` holds at `uris`, as `assigned_stored` answers
    a copy, in address order: an address with no live copy of the source is left out.

    One statement. In `loom.documents` each address is a point of the sort key inside
    `(org, namespace)`, so the documents read follow the addresses asked for.
    `loom.chunks` sorts by embedding model before address, in granules of up to 8,192
    rows, so each address selects the whole granules its chunks lie in: the source's
    whole chunk range once the addresses reach every granule of it."""
    wanted = sorted(set(uris))
    if not wanted:
        return []
    has_live_chunks = has_live_chunks_sql(
        "org = {org:String} AND namespace = {ns:String} AND source_uri IN {uris:Array(String)}",
        _LIVE_SQL,
    )
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_STORED_COLUMNS}, {has_live_chunks} AS searchable "
        f"{_ASSIGNED_COPIES} AND source_uri IN {{uris:Array(String)}} "
        "ORDER BY source_uri LIMIT {limit:UInt32}",
        params={
            "org": org,
            "ns": namespace,
            "prefix": assigned_prefix(source_id),
            "actor": SYNC_WORKER_ACTOR,
            "uris": wanted,
            "limit": len(wanted),
        },
    )
    return [_stored_copy(r) for r in rows]


async def document_at(
    org: str, namespace: str, uri: str, *, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    """The live document at `uri`, whoever wrote it: its actor, the revision its
    metadata names, its document hash and whether its chunks are live; None when no
    live document is there."""
    has_live_chunks = has_live_chunks_sql(
        "org = {org:String} AND namespace = {ns:String} AND source_uri = {uri:String}",
        _LIVE_SQL,
    )
    row = await (ch or _default_client()).query_one(
        "SELECT actor, JSONExtractString(metadata, 'source_revision') AS source_revision, "
        f"content_sha256, {has_live_chunks} AS searchable "
        "FROM loom.documents FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND source_uri = {uri:String} "
        "AND superseded_at IS NULL LIMIT 1",
        params={"org": org, "ns": namespace, "uri": uri},
    )
    if row is None:
        return None
    return {
        "actor": str(row.get("actor") or ""),
        "source_revision": str(row.get("source_revision") or ""),
        "content_sha256": hash_text(row.get("content_sha256")),
        "searchable": bool(row.get("searchable")),
    }


async def assigned_held(
    org: str, namespace: str, source_id: str, uris: list[str], *, ch: _CHClient | None = None
) -> list[str]:
    """Which of `uris` are live copies the assigned source `source_id` owns
    (`assigned_copies`), in address order."""
    if not uris:
        return []
    rows = await (ch or _default_client()).query_all(
        f"SELECT source_uri {_ASSIGNED_COPIES} AND source_uri IN {{uris:Array(String)}} "
        "ORDER BY source_uri LIMIT {limit:UInt32}",
        params={
            "org": org,
            "ns": namespace,
            "prefix": assigned_prefix(source_id),
            "actor": SYNC_WORKER_ACTOR,
            "uris": sorted(set(uris)),
            "limit": len(set(uris)),
        },
    )
    return [str(r["source_uri"]) for r in rows]


async def count_assigned_copies(
    org: str, namespace: str, source_id: str, *, ch: _CHClient | None = None
) -> int:
    """How many live copies the assigned source `source_id` owns (`assigned_copies`)."""
    row = await (ch or _default_client()).query_one(
        f"SELECT count() AS n {_ASSIGNED_COPIES}",
        params={
            "org": org,
            "ns": namespace,
            "prefix": assigned_prefix(source_id),
            "actor": SYNC_WORKER_ACTOR,
        },
    )
    return int((row or {}).get("n") or 0)


# The sources one count statement names. Each is a bound parameter, which travels as a
# form field, and ClickHouse refuses a request of more than `http_max_fields` fields,
# 1,000 by default: half of that, for a server configured lower.
_COUNT_SOURCES = 500  # not a setting: follows ClickHouse's default limit of form fields


async def count_copies_by_source(
    org: str, namespace: str, source_ids: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, int]:
    """How many live copies each assigned source of `source_ids` owns
    (`assigned_copies`), by source id, grouped by the source id each copy address
    names. A source that owns none is absent.

    Each asked source is held by its own start of the sort key, so the statement reads
    the granules the asked sources' key ranges lie in, not the rest of the namespace's
    copies; a comparison of the id inside the address would give no key range and read
    every copy of the namespace.
    Its planning grows with the sources asked, not with the copies the namespace holds.
    One statement for up to `_COUNT_SOURCES` sources, and one more for each further
    such list."""
    ids = sorted(set(source_ids))
    client = ch or _default_client()
    counts: dict[str, int] = {}
    for at in range(0, len(ids), _COUNT_SOURCES):
        ranges = [assigned_prefix(source_id) for source_id in ids[at : at + _COUNT_SOURCES]]
        params: dict[str, Any] = {
            "org": org,
            "ns": namespace,
            # The longest start, character by character, that the asked addresses share.
            "prefix": os.path.commonprefix(ranges),
            "actor": SYNC_WORKER_ACTOR,
            "limit": len(ranges),
        }
        params.update({f"range{n}": start for n, start in enumerate(ranges)})
        asked = " OR ".join(
            f"startsWith(source_uri, {{range{n}:String}})" for n in range(len(ranges))
        )
        rows = await client.query_all(
            f"SELECT {copy_source_sql(params)} AS copy_source, count() AS n {_ASSIGNED_COPIES} "
            f"AND ({asked}) GROUP BY copy_source LIMIT {{limit:UInt32}}",
            params=params,
        )
        counts.update({str(r["copy_source"]): int(r["n"]) for r in rows})
    return counts


__all__ = [
    "ASSIGNED_PAGE_SIZE",
    "AssignedRow",
    "DOCUMENTS_LIMIT",
    "DirectoryRow",
    "GapSource",
    "REVISIONS_PAGE",
    "STATES_PAGE",
    "SUBJECT_SOURCES_MAX",
    "SubjectSource",
    "TABLE",
    "active_count",
    "all_active_sources",
    "assigned_across",
    "assigned_copies",
    "assigned_held",
    "assigned_sources_page",
    "assigned_stored",
    "assigned_stored_at",
    "copies_at",
    "count_assigned_copies",
    "count_copies_by_source",
    "count_documents",
    "directory_row",
    "document_at",
    "every_copy",
    "get_source",
    "holds_assigned",
    "inactive_namespaces",
    "insert_assigned_source",
    "insert_source",
    "insert_worker_registration",
    "is_agent_home",
    "latest_source",
    "lent_by",
    "list_sources",
    "member_entry",
    "pending_delete_sources",
    "read_backfill_state",
    "read_states",
    "read_states_across",
    "read_states_by_id",
    "read_states_of",
    "source_documents",
    "source_revisions",
    "sources_changed_since",
    "sources_in",
    "sources_with_gap_above",
    "spliced",
    "state_row",
    "trust_made",
    "worker_history_owners",
    "write_backfill_state",
    "write_state",
]

# A higher limit clears it; a listing cut short would keep or remove the wrong rows.
_WORKER_RESTORE_BOUND = (
    "more source worker accounts or registrations than "
    "LOOM_KNOWLEDGE_CONNECTED_REGISTRY_SCAN_LIMIT reads"
)


async def worker_restore_inventory(*, ch: _CHClient | None = None) -> list[tuple[str, str, int]]:
    """Each `(org, connection_id)` the worker-marked rows other than assignments name
    (`WORKER_RESTORE_ROWS`), with the number of its raw rows no worker account can vouch
    for (`WORKER_UNVERIFIABLE`). Read without FINAL and with sequential consistency, so
    a version a merge has not replaced and a row another replica wrote count; a larger
    set than the registry scan bound refuses rather than truncates. In Postgres mode the
    frozen ClickHouse rows count with the Postgres ones (the module docstring)."""
    maximum = settings.knowledge_connected_registry_scan_limit
    rows = await _worker_restore_inventory(maximum, ch)
    held = await pg_sources.worker_restore_inventory(limit=maximum + 1) if pg.enabled() else []
    counts: dict[tuple[str, str], int] = defaultdict(int)
    for row in [*rows, *held]:
        counts[str(row["org"]), str(row["connection_id"])] += int(row["unreadable"])
    found = [(org, connection, n) for (org, connection), n in sorted(counts.items())]
    if len(found) > maximum:
        raise RestoreRefused(_WORKER_RESTORE_BOUND)
    return found


async def _worker_restore_inventory(maximum: int, ch: _CHClient | None) -> list[dict[str, Any]]:
    with sequential_reads():
        return await (ch or _default_client()).query_all(
            f"SELECT org, connection_id, countIf({WORKER_UNVERIFIABLE}) AS unreadable "
            f"FROM {TABLE} WHERE {WORKER_RESTORE_ROWS} "
            "GROUP BY org, connection_id ORDER BY org, connection_id LIMIT {limit:UInt64}",
            params={"limit": maximum + 1},
        )


async def worker_account_sources(
    org: str, connections: Sequence[str], *, ch: _CHClient | None = None
) -> list[KnowledgeSource]:
    """Each distinct registration, by namespace, name and id, among the org's raw worker
    rows bound to `connections` (`WORKER_ACCOUNT_ROWS`): what a restore removes, and what
    retirement needs to find its copies. Past the registry scan bound it refuses. In
    Postgres mode it lists the Postgres rows' registrations, then those of the frozen
    ClickHouse rows (the module docstring)."""
    maximum = settings.knowledge_connected_registry_scan_limit
    found: dict[tuple[str, str, str], KnowledgeSource] = {}
    if pg.enabled():
        keys = await pg_sources.worker_account_sources(org, connections, limit=maximum + 1)
        if len(keys) > maximum:
            raise RestoreRefused(_WORKER_RESTORE_BOUND)
        found = {key: _account_source(org, *key) for key in keys}
    with sequential_reads():
        for part in ch_params.chunks(list(connections)):
            rows = await (ch or _default_client()).query_all(
                "SELECT namespace, name, toString(source_id) AS source_id "
                f"FROM {TABLE} WHERE {WORKER_ACCOUNT_ROWS} "
                "GROUP BY namespace, name, source_id ORDER BY namespace, name, source_id "
                "LIMIT {limit:UInt64}",
                params={"org": org, "connections": part, "limit": maximum + 1},
            )
            if len(rows) > maximum:
                raise RestoreRefused(_WORKER_RESTORE_BOUND)
            for row in rows:
                # A registration whose versions name two accounts answers in two lists.
                namespace, name, source_id = (
                    str(row["namespace"]),
                    str(row["name"]),
                    str(row["source_id"]),
                )
                found[namespace, name, source_id] = _account_source(org, namespace, name, source_id)
    return list(found.values())


def _account_source(org: str, namespace: str, name: str, source_id: str) -> KnowledgeSource:
    return KnowledgeSource(
        org=org,
        namespace=namespace,
        name=name,
        kind="mcp",
        source_id=source_id,
        access=MIRRORED_ACCESS,
        credential_mode="worker",
        active=False,
    )


async def erase_worker_accounts(
    org: str, namespace: str, connections: Sequence[str], *, ch: _CHClient | None = None
) -> None:
    """Delete every raw version, active or not, of the namespace's worker rows bound to
    `connections` (`WORKER_ACCOUNT_ROWS`). The caller holds this namespace's source
    lease. In Postgres mode the Postgres rows go first, then main's delete of the
    ClickHouse rows the first boot copied."""
    if pg.enabled():
        await pg_sources.erase_worker_accounts(org, namespace, connections)
    for part in ch_params.chunks(list(connections)):
        await (ch or _default_client()).execute(
            f"DELETE FROM {TABLE} WHERE namespace = {{ns:String}} AND {WORKER_ACCOUNT_ROWS}",
            params={"org": org, "ns": namespace, "connections": part},
            settings={"lightweight_deletes_sync": 2},
        )


async def worker_history_owners(
    *, org: str | None = None, ch: _CHClient | None = None
) -> list[tuple[str, str]]:
    """Every (org, owner_subject) that owns a worker-marked row in any namespace, read
    without FINAL, so an older version a merge has not yet replaced counts too; a larger
    set than the registry scan bound refuses rather than truncates. In Postgres mode the
    owners of the frozen ClickHouse rows are listed too (the module docstring)."""
    maximum = settings.knowledge_connected_registry_scan_limit
    where = WORKER_HISTORY
    params: dict[str, Any] = {"limit": maximum + 1}
    if org is not None:
        where += " AND org = {org:String}"
        params["org"] = org
    with sequential_reads():
        rows = await (ch or _default_client()).query_all(
            f"SELECT DISTINCT org, owner_subject FROM {TABLE} WHERE {where} "
            "AND owner_subject != '' ORDER BY org, owner_subject LIMIT {limit:UInt64}",
            params=params,
        )
    owners = [(str(row["org"]), str(row["owner_subject"])) for row in rows]
    if pg.enabled():
        held = await pg_sources.worker_history_owners(org=org, limit=maximum + 1)
        owners = sorted({*owners, *held})
    if len(owners) > maximum:
        raise RuntimeError("worker_source_owner_bound")
    return owners


# The key connected_history merges the two stores' rows on, in the order both sort them.
_HISTORY_ORDER = (
    "org",
    "owner_subject",
    "source_kind",
    "namespace",
    "name",
    "source_id",
    "connection_id",
)


async def connected_history(
    *, owner: tuple[str, str, str] | None = None, ch: _CHClient | None = None
) -> list[KnowledgeSource]:
    """Metadata of every historical native connected source id, including replaced
    names; worker-marked rows are left out. In Postgres mode the frozen ClickHouse rows'
    source ids are listed too (the module docstring)."""
    maximum = settings.knowledge_connected_registry_scan_limit
    rows = await _connected_history(owner, maximum, ch)
    if pg.enabled():
        held = await pg_sources.connected_history(owner=owner or None, limit=maximum + 1)
        both = {tuple(str(row[c]) for c in _HISTORY_ORDER): row for row in [*held, *rows]}
        rows = [both[key] for key in sorted(both)]
    if len(rows) > maximum:
        raise RestoreRefused("connected_restore_inventory_bound")
    return [
        KnowledgeSource(
            org=row["org"],
            namespace=row["namespace"],
            name=row["name"],
            kind=row["source_kind"],
            source_id=str(row["source_id"]),
            owner_subject=row["owner_subject"],
            connection_id=row["connection_id"],
            credential_mode="connected",
            access="mirrored",
        )
        for row in rows
    ]


async def _connected_history(
    owner: tuple[str, str, str] | None, maximum: int, ch: _CHClient | None
) -> list[dict[str, Any]]:
    where = f"credential_mode = 'connected' AND NOT {WORKER_HISTORY}"
    if owner:
        where += " AND (org, owner_subject, source_kind) = {owner:Tuple(String, String, String)}"
    return await (ch or _default_client()).query_all(
        "SELECT DISTINCT org, namespace, name, source_id, source_kind, owner_subject, "
        f"connection_id FROM {TABLE} WHERE {where} "
        "ORDER BY org, owner_subject, source_kind, namespace, name, source_id, connection_id "
        "LIMIT {limit:UInt64}",
        params={"owner": owner or ("", "", ""), "limit": maximum + 1},
    )
