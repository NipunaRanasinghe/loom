"""Document sources a namespace's admins, or its writers from their own connected
accounts, register (`knowledge.source.*`): the kinds, the name rule, each kind's items
and the configuration form a build without items reads. Pure: no I/O.

A source's items and configuration hold ids and filters only, never a host or a
URL: each kind's API host is a constant of its client module, so no
caller-supplied host is ever connected to.

A `gdrive`, `notion` or `linear` source reads a list of items (`parse_items`);
`config` in the id-list form (`folder_ids`, `page_ids`, `project_ids`) is turned into
items (`items_from_config`) and written alongside them while every item fits in
it (`config_from_items`). A `recording` source keeps its config and has no items. A
`slack` source reads channel items, each stamped with the time reading started
(`read_from`), and keeps `backfill_days` and the workspace's `team_id` in its config.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from typing import Any

from server.core.errors import BadConfigError
from server.tracker.domain.sources import SOURCE_NAME_RE

# The kinds a source may be. Each has a config parser here and a probe in
# `server.knowledge.app.source_probes`.
KINDS = ("gdrive", "linear", "notion", "recording", "slack")

# The shared-folder store's type of a folder: a folder, never a file the sync reads.
_FOLDER_MIME = "application/vnd.google-apps.folder"
# A shared-folder store's file kinds, by the name a config's `include` uses.
GDRIVE_MIME_TYPES = {
    "docs": "application/vnd.google-apps.document",
    "slides": "application/vnd.google-apps.presentation",
    "pdf": "application/pdf",
    "pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
}
# The kinds a config without `include` takes. `docx` is read when a config names it and
# is left out of the default, so a build that does not know it still syncs every source
# a default config made (docs/architecture/rolling-upgrades.md).
GDRIVE_DEFAULT_INCLUDE = ("docs", "slides", "pdf", "pptx")
# A folder id goes into the store's query string, so only its own alphabet passes.
_FOLDER_ID_RE = re.compile(r"[A-Za-z0-9_-]{10,128}")
MAX_FOLDERS = 20  # not a setting: the add op's wire contract (1 to 20 folders)
# A tracker project id is a UUID; it travels as a GraphQL variable.
_PROJECT_ID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
MAX_PROJECTS = 20  # not a setting: the add op's wire contract (1 to 20 projects)
# A page store's page and database ids, together, at most.
MAX_PAGE_STORE_IDS = 20  # not a setting: the add op's wire contract, few enough to probe each

# Zoom recording registrations use numeric meeting ids.
RECORDING_ID_RE = {
    "zoom": re.compile(r"[0-9]{9,12}"),
}
MAX_RECORDING_IDS = 20  # not a setting: the add op's wire contract (1 to 20 ids)
# The title a recording turn gives a transcript from its listing (source_sync_recording),
# which names the meeting: "Meeting <id> <YYYY-MM-DD HH:MM> UTC".
LISTING_TITLE_RE = re.compile(
    r"^Meeting ([0-9]{9,12}) [0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2} UTC$"
)

# A Slack source's channels: public ones only, by id (C…); an old private (G…) or a
# direct (D…) conversation is never read.
SLACK_CHANNEL_ID_RE = re.compile(r"C[A-Z0-9]{6,20}")
MAX_SLACK_CHANNELS = 50  # not a setting: the add and update ops' wire contract
DEFAULT_BACKFILL_DAYS = 30  # not a setting: the wire default of backfill_days
MAX_BACKFILL_DAYS = 365  # not a setting: the wire bound of backfill_days
# The migration whose build first knows the `slack` kind: a `slack` source is added or
# changed only once every live process runs it, since an older build's sync would run
# its folder turn on the row.
SLACK_SOURCE_MIGRATION = 237

# A source's items, at most.
MAX_ITEMS = 300  # not a setting: the add and update ops' wire contract
# Items a probe checks, at most: every item while there are this many, else the
# ones added last.
SAMPLE_ITEMS = 20  # not a setting: the add and update ops' wire contract
# A source's walk of its recursive folders: levels of subfolders, and subfolders in all,
# at most. The roots are walked together, so a turn spends a bounded number of queries
# however many recursive items the source holds.
MAX_DEPTH = 8  # not a setting: the items' wire contract
MAX_WALK_FOLDERS = 500  # not a setting: the items' wire contract
# Each kind's item types and the fields each takes besides `type`.
ITEM_FIELDS: dict[str, dict[str, frozenset[str]]] = {
    "gdrive": {
        "folder": frozenset({"id", "recursive"}),
        "file": frozenset({"id"}),
        "shared_drive": frozenset({"id"}),
        "filter": frozenset({"name_contains", "kinds", "modified_after", "in"}),
    },
    "notion": {"page": frozenset({"id"}), "database": frozenset({"id"})},
    "linear": {"project": frozenset({"id", "slug_id"})},
    # `read_from` is accepted as list answers it and dropped: the server stamps it.
    "slack": {"channel": frozenset({"id", "read_from"})},
}
# A filter's fields go into a store query (escaped by the client), so each has a
# narrow pattern: a name fragment of printable characters and an ISO date.
_NAME_FRAGMENT_RE = re.compile(r"[^\x00-\x1f\x7f]{1,100}")
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
# A tracker project's short id, as its link carries it; the probe resolves it to the
# project's UUID.
_PROJECT_SLUG_ID_RE = re.compile(r"[0-9a-f]{12}")

# The actor the sync worker writes a source's documents as. Its kind is neither
# `human` nor `process`, the only kinds a token maps to, so no token writes as it.
# One request does: a worker subject's upload to its assigned source, where the
# server sets this actor after it proved the turn, never from a request field, and
# the row names the calling subject in its metadata (`source_worker_subject`). A
# source's documents are the live documents tagged `source:<name>` that this actor
# wrote; an assigned source's are those at its own addresses. Their `source:*` tags
# and `source_*` metadata belong to the worker: a write by anyone else that keeps the
# worker as the author (a re-save of the same text, a tag edit) may not change them
# (SOURCE_TAGS_LOCKED, SOURCE_METADATA_LOCKED), so what a row of this actor says of its
# source is what the sync recorded. A caller tags its own documents freely, and such a
# document is never a source's.
SYNC_WORKER_ACTOR = "worker:knowledge-source-sync"

# The actor the code ingest pass writes the documents of a repository's Markdown files
# as (`server.code.app.index.repo_documents`). No token writes as it either: a document
# under a repository's address prefix with another actor is some other writer's. The
# `source_*` metadata of its documents (the blob id, the link, the commit time) belongs
# to the pass as a synced document's belongs to the worker.
REPO_DOCUMENTS_ACTOR = "worker:code-repo-documents"

# The actors whose documents keep the `source_*` metadata their writer recorded, each
# with what the refusal of a change calls it.
SOURCE_METADATA_OWNERS = {
    SYNC_WORKER_ACTOR: "a document source's sync",
    REPO_DOCUMENTS_ACTOR: "the code index, from a repository's Markdown file",
}

# The sync state of a source lives in loom.code_index_state under this key, and in
# Postgres mode in loom.cursors (`server/core/pg_cursors.py`) under this consumer.
STATE_KEY_PREFIX = "knowledge_source:"
SYNC_STATE_CONSUMER = "knowledge_source"
# The record of the copy of the ClickHouse sync rows into loom.cursors, which in Postgres
# mode every read, write and erasure of the state waits for
# (`server/knowledge/app/source_states_boot.py`).
SYNC_STATE_COPY = "knowledge_source_copy"
# The maps of a sync state keyed by document, which grow with the source: in Postgres mode
# each entry is a row of loom.cursor_entries, so a write changes only the entries that
# changed. The other fields stay in the head's `detail`.
DOCUMENT_MAPS = frozenset(
    {"mined", "extract_waits", "file_waits", "pictures_checked", "child_pages", "worker_copies"}
)


# `KnowledgeSource.access`: who a source's documents are shown to.
NAMESPACE_ACCESS = "namespace"  # every reader of the namespace
MIRRORED_ACCESS = "mirrored"  # a reader the store admits, from the namespace's mirror


@dataclass(frozen=True)
class WorkerSourceHistory:
    """Raw columns of a worker row: only `mcp_worker_source.decode_worker_source`
    decodes them, and retirement rewrites them as `store.sources._raw_columns` states."""

    legacy_kind: str
    source_kind: str
    config_json: str
    items_json: str
    options_json: str


@dataclass(frozen=True)
class KnowledgeSource:
    """One registry row of `loom.knowledge_sources`; the credential stays sealed."""

    org: str
    namespace: str
    name: str
    kind: str
    # One registration's id: written once by add, carried by every later write.
    source_id: str
    # The options the source reads (`options_in`): a gdrive source's `include`, a
    # recording source's provider and ids. A worker row's registration stays in
    # `worker_history`. The store writes `stored_config(src)`.
    config: dict[str, Any] = field(default_factory=dict)
    # The things the source reads (`parse_items`); a row an older build wrote has them
    # filled from `config_json` by the store. A slack source's channels each carry the
    # `read_from` the server stamped when reading started.
    items: list[dict[str, Any]] = field(default_factory=list)
    # The sealed credential: in `credential_enc` while the source fits the id-list config
    # (a build without items can use it), else in `secret_enc`.
    credential_enc: str = ""
    secret_enc: str = ""
    # Who the documents are shown to: NAMESPACE_ACCESS or MIRRORED_ACCESS; a later build
    # may write another value, which `served` refuses.
    access: str = NAMESPACE_ACCESS
    credential_mode: str = "shared"
    # Connected authority is explicit; created_by remains audit attribution only.
    owner_subject: str = ""
    connection_id: str = ""
    # Crawl authority is independent of connected ownership and audit attribution.
    crawl_options: dict[str, Any] = field(default_factory=dict)
    registrant_subject: str = ""
    approval_enc: str = ""
    crawl_generation: str = ""
    crawl_customer_id: str = ""
    crawl_credential_hash: str = ""
    # The worker subject an administrator assigned the source to (`is_assigned`); '' on
    # every other row, and on one a build without the column rewrote.
    worker_subject: str = ""
    # Whether the sync worker mines the source's documents for decisions (`mines`);
    # stored only when off, so a row without the key reads on.
    mine_decisions: bool = True
    # The repository id its documents are tagged `repo:<id>` with, so their names written
    # as code anchor there; '' none. Stored only when set.
    repo: str = ""
    created_by: str = ""
    active: bool = True
    # On an inactive row: an admin asked for the source's documents to be retired.
    pending_delete: bool = False
    created_at: datetime | None = None
    updated_at: datetime | None = None
    # The row's version as stored, which every rewrite raises; 0 on a row not yet read
    # back. A worker's turn ends when it changes.
    version: int = 0
    worker_history: WorkerSourceHistory | None = field(default=None, repr=False)
    # The namespace's mirror, which the sync sets before a mirrored source's turn; never
    # stored.
    mirror: str = ""


def shown(value: Any) -> str:
    """A refused value as a message quotes it: at most 40 characters of it, quoted, a cut
    one marked, so a refusal never grows with what a caller sent."""
    if isinstance(value, str):
        return repr(value) if len(value) <= 40 else f"{value[:40]!r}…"
    text = repr(value)
    return text if len(text) <= 40 else f"{text[:40]}…"


def unknown_keys(keys: list[str]) -> str:
    """Unknown keys as a refusal names them: the first, quoted, and how many more."""
    more = f" and {len(keys) - 1} more" if len(keys) > 1 else ""
    return f"key {shown(keys[0])}{more}"


def normalize_name(name: str) -> str:
    return name.strip().lower()


def valid_name(name: str) -> bool:
    return bool(SOURCE_NAME_RE.fullmatch(name))


def state_key(name: str) -> str:
    return STATE_KEY_PREFIX + name


def source_key(org: str, namespace: str, name: str) -> str:
    """A source's key in the sync's cursor, its states and its turn lease."""
    return f"{org}/{namespace}/{name}"


def turn_lease_name(org: str, namespace: str, name: str) -> str:
    """The lease a source's sync turn holds; build N-1 takes the same name."""
    return f"knowledge-source-sync:{source_key(org, namespace, name)}"


# The TTL of that lease, which outlives a stalled renewal by this much; it is renewed while
# held. A speaker erasure waits out a lapsed turn by it (`speaker_saga.turn_wait_max_s`).
TURN_LEASE_TTL_S = 120.0  # not a setting: the erasure's wait for sync turns is derived from it


def source_tag(name: str) -> str:
    """The tag every document a source wrote carries."""
    return f"source:{name}"


def source_id_tag(source_id: str) -> str:
    """The tag that makes a mirrored document its source's: in a mirror, ownership goes
    by the source's id, so a later source of the same name owns none of an earlier
    one's documents."""
    return f"source-id:{source_id}"


def mirror_uri(address: str, source_id: str) -> str:
    """A mirrored document's `source_uri`: the file's address and its source's id, so
    each source that reaches a file keeps its own copy and list."""
    return address + mirror_uri_suffix(source_id)


def mirror_uri_suffix(source_id: str) -> str:
    """The end of every `source_uri` a mirrored source writes."""
    return f"#{source_id}"


def home(src: KnowledgeSource) -> tuple[str, str]:
    """Where the source's documents live and the tag that marks them its own: the
    namespace and `source:<name>`, or for a mirrored source its mirror and
    `source-id:<id>`. ValueError for an `access` this build does not know, or a
    mirrored source whose mirror is not known."""
    if src.access == NAMESPACE_ACCESS:
        return src.namespace, source_tag(src.name)
    if src.access != MIRRORED_ACCESS:
        raise ValueError("a source's access is not one this build knows")
    if not src.mirror:
        raise ValueError("a mirrored source's mirror is not known")
    return src.mirror, source_id_tag(src.source_id)


BACKFILL_KEY_PREFIX = "discussion_turn_backfill:"


def backfill_state_at(src: KnowledgeSource) -> tuple[str, str]:
    """The namespace and `loom.code_index_state` key of the turn backfill's state for
    `src`: under its namespace by name, or for a mirrored source under its mirror by id,
    as its sync state, since its cursor and failures name mirror addresses. ValueError as
    `home`."""
    namespace, _tag = home(src)
    who = src.source_id if src.access == MIRRORED_ACCESS else src.name
    return namespace, BACKFILL_KEY_PREFIX + who


def source_tags(tags: list[str]) -> set[str]:
    """The `source:*` tags among `tags`."""
    return {t for t in tags if t.startswith("source:")}


def source_metadata(metadata: dict[str, Any]) -> dict[str, Any]:
    """The `source_*` keys of a document's `metadata`: what a sync records about its
    copy (the source, the revision, the item's link and change time, for an assigned
    source's upload or an MCP worker copy the host's id, and for an upload the
    uploader)."""
    return {key: value for key, value in metadata.items() if key.startswith("source_")}


def parse_config(kind: str, config: dict[str, Any]) -> dict[str, Any]:
    """The stored form of `config` for `kind`; BadConfigError when unusable."""
    if kind == "gdrive":
        return _gdrive_config(config)
    if kind == "linear":
        return _linear_config(config)
    if kind == "notion":
        return _notion_config(config)
    if kind == "recording":
        return _recording_config(config)
    if kind == "slack":
        raise BadConfigError(
            "a slack source takes channel items or links, not config; backfill_days is its "
            "own field"
        )
    raise BadConfigError(f"no config rule for kind {shown(kind)}")


def _gdrive_config(config: dict[str, Any]) -> dict[str, Any]:
    unknown = sorted(set(config) - {"folder_ids", "include"})
    if unknown:
        raise BadConfigError(f"unknown config {unknown_keys(unknown)}")
    folder_ids = config.get("folder_ids")
    if not isinstance(folder_ids, list) or not folder_ids:
        raise BadConfigError("config.folder_ids: a list of 1 to 20 folder ids")
    folders: list[str] = []
    for folder in folder_ids:
        if not isinstance(folder, str) or not _FOLDER_ID_RE.fullmatch(folder):
            raise BadConfigError(
                f"config.folder_ids: {shown(folder)} is not a folder id (letters, digits, - and _)"
            )
        if folder not in folders:
            folders.append(folder)
    if len(folders) > MAX_FOLDERS:
        raise BadConfigError(f"config.folder_ids: at most {MAX_FOLDERS} folders")
    include = parse_include(config.get("include", list(GDRIVE_DEFAULT_INCLUDE)), "config.include")
    return {"folder_ids": folders, "include": include}


def parse_include(include: Any, where: str = "include") -> list[str]:
    """A `gdrive` source's file kinds, in the table's own order, so two equal
    configs store the same text; BadConfigError when unusable."""
    if not isinstance(include, list) or not include:
        raise BadConfigError(f"{where}: a list of " + ", ".join(GDRIVE_MIME_TYPES))
    # Type first: a list or an object element is unhashable for the membership test.
    bad = [k for k in include if not isinstance(k, str) or k not in GDRIVE_MIME_TYPES]
    if bad:
        raise BadConfigError(
            f"{where}: {shown(bad[0])} is not one of " + ", ".join(GDRIVE_MIME_TYPES)
        )
    return [k for k in GDRIVE_MIME_TYPES if k in include]


def _linear_config(config: dict[str, Any]) -> dict[str, Any]:
    unknown = sorted(set(config) - {"project_ids"})
    if unknown:
        raise BadConfigError(f"unknown config {unknown_keys(unknown)}")
    project_ids = config.get("project_ids")
    if not isinstance(project_ids, list) or not project_ids:
        raise BadConfigError("config.project_ids: a list of 1 to 20 project ids")
    projects: list[str] = []
    for project in project_ids:
        # Lower-cased: a document's project is compared with these ids as the API
        # reports them.
        value = project.strip().lower() if isinstance(project, str) else project
        if not isinstance(value, str) or not _PROJECT_ID_RE.fullmatch(value):
            raise BadConfigError(
                f"config.project_ids: {shown(project)} is not a project id (a UUID)"
            )
        if value not in projects:
            projects.append(value)
    if len(projects) > MAX_PROJECTS:
        raise BadConfigError(f"config.project_ids: at most {MAX_PROJECTS} projects")
    return {"project_ids": projects}


def _page_store_ids(config: dict[str, Any], key: str) -> list[str]:
    raw = config.get(key, [])
    if not isinstance(raw, list):
        raise BadConfigError(f"config.{key}: a list of ids")
    ids: list[str] = []
    for value in raw:
        normal = _page_store_id(value) if isinstance(value, str) else ""
        if not normal:
            raise BadConfigError(f"config.{key}: {shown(value)} is not an id (32 hex digits)")
        if normal not in ids:
            ids.append(normal)
    return ids


def _page_store_id(value: str) -> str:
    """The dashed lower-case form of an id given with or without dashes, or ""."""
    hexes = value.strip().lower().replace("-", "")
    if not re.fullmatch(r"[0-9a-f]{32}", hexes):
        return ""
    return f"{hexes[:8]}-{hexes[8:12]}-{hexes[12:16]}-{hexes[16:20]}-{hexes[20:]}"


def _notion_config(config: dict[str, Any]) -> dict[str, Any]:
    unknown = sorted(set(config) - {"page_ids", "database_ids"})
    if unknown:
        raise BadConfigError(f"unknown config {unknown_keys(unknown)}")
    pages = _page_store_ids(config, "page_ids")
    databases = _page_store_ids(config, "database_ids")
    if not 1 <= len(pages) + len(databases) <= MAX_PAGE_STORE_IDS:
        raise BadConfigError(
            f"config.page_ids and config.database_ids: 1 to {MAX_PAGE_STORE_IDS} ids in all"
        )
    return {"page_ids": pages, "database_ids": databases}


def _recording_config(config: dict[str, Any]) -> dict[str, Any]:
    unknown = sorted(set(config) - {"provider", "ids"})
    if unknown:
        raise BadConfigError(f"unknown config {unknown_keys(unknown)}")
    provider = config.get("provider")
    if not isinstance(provider, str) or provider not in RECORDING_ID_RE:
        raise BadConfigError("config.provider: one of " + ", ".join(RECORDING_ID_RE))
    id_re = RECORDING_ID_RE[provider]
    raw_ids = config.get("ids")
    if not isinstance(raw_ids, list) or not raw_ids:
        raise BadConfigError(f"config.ids: a list of 1 to {MAX_RECORDING_IDS} ids")
    ids: list[str] = []
    for raw in raw_ids:
        # A meeting id may come as a JSON number; a bool is no id.
        value = str(raw) if isinstance(raw, int) and not isinstance(raw, bool) else raw
        if not isinstance(value, str) or not id_re.fullmatch(value):
            raise BadConfigError(f"config.ids: {shown(raw)} is not a meeting id (digits)")
        if value not in ids:
            ids.append(value)
    if len(ids) > MAX_RECORDING_IDS:
        raise BadConfigError(f"config.ids: at most {MAX_RECORDING_IDS} ids")
    return {"provider": provider, "ids": ids}


def parse_items(kind: str, items: list[Any], where: str = "items") -> list[dict[str, Any]]:
    """The stored form of `items` for `kind`, duplicates dropped (a later item of the
    same type and id replaces the earlier one); BadConfigError when unusable, naming
    the field the caller sent them in (`where`). It does not count them: the op does, once
    short ids are resolved."""
    return unique_items([_item(kind, raw, f"{where}[{n}]") for n, raw in enumerate(items)])


def unique_items(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """`items` with a later one of the same type and id replacing an earlier one."""
    found: dict[str, dict[str, Any]] = {}
    for item in items:
        key = item_key(item)
        found.pop(key, None)  # re-inserted, so a later item also takes the later place
        found[key] = item
    return list(found.values())


def check_filters(items: list[dict[str, Any]], include: list[str]) -> None:
    """Refuse a filter whose `kinds` share none with `include`: it would list nothing on
    every turn."""
    for item in items:
        if item["type"] == "filter" and "kinds" in item and not set(item["kinds"]) & set(include):
            kinds = ", ".join(item["kinds"])
            raise BadConfigError(f"a filter's kinds ({kinds}): none of them is in include")


def max_items(kind: str) -> int:
    """Items a source of `kind` holds, at most. A tracker or page-store turn reads every
    item on every pass and its listing has no pass-time bound, so those keep their 20; a
    `gdrive` turn stops at the pass deadline between walk levels and between items, though
    it walks its recursive folders and reads each `file` item's metadata on every pass."""
    limits = {"linear": MAX_PROJECTS, "notion": MAX_PAGE_STORE_IDS, "slack": MAX_SLACK_CHANNELS}
    return limits.get(kind, MAX_ITEMS)


def item_key(item: dict[str, Any]) -> str:
    """What makes two items the same: type and id, or a filter's every field."""
    if "id" in item:
        return f"{item['type']}:{item['id']}"
    if "slug_id" in item:
        return f"{item['type']}:slug:{item['slug_id']}"
    return json.dumps(item, sort_keys=True)


def _item(kind: str, raw: Any, where: str) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise BadConfigError(f"{where}: an object with a `type`")
    types = ITEM_FIELDS[kind]
    item_type = raw.get("type")
    if not isinstance(item_type, str) or item_type not in types:
        raise BadConfigError(f"{where}.type: one of " + ", ".join(types))
    unknown = sorted(set(raw) - types[item_type] - {"type"})
    if unknown:
        raise BadConfigError(f"{where}: unknown {unknown_keys(unknown)}")
    if item_type == "filter":
        return _filter_item(raw, where)
    if item_type == "project":
        return _project_item(raw, where)
    if item_type == "channel":
        return _channel_item(raw, where)
    item_id = raw.get("id")
    if item_type in ("page", "database"):
        normal = _page_store_id(item_id) if isinstance(item_id, str) else ""
        if not normal:
            raise BadConfigError(f"{where}.id: {shown(item_id)} is not an id (32 hex digits)")
        return {"type": item_type, "id": normal}
    if not isinstance(item_id, str) or not _FOLDER_ID_RE.fullmatch(item_id):
        raise BadConfigError(
            f"{where}.id: {shown(item_id)} is not an id (letters, digits, - and _)"
        )
    if item_type != "folder":
        return {"type": item_type, "id": item_id}
    recursive = raw.get("recursive", False)
    if not isinstance(recursive, bool):
        raise BadConfigError(f"{where}.recursive: true or false")
    return {"type": "folder", "id": item_id, "recursive": recursive}


def _project_item(raw: dict[str, Any], where: str) -> dict[str, Any]:
    if ("id" in raw) == ("slug_id" in raw):
        raise BadConfigError(f"{where}: an `id` (a UUID) or a `slug_id`, not both")
    if "slug_id" in raw:
        slug_id = raw["slug_id"]
        value = slug_id.strip().lower() if isinstance(slug_id, str) else ""
        if not _PROJECT_SLUG_ID_RE.fullmatch(value):
            raise BadConfigError(f"{where}.slug_id: {shown(slug_id)} is not a project's short id")
        return {"type": "project", "slug_id": value}
    project = raw["id"]
    value = project.strip().lower() if isinstance(project, str) else ""
    if not _PROJECT_ID_RE.fullmatch(value):
        raise BadConfigError(f"{where}.id: {shown(project)} is not a project id (a UUID)")
    return {"type": "project", "id": value}


def channel_ids(values: Iterable[str]) -> list[str]:
    """Slack channel ids as a source's items hold them: stripped, upper-cased, each once,
    in the order given."""
    return list(dict.fromkeys(v.strip().upper() for v in values))


def _channel_item(raw: dict[str, Any], where: str) -> dict[str, Any]:
    """A Slack channel by its id, upper-cased; a `read_from` sent back as list answers it
    is dropped."""
    channel = raw.get("id")
    value = channel.strip().upper() if isinstance(channel, str) else ""
    if not SLACK_CHANNEL_ID_RE.fullmatch(value):
        raise BadConfigError(
            f"{where}.id: {shown(channel)} is not a public channel id (C followed by capitals "
            "and digits)"
        )
    return {"type": "channel", "id": value}


def _filter_item(raw: dict[str, Any], where: str) -> dict[str, Any]:
    item: dict[str, Any] = {"type": "filter"}
    if "name_contains" in raw:
        name = raw["name_contains"]
        if not isinstance(name, str) or not _NAME_FRAGMENT_RE.fullmatch(name.strip()):
            raise BadConfigError(f"{where}.name_contains: 1 to 100 printable characters")
        item["name_contains"] = name.strip()
    if "kinds" in raw:
        kinds = raw["kinds"]
        if (
            not isinstance(kinds, list)
            or not kinds
            or not all(isinstance(k, str) and k in GDRIVE_MIME_TYPES for k in kinds)
        ):
            raise BadConfigError(f"{where}.kinds: a list of " + ", ".join(GDRIVE_MIME_TYPES))
        item["kinds"] = [k for k in GDRIVE_MIME_TYPES if k in kinds]
    if "modified_after" in raw:
        when = raw["modified_after"]
        if not isinstance(when, str) or not _valid_date(when):
            raise BadConfigError(f"{where}.modified_after: a date, YYYY-MM-DD")
        item["modified_after"] = when
    if "in" in raw:
        folder = raw["in"]
        if not isinstance(folder, str) or not _FOLDER_ID_RE.fullmatch(folder):
            raise BadConfigError(f"{where}.in: a folder id (letters, digits, - and _)")
        item["in"] = folder
    if len(item) == 1:
        raise BadConfigError(
            f"{where}: a filter names at least one of name_contains, kinds, modified_after, in"
        )
    return item


def _valid_date(value: str) -> bool:
    if not _DATE_RE.fullmatch(value):
        return False
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def items_from_config(kind: str, config: dict[str, Any]) -> list[dict[str, Any]]:
    """The items the id-list `config` of `kind` names, in its order; [] for a kind
    without items. The config was checked when it was stored."""
    if kind == "gdrive":
        return [
            {"type": "folder", "id": f, "recursive": False} for f in config.get("folder_ids") or []
        ]
    if kind == "notion":
        return [{"type": "page", "id": p} for p in config.get("page_ids") or []] + [
            {"type": "database", "id": d} for d in config.get("database_ids") or []
        ]
    if kind == "linear":
        return [{"type": "project", "id": p} for p in config.get("project_ids") or []]
    return []


def config_from_items(
    kind: str, items: list[dict[str, Any]], include: list[str]
) -> dict[str, Any] | None:
    """The id-list config form of `items` (at most `max_items(kind)`, as the ops count
    them), or None when it cannot hold them (`fits_id_list`)."""
    if not fits_id_list(kind, items):
        return None
    ids = [str(item["id"]) for item in items]
    if kind == "gdrive":
        return {"folder_ids": ids, "include": list(include)}
    if kind == "notion":
        return {
            "page_ids": item_ids(items, "page"),
            "database_ids": item_ids(items, "database"),
        }
    return {"project_ids": ids}


def fits_id_list(kind: str, items: list[dict[str, Any]]) -> bool:
    """Whether the id-list config form holds `items`: not when an item is a gdrive item
    other than a plain folder, there are more folders than the form holds, or a project
    is named only by its short id."""
    if not items or not all(item.get("id") for item in items):
        return False
    if kind == "gdrive":
        plain = all(i["type"] == "folder" and not i.get("recursive") for i in items)
        return plain and len(items) <= MAX_FOLDERS
    return kind in ("notion", "linear")


def item_ids(items: list[dict[str, Any]], item_type: str) -> list[str]:
    """The ids of the items of one type, in order."""
    return [str(i["id"]) for i in items if i["type"] == item_type and i.get("id")]


def unread_file_note(mime: str) -> str:
    """Why a `file` item of the store's type `mime` lists nothing."""
    if mime == _FOLDER_MIME:
        return "a folder; add it as a folder item"
    if mime in GDRIVE_MIME_TYPES.values():
        return "not a kind the source's include names; name its kind in include"
    return f"{shown(mime)} is a type the sync does not read"


def include_mime_types(include: list[str], kinds: list[str] | None = None) -> list[str]:
    """The file types `include` names, narrowed to a filter's `kinds` when given."""
    return [GDRIVE_MIME_TYPES[k] for k in include if kinds is None or k in kinds]


def include_in(config: dict[str, Any]) -> list[str]:
    """The file kinds a `gdrive` config reads: its `include`, or the default."""
    return list(config.get("include") or GDRIVE_DEFAULT_INCLUDE)


def stored_items(raw: str) -> list[dict[str, Any]]:
    """A row's stored items, or [] (the source's config names them)."""
    try:
        data = json.loads(raw or "[]")
    except (ValueError, RecursionError):
        return []
    return [i for i in data if isinstance(i, dict)] if isinstance(data, list) else []


def options_in(kind: str, config: dict[str, Any]) -> dict[str, Any]:
    """The options alone of a config, without the ids its items came from."""
    if kind in ("recording", "slack"):
        return config
    return {"include": include_in(config)} if kind == "gdrive" else {}


def worker_source_marker(source_kind: str, legacy_kind: str, mode: str) -> bool:
    """Recognize any marker on the raw columns, as `WORKER_HISTORY` does; a partially
    written worker row is never native."""
    return "mcp" in (source_kind, legacy_kind) or mode == "worker"


def is_worker_source(src: KnowledgeSource) -> bool:
    return src.worker_history is not None or worker_source_marker(
        src.kind, legacy_kind="", mode=src.credential_mode
    )


# The migration that adds `worker_subject`: an assigned source is written only once
# every live process runs it.
ASSIGNED_SOURCE_MIGRATION = 124


def retired(src: KnowledgeSource, pending_delete: bool) -> KnowledgeSource:
    """The inactive row a retired source leaves. It holds no credential, and a crawl's
    selected addresses, approval and registrant go with it: retirement needs none."""
    row = replace(
        src, active=False, credential_enc="", secret_enc="", pending_delete=pending_delete
    )
    if src.credential_mode == "crawl":
        row = replace(row, crawl_options={}, approval_enc="", registrant_subject="")
    return row


def is_assigned(src: KnowledgeSource) -> bool:
    """Whether `src` is a source an administrator assigned to a worker subject, whose
    copies live in the namespace itself. A row a build without the column rewrote has
    no subject and is not one."""
    return (
        src.credential_mode == "worker"
        and src.access == NAMESPACE_ACCESS
        and src.worker_subject != ""
    )


def served(src: KnowledgeSource) -> bool:
    """Whether this build serves `src`: one shown to every reader of its namespace. A
    mirrored one, or any `access` a later build writes, is that build's."""
    return (
        src.credential_mode == "shared"
        and src.access == NAMESPACE_ACCESS
        and not is_worker_source(src)
    )


def mines(src: KnowledgeSource) -> bool:
    """Whether the sync worker mines `src`'s documents for decisions: a source this
    build serves, with `mine_decisions` on. A mirrored document is shown only to the
    readers its list admits and a decision row to every reader of the namespace, and a
    source assigned to a worker subject is written by that subject's uploads: neither
    is mined, whatever the row holds."""
    return served(src) and src.mine_decisions


def mirror_synced(src: KnowledgeSource) -> bool:
    """Whether the sync worker writes `src` into its namespace's mirror: a mirrored
    folder-store source or a person's connected page/project source."""
    if is_worker_source(src):
        return False
    return src.access == MIRRORED_ACCESS and (
        (src.kind == "gdrive" and src.credential_mode in {"shared", "connected", "crawl"})
        or (src.credential_mode == "connected" and src.kind in {"notion", "linear"})
    )


def turn_mapped(src: KnowledgeSource) -> bool:
    """Whether `src`'s meeting and chat documents get turn maps, from its sync
    (`discussion_writes.write_item`) or, for the transcripts an older build wrote, from
    the turn backfill: a Zoom recording source's transcripts, a Drive source's Meet
    exports and a Slack source's threads and channel-days. A recording source of a
    removed provider keeps transcripts that never get one."""
    if src.kind == "recording":
        return src.config.get("provider") == "zoom"
    return src.kind in {"gdrive", "slack"}


# `AccessRule.reader_policy`: who reads the copies a source stores
# (docs/features/knowledge.md, Who reads a source's copies).
POLICY_COLLECTION_WIDE = "collection_wide"  # every reader of the namespace or collection
POLICY_SOURCE_PERMISSION_CHECKED = "source_permission_checked"  # a reader the provider admits
POLICY_OWNER_ONLY = "owner_only"  # the source's owner
# The owner, and each member who links their own account, through that account.
POLICY_CURRENT_TEAM_ACCESS = "current_team_access"
POLICY_UNAVAILABLE = "unavailable"  # nobody, for `reason`
POLICY_NOT_STATED = "not_stated"  # the answer does not say; never "nobody"
# `AccessRule.reason`: the switch that stops every read of an `unavailable` source.
REASON_AUTH_OFF = "auth_off"
REASON_MIRRORED_SOURCES_OFF = "mirrored_sources_off"
REASON_WORKER_COPIES_OFF = "worker_copies_off"  # a copied worker source, copies off
REASON_WORKER_PAUSED = "worker_paused"  # a paused worker registration
# `AccessRule.limits`: the provider's shares the permission check does not follow.
LIMIT_GROUPS_NOT_EXPANDED = "groups_not_expanded"
LIMIT_SELECTED_GROUPS_ONLY = "selected_groups_only"
LIMIT_LINK_SHARES_NOT_READ = "link_shares_not_read"


@dataclass(frozen=True)
class AccessRule:
    """Who reads the copies a source stores, as `list`, `inspect` and `add` answer it."""

    reader_policy: str
    reason: str = ""
    # Whether the source's mode stores copies; None when the rule is not stated, or
    # does not claim the copy state (`worker_access_rule`).
    stores_copy: bool | None = None
    limits: tuple[str, ...] = ()


def owner_only(src: KnowledgeSource) -> bool:
    """Whether only the source's owner reads its copies: a connected page-store source,
    whose turn reads no share list, so its documents are written with the owner alone."""
    return src.credential_mode == "connected" and src.kind == "notion"


def takes_later_matches(kind: str, items: list[dict[str, Any]]) -> bool:
    """Whether a later pass may bring in documents the items do not name now: false only
    when every item of a `gdrive` source is one `file`. A folder, drive, filter, page,
    database or project, and a recording source, list a set on each pass."""
    return not (kind == "gdrive" and items and all(i.get("type") == "file" for i in items))


def access_rule(
    src: KnowledgeSource, *, auth_on: bool, mirrors_on: bool, team_reads_on: bool, copies_on: bool
) -> AccessRule:
    """The rule of `src`, the first that matches. `auth_on`: the deployment requires
    sign-in; `mirrors_on`: it serves connected and crawl sources and a worker source's
    live reads; `team_reads_on` and `copies_on`: it serves a worker source's team reads
    and keeps its copies. An assigned source has one policy: the namespace reads the
    copy it always keeps. A source worker's registration states `worker_access_rule`. A
    worker row this build cannot read as one, and an `access` or mode this build does
    not write, state no rule, never `collection_wide`; a switch that stops every read
    answers `unavailable`."""
    if is_assigned(src):
        return AccessRule(POLICY_COLLECTION_WIDE, stores_copy=True)
    if is_worker_source(src):
        # That module imports this one.
        from server.knowledge.domain.mcp_worker_source import (
            WorkerSourceRefused,
            decode_worker_source,
            worker_access_rule,
        )

        try:
            config, _ = decode_worker_source(src)
        except WorkerSourceRefused:
            return AccessRule(POLICY_NOT_STATED)
        return worker_access_rule(
            config,
            auth_on=auth_on,
            mirrors_on=mirrors_on,
            team_reads_on=team_reads_on,
            copies_on=copies_on,
        )
    if served(src):
        return AccessRule(POLICY_COLLECTION_WIDE, stores_copy=True)
    if not mirror_synced(src):
        return AccessRule(POLICY_NOT_STATED)
    if not auth_on:
        return AccessRule(POLICY_UNAVAILABLE, REASON_AUTH_OFF, stores_copy=True)
    if src.credential_mode in ("connected", "crawl") and not mirrors_on:
        return AccessRule(POLICY_UNAVAILABLE, REASON_MIRRORED_SOURCES_OFF, stores_copy=True)
    if owner_only(src):
        return AccessRule(POLICY_OWNER_ONLY, stores_copy=True)
    if src.kind == "linear":
        return AccessRule(POLICY_SOURCE_PERMISSION_CHECKED, stores_copy=True)
    if src.kind == "gdrive":
        # Only a crawl reads group members, and only of the groups it selects.
        crawl = src.credential_mode == "crawl"
        groups = LIMIT_SELECTED_GROUPS_ONLY if crawl else LIMIT_GROUPS_NOT_EXPANDED
        return AccessRule(
            POLICY_SOURCE_PERMISSION_CHECKED,
            stores_copy=True,
            limits=(groups, LIMIT_LINK_SHARES_NOT_READ),
        )
    # A kind the sync gains states no rule until a row above names it.
    return AccessRule(POLICY_NOT_STATED)


def id_list_config(src: KnowledgeSource) -> dict[str, Any] | None:
    """The config a build without items reads for `src`, or None when that build must
    not read it, so `src` is stored with `kind` empty: a source it cannot express, or
    one this build does not serve, whose documents that build would show to every
    reader. `list`, `inspect` and `update` answer the same `config`."""
    if not served(src):
        return None
    if src.kind == "recording":
        return src.config
    return config_from_items(src.kind, src.items, include_in(src.config))


def stored_config(src: KnowledgeSource) -> dict[str, Any]:
    """What `config_json` holds: the id-list config, or the options alone."""
    config = id_list_config(src)
    return options_in(src.kind, src.config) if config is None else config


def json_object(raw: str) -> dict[str, Any]:
    """A stored JSON object (a source's config, a sync state), or {} when it is not one."""
    try:
        data = json.loads(raw or "{}")
    except (ValueError, RecursionError):
        return {}
    return data if isinstance(data, dict) else {}


# Which bound cut a source's last turn short; '' means the turn ran to its end. A closed
# set: nothing else is written or answered.
CUT_DOCUMENTS = "documents"  # the pass's document bound was spent
CUT_TIME = "time"  # the pass's time budget was spent
CUT_RATE_LIMITED = "rate_limited"  # the source limited the requests
# The source's own reader stopped before the end of its listing: a listing the store
# could not search whole, an item that listed nothing, a result the store cut.
CUT_READER_BOUND = "reader_bound"
CUT_REASONS = (CUT_DOCUMENTS, CUT_TIME, CUT_RATE_LIMITED, CUT_READER_BOUND)

# The files of one source whose write a required regression suite holds are recorded
# in its sync state up to this many; past it a held file is counted and not recorded.
CHECKS_HELD_RECORDED = 500  # not a setting: it bounds one source's stored sync state
# The held files a source's status lists, by address; `checks_held_total` counts all.
CHECKS_HELD_SHOWN = 20  # not a setting: a wire bound the status's readers rely on

# The parts of a stored sync state a reader sees, with their types. The rest
# (`full`, `full_listed_at`, `file_waits`, `waits_reset_for`, `retry_granted_for`,
# `request_idle_at`, `push_delivered_at`, `cut_at`, and a page store's `child_pages`) is
# the worker's own bookkeeping. `checks_held` and `checks_held_total` are derived from
# the stored record of held files (`sync_of`).
SYNC_FIELDS: dict[str, type] = {
    "requested_at": str,
    "last_synced_at": str,
    "status": str,
    "documents_seen": int,
    "changed": int,
    "removed": int,
    "unconverted": int,
    "unconverted_reasons": dict,
    "skipped": int,
    "error": str,
    "cut_reason": str,
    "pending_extract": int,
    "last_extracted_at": str,
    "extracted": int,
    "flagged_pinned": int,
    "unextracted": int,
    "extract_error": str,
    "checks_held": list,
    "checks_held_total": int,
    # A Slack source's: when its next request may go out after Slack limited it, and
    # up to when its follow-the-store legs reflect Slack's changes.
    "next_due_at": str,
    "slack_changes_reflected_at": str,
    "slack_reply_edits_reflected_at": str,
    "slack_old_reply_edits_reflected_at": str,
}


def meeting_id_of(metadata: Mapping[str, Any], title: str) -> str:
    """A stored recording transcript's meeting id: `metadata["source_meeting_id"]` when it
    is a string `RECORDING_ID_RE["zoom"]` accepts, else the id in a listing title
    (`LISTING_TITLE_RE`), else ''. A title a speaker erasure rewrote names none."""
    stated = metadata.get("source_meeting_id")
    if isinstance(stated, str) and RECORDING_ID_RE["zoom"].fullmatch(stated):
        return stated
    found = LISTING_TITLE_RE.match(title or "")
    return found.group(1) if found else ""


def sync_of(detail: str) -> dict[str, Any]:
    """The parts of a stored sync state a reader sees, each of its type; {} before
    any request or pass. The cut reason is the last turn's alone: a turn that stamps
    `last_synced_at` and leaves `cut_at` (a build without the field wrote it) shows none,
    and neither does a stored word outside `CUT_REASONS`. The files a required
    regression suite holds are listed by address, at most `CHECKS_HELD_SHOWN`, each
    with the hash results are recorded under; `checks_held_total` counts every one, the
    ones past the record's bound included."""
    state = json_object(detail)
    shown = {k: v for k, t in SYNC_FIELDS.items() if isinstance(v := state.get(k), t)}
    cut_at = state.get("cut_at")
    of_last_turn = isinstance(cut_at, str) and cut_at == state.get("last_synced_at")
    if not of_last_turn or shown.get("cut_reason") not in CUT_REASONS:
        shown.pop("cut_reason", None)
    shown.update(checks_held_shown(state))
    # Governed state Loom could not read blocks the source whatever its last turn did:
    # governance can block a source whose sync is off.
    blocked = state.get("blocked")
    if isinstance(blocked, list) and (reasons := [r for r in blocked if isinstance(r, str)]):
        shown["status"], shown["reason"] = "blocked", reasons[0]
    return shown


def checks_held_shown(state: dict[str, Any]) -> dict[str, Any]:
    """`checks_held` and `checks_held_total` as a source's status serves them, from its
    sync state: the first CHECKS_HELD_SHOWN recorded entries by address, each in the
    fields of the refusal's entry, and how many the source holds. {} when it holds
    none."""
    records, total = checks_held_in(state)
    if not total:
        return {}
    records.sort(key=lambda r: str(r.get("source_uri") or ""))
    return {
        "checks_held": [_held_entry(r) for r in records[:CHECKS_HELD_SHOWN]],
        "checks_held_total": total,
    }


def checks_held_in(state: dict[str, Any]) -> tuple[list[dict[str, Any]], int]:
    """A sync state's records of the files a required regression suite holds, and how
    many it holds: the recorded ones and those past the record's bound."""
    held = state.get("checks_held")
    records = [r for r in held.values() if isinstance(r, dict)] if isinstance(held, dict) else []
    over = state.get("checks_held_over")
    return records, len(records) + (over if isinstance(over, int) else 0)


def _held_entry(record: dict[str, Any]) -> dict[str, Any]:
    """One recorded held file as a source's status serves it: the fields of the
    refusal's entry for the address."""
    return {
        "source_uri": str(record.get("source_uri") or ""),
        "suite": str(record.get("suite") or ""),
        "revision": int(record.get("suite_revision") or 0),
        "state": str(record.get("state") or ""),
        "passed": int(record.get("passed") or 0),
        "failed": int(record.get("failed") or 0),
        "unavailable": int(record.get("unavailable") or 0),
        "content_sha256": str(record.get("content_sha256") or ""),
    }


def prompt_not_before(detail: dict[str, Any], *, gap_s: float, hold_s: float) -> datetime | None:
    """The earliest time the request worker may start a turn on a source with the sync
    state `detail`: `gap_s` after its last turn finished, so a source gets one turn per
    gap however often it is asked for, and `hold_s` after a turn that served a request
    found nothing to write (`request_idle_at`), so requests that concern none of the
    source's documents start one turn per hold. None for a source no turn has finished
    on, which may start at once."""
    waits = (("last_synced_at", gap_s), ("request_idle_at", hold_s))
    times = [
        at + timedelta(seconds=wait_s)
        for key, wait_s in waits
        if (at := _aware(detail.get(key))) is not None
    ]
    return max(times, default=None)


def _aware(stored: Any) -> datetime | None:
    """A stored ISO time with its offset, or None when it is not one."""
    try:
        at = datetime.fromisoformat(str(stored or ""))
    except ValueError:
        return None
    return at if at.tzinfo is not None else None


# What a namespace's readers see of a mirrored source's sync: never its counts, its
# reasons or its error text, which describe what the mirror holds.
_MIRRORED_SYNC_SHOWN = frozenset({"requested_at", "last_synced_at", "status"})
# What the extraction leg records about documents that wait. With mining off none
# waits and the leg leaves the source out, so the stored values describe nothing.
_WAITING_TO_BE_MINED = frozenset({"pending_extract", "extract_error"})


def sync_shown(src: KnowledgeSource, detail: str) -> dict[str, Any]:
    """The sync state the namespace's readers are shown for `src` (`sync_of`)."""
    shown = sync_of(detail)
    if not served(src):
        return {k: v for k, v in shown.items() if k in _MIRRORED_SYNC_SHOWN}
    if not src.mine_decisions:
        return {k: v for k, v in shown.items() if k not in _WAITING_TO_BE_MINED}
    return shown


__all__ = [
    "ASSIGNED_SOURCE_MIGRATION",
    "BACKFILL_KEY_PREFIX",
    "CHECKS_HELD_RECORDED",
    "CHECKS_HELD_SHOWN",
    "CUT_DOCUMENTS",
    "CUT_RATE_LIMITED",
    "CUT_READER_BOUND",
    "CUT_REASONS",
    "CUT_TIME",
    "DEFAULT_BACKFILL_DAYS",
    "DOCUMENT_MAPS",
    "GDRIVE_DEFAULT_INCLUDE",
    "GDRIVE_MIME_TYPES",
    "ITEM_FIELDS",
    "KINDS",
    "LISTING_TITLE_RE",
    "LIMIT_GROUPS_NOT_EXPANDED",
    "LIMIT_LINK_SHARES_NOT_READ",
    "LIMIT_SELECTED_GROUPS_ONLY",
    "MAX_DEPTH",
    "MAX_FOLDERS",
    "MAX_BACKFILL_DAYS",
    "MAX_ITEMS",
    "MAX_PAGE_STORE_IDS",
    "MAX_PROJECTS",
    "MAX_RECORDING_IDS",
    "MAX_SLACK_CHANNELS",
    "MAX_WALK_FOLDERS",
    "MIRRORED_ACCESS",
    "NAMESPACE_ACCESS",
    "POLICY_COLLECTION_WIDE",
    "POLICY_CURRENT_TEAM_ACCESS",
    "POLICY_NOT_STATED",
    "POLICY_OWNER_ONLY",
    "POLICY_SOURCE_PERMISSION_CHECKED",
    "POLICY_UNAVAILABLE",
    "REASON_AUTH_OFF",
    "REASON_MIRRORED_SOURCES_OFF",
    "REASON_WORKER_COPIES_OFF",
    "REASON_WORKER_PAUSED",
    "RECORDING_ID_RE",
    "SAMPLE_ITEMS",
    "SLACK_CHANNEL_ID_RE",
    "SLACK_SOURCE_MIGRATION",
    "STATE_KEY_PREFIX",
    "SYNC_FIELDS",
    "SYNC_STATE_CONSUMER",
    "SYNC_STATE_COPY",
    "SYNC_WORKER_ACTOR",
    "AccessRule",
    "KnowledgeSource",
    "WorkerSourceHistory",
    "access_rule",
    "backfill_state_at",
    "channel_ids",
    "check_filters",
    "config_from_items",
    "fits_id_list",
    "home",
    "id_list_config",
    "include_in",
    "include_mime_types",
    "is_assigned",
    "is_worker_source",
    "item_ids",
    "item_key",
    "items_from_config",
    "json_object",
    "meeting_id_of",
    "max_items",
    "mines",
    "mirror_synced",
    "mirror_uri",
    "mirror_uri_suffix",
    "normalize_name",
    "options_in",
    "owner_only",
    "parse_config",
    "parse_include",
    "parse_items",
    "prompt_not_before",
    "served",
    "shown",
    "source_id_tag",
    "source_metadata",
    "source_tag",
    "source_tags",
    "state_key",
    "stored_config",
    "sync_of",
    "sync_shown",
    "takes_later_matches",
    "turn_mapped",
    "unique_items",
    "unknown_keys",
    "unread_file_note",
    "valid_name",
    "worker_source_marker",
]
