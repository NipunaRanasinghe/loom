"""knowledge.source.* — the document sources a namespace's admins, or its writers
from their own connected accounts, register for Loom to pull from.

Every op is addressed by the namespace the source's documents live in, so the
transport's namespace gate decides who may call: readers list and inspect and parse
links, and writers add, update, check, remove and ask for a sync. A shared source also
needs the namespace's admin for each of those. A connected source needs its owner, or
that admin for check, sync and remove; only an admin rotates. A crawl source needs, for
every op but list and inspect, a namespace admin who is also an org admin (see
`crawl_sources`). The credential is sealed at rest under its own purpose (one for a
source a build without items can read, another for the rest, see `store`), held in
memory only for a probe, and never returned or audited.

Nothing here fetches documents: the sync worker does, outside the request path
(`server.knowledge.app.source_sync`). `sync_now` records what the worker should do
next in the source's sync state, and marks it for the request worker, which starts the
turn of a source shown to every reader of its namespace within a minute (`start_soon`);
`remove(delete_documents=true)` records it on the inactive registry row it writes.

Every write of a namespace's sources, registry rows and sync state alike (add, a
worker source's registration or assignment, update, rotate, remove, sync_now, and the retirement
when the namespace goes: code.repo.remove, namespace.delete, collection.delete and
the erasure step `knowledge_sources.retire`), runs under `sources_lease`, which
serializes them; the probes run outside it.

Which documents are a source's: see `SYNC_WORKER_ACTOR`.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
import time
import uuid
from collections.abc import AsyncIterator, Container, Iterator, Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, NamedTuple

from server.auth import authz, machines
from server.auth.context import current_auth
from server.auth.personal_namespace import is_own_namespace
from server.auth.sharing import is_collection
from server.auth.single_user import acting_subject
from server.clients._checked_access import Credential
from server.code.domain.index.remote import written_ref
from server.core import ch, leases, pg, request_work, rmt_carry
from server.core.ch import sequential_reads
from server.core.datetimes import as_aware_utc, utc_now
from server.core.diagnostics import private_work
from server.core.errors import (
    AuthInsufficientError,
    BadConfigError,
    ErasureRunningError,
    NotFoundError,
    OverloadedError,
    PreconditionFailedError,
    SourcePausedError,
    SourceReplacedError,
    SourceRetiringError,
    ValidationError,
)
from server.core.hashing import sha256_text
from server.core.secrets_at_rest import seal, unseal
from server.identity.app.request_scope import request_narrowed
from server.knowledge.api.models_inspect import CascadeCounts
from server.knowledge.api.models_sources import (
    KnowledgeSourceAccessRule,
    KnowledgeSourceAddInput,
    KnowledgeSourceAddOutput,
    KnowledgeSourceAssignment,
    KnowledgeSourceChannel,
    KnowledgeSourceCheckInput,
    KnowledgeSourceCheckOutput,
    KnowledgeSourceCopyCounts,
    KnowledgeSourceDocument,
    KnowledgeSourceEntry,
    KnowledgeSourceExclusion,
    KnowledgeSourceInspectInput,
    KnowledgeSourceInspectOutput,
    KnowledgeSourceListInput,
    KnowledgeSourceListOutput,
    KnowledgeSourceParsedLink,
    KnowledgeSourceParseLinksInput,
    KnowledgeSourceParseLinksOutput,
    KnowledgeSourceProbe,
    KnowledgeSourceRemoveInput,
    KnowledgeSourceRemoveOutput,
    KnowledgeSourceRotateInput,
    KnowledgeSourceRotateOutput,
    KnowledgeSourceSync,
    KnowledgeSourceSyncNowInput,
    KnowledgeSourceSyncNowOutput,
    KnowledgeSourceUpdateInput,
    KnowledgeSourceUpdateOutput,
    KnowledgeSourceWorker,
    SourceDecisions,
)
from server.knowledge.app import (
    copy_bounds,
    copy_freshness,
    document_rules,
    document_state,
    legal_holds,
    source_access,
    source_probes,
    source_publication,
    source_titles,
    sources_queue,
)
from server.knowledge.app.code_readers import readable_repo
from server.knowledge.domain import source_controls as controls_domain
from server.knowledge.domain import source_exclusions as exclusions
from server.knowledge.domain import source_worker_schedule as schedule
from server.knowledge.domain import sources as domain
from server.knowledge.domain import store_check as check_domain
from server.knowledge.domain.assigned_source import (
    AssignedSourceConfig,
    AssignedSourceRefused,
    assigned_prefix,
    decode_assigned_source,
)
from server.knowledge.domain.discussion import TurnMap
from server.knowledge.domain.mcp_identity import ResourceIdentity
from server.knowledge.domain.mcp_worker_source import (
    HINTED_AT,
    WorkerSourceConfig,
    WorkerSourceRefused,
    decode_worker_source,
    encode_worker_source,
)
from server.knowledge.domain.source_links import (
    document_addresses,
    is_slack_message_link,
    parse_links,
)
from server.knowledge.domain.source_rules import Rule, parse_rule
from server.knowledge.domain.sources import KnowledgeSource
from server.knowledge.domain.transcripts import parse_time
from server.knowledge.store import discussion_turns, pg_source_lock
from server.knowledge.store import source_controls as controls_store
from server.knowledge.store import source_exclusions as exclusion_store
from server.knowledge.store import source_governance as gov_store
from server.knowledge.store import source_requests as request_markers
from server.knowledge.store import source_rules as rules_store
from server.knowledge.store import sources as store
from server.knowledge.store import store_check as check_store
from server.knowledge.store.source_retirements import REMOVED
from server.memory.app import decision_lineage
from server.memory.app.provenance import writer_actor
from server.observability import degradations
from server.observability.budget_shape import note_budget_shape
from server.operations.base import Role
from server.settings import settings

if TYPE_CHECKING:
    from server.knowledge.app.source_controls import GovernanceView

log = logging.getLogger(__name__)

_CREDENTIAL_PURPOSE = "knowledge_sources.credential"
# The purpose of a credential in `secret_enc`, which a build without items never reads.
_SECRET_PURPOSE = "knowledge_sources.secret"
# The migration that adds `source_kind`, `items_json` and `secret_enc`: a source stored
# with `kind` empty waits until every live process runs it.
_ITEMS_MIGRATION = 96
# Unreadable links a BAD_LINK message names, at most; the rest are counted.
_LINKS_NAMED = 10  # not a setting: a bound on one message
SOURCES_LEASE_WAIT_S = 5.0  # not a setting: how long a caller waits for a namespace's sources lease
_MIRRORED_REPO = "repo: a mirrored source's documents take no repository tag"


def _iso(value: Any) -> str:
    return as_aware_utc(value).isoformat() if isinstance(value, datetime) else ""


def _now_iso() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat()


def _request_stamp() -> str:
    """A sync request's `requested_at`, to the microsecond with the fraction always
    written: a turn's end clears only the request it read at its start, by equality,
    so two requests of one second must not share a stamp."""
    return utc_now().isoformat(timespec="microseconds")


def _asked(*, full: bool) -> dict[str, Any]:
    """A person's sync request, as the change to a sync state: its stamp, and the hold an
    empty turn left (`domain.prompt_not_before`) cleared, so the request waits the gap
    only."""
    return {"requested_at": _request_stamp(), "full": full, "request_idle_at": ""}


def credential_of(src: KnowledgeSource, *, warn: bool = True) -> str:
    """The source's credential, '' when it no longer opens."""
    if src.credential_mode != "shared":
        return ""  # A connected source never falls back to an ingestion credential.
    if src.secret_enc:
        return unseal(_SECRET_PURPOSE, src.secret_enc, warn=warn)
    return unseal(_CREDENTIAL_PURPOSE, src.credential_enc, warn=warn)


async def credential_for(src: KnowledgeSource, *, deadline: float) -> Credential:
    """A connected row selects only its exact owner and generation, never shared auth."""
    if src.credential_mode == "connected":
        from server.knowledge.app.connected_accounts import checked_for

        return await checked_for(src, deadline=deadline)
    if src.credential_mode != "shared":
        raise ValidationError(
            "the source credential mode is unavailable", code="CREDENTIAL_REFUSED"
        )
    return credential_of(src)


def _sealed(purpose: str, credential: str) -> str:
    """`credential` sealed for `purpose`; NO_ROOT_SECRET when the deployment cannot."""
    try:
        return seal(purpose, credential)
    except RuntimeError:
        raise ValidationError(
            "this deployment has no LOOM_JWT_SECRET, so a credential cannot be stored",
            code="NO_ROOT_SECRET",
        ) from None


def _require_sealable(credential: str) -> None:
    """NO_ROOT_SECRET before a probe when this deployment cannot store a credential."""
    _sealed(_CREDENTIAL_PURPOSE, credential)


def _with_credential(src: KnowledgeSource, credential: str) -> KnowledgeSource:
    """`src` with `credential` sealed where its storage rule puts it."""
    if domain.id_list_config(src) is not None:
        return dataclasses.replace(
            src, credential_enc=_sealed(_CREDENTIAL_PURPOSE, credential), secret_enc=""
        )
    return dataclasses.replace(
        src, credential_enc="", secret_enc=_sealed(_SECRET_PURPOSE, credential)
    )


def _stored_options(kind: str, items: list[dict[str, Any]], include: list[str]) -> dict[str, Any]:
    """The config a source of `items` stores: a `gdrive` source's `include`, checked
    against its filters; nothing for the other kinds."""
    if kind != "gdrive":
        return {}
    domain.check_filters(items, include)
    return {"include": include}


async def _require_fleet_for(kind: str, items: list[dict[str, Any]]) -> None:
    """Refuse a source that would be stored with `kind` empty while a live process of
    any deployment may run a build without items: it would list the source with no kind
    (docs/architecture/rolling-upgrades.md). An unread fleet refuses too. A `slack`
    source also waits for every live process to know its kind."""
    if kind == "slack":
        from server.knowledge.app.slack_sources import require_fleet

        await require_fleet()
    if kind == "recording" or domain.fits_id_list(kind, items):
        return
    if not await machines.fleet_at(ch.get_client(), _ITEMS_MIGRATION):
        raise OverloadedError(
            "not every Loom process reads a source of these items yet; retry once the "
            "rollout is done",
            retry_after_s=30,
        )


def _items_of(
    kind: str,
    items: list[dict[str, Any]],
    links: list[str],
    prefix: str = "",
    held: KnowledgeSource | None = None,
) -> list[dict[str, Any]]:
    """`items` and the items `links` name, checked, a refusal naming the fields they
    came in (`<prefix>items`, `<prefix>links`); BAD_LINK names the first links that
    name none or one of another kind, and counts the rest. A link to something `held`
    holds takes the held form (a recursive folder, a drive at its root); an item given
    for the same thing wins over the link."""
    given = domain.parse_items(kind, items, f"{prefix}items") if items else []
    linked: list[dict[str, Any]] = []
    unread: list[str] = []
    for parsed in parse_links(links):
        if parsed.unreadable:
            unread.append(f"{domain.shown(parsed.link)}: {parsed.unreadable[:100]}")
        elif parsed.kind != kind:
            unread.append(f"{domain.shown(parsed.link)}: a {parsed.kind} link, not {kind}")
        else:
            linked.append(parsed.item)
    if unread:
        more = f"; and {len(unread) - _LINKS_NAMED} more" if len(unread) > _LINKS_NAMED else ""
        message = f"unreadable {prefix}links: " + "; ".join(unread[:_LINKS_NAMED]) + more
        raise ValidationError(message, code="BAD_LINK")
    if held is not None:
        linked = _as_held(held, linked)
    keys = {domain.item_key(i) for i in given}
    return domain.unique_items(given + [i for i in linked if domain.item_key(i) not in keys])


def _without_drive_folders(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """`items` less each folder a shared drive of its id is given beside: the drive reads
    all the folder does."""
    drives = {i["id"] for i in items if i["type"] == "shared_drive"}
    return [i for i in items if not (i["type"] == "folder" and i.get("id") in drives)]


def _named(items: list[dict[str, Any]]) -> int:
    """How many things `items` (each once) name at least: a short id and an id may name
    the same project."""
    slugs = sum(1 for i in items if "slug_id" in i)
    return max(len(items) - slugs, slugs)


def _require_count(kind: str, items: list[dict[str, Any]], fields: list[str]) -> None:
    """BAD_CONFIG naming `fields` when `items` name more than a source of `kind` holds; a
    lower bound before short ids are resolved (`_named`)."""
    if _named(items) > domain.max_items(kind):
        sent = " and ".join(fields)
        raise BadConfigError(f"{sent}: at most {domain.max_items(kind)} items for a {kind} source")


def _include(include: list[str] | None, kind: str) -> list[str] | None:
    if include is None:
        return None
    if kind != "gdrive":
        raise BadConfigError("include: a gdrive source's option")
    return domain.parse_include(include)


def _registration(
    input: KnowledgeSourceAddInput, kind: str, sent: list[str]
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """The config and items an add registers, from its config or its items and links
    (the fields `sent`)."""
    if input.config is None and not sent:
        raise BadConfigError("give config, or items or links")
    if input.config is not None and sent:
        raise BadConfigError("config takes no items or links")
    include = _include(input.include, kind)
    if input.config is not None:
        if include is not None:
            raise BadConfigError("with config, give include inside it")
        config = domain.parse_config(kind, input.config)
        return domain.options_in(kind, config), domain.items_from_config(kind, config)
    if kind == "recording":
        raise BadConfigError("a recording source takes config, not items")
    items = _without_drive_folders(_items_of(kind, input.items or [], input.links or []))
    if not items:
        raise BadConfigError(f"{' and '.join(sent)}: 1 to {domain.max_items(kind)} items")
    _require_count(kind, items, sent)
    return _stored_options(kind, items, include or list(domain.GDRIVE_DEFAULT_INCLUDE)), items


async def _probe_new(
    input: KnowledgeSourceAddInput,
    kind: str,
    items: list[dict[str, Any]],
    config: dict[str, Any],
    backfill_days: int,
) -> tuple[KnowledgeSourceProbe, list[dict[str, Any]], dict[str, Any], dict[str, Any]]:
    """A new source's probe, its items and config as stored, and the sync state it
    starts with: a slack source's channels stamped and its workspace in its config."""
    if kind != "slack":
        probe, items = await _probe_items(kind, items, config, input.credential)
        return probe, items, config, {}
    from server.knowledge.app import slack_sources

    probe, config, found = await slack_sources.probe_for_add(items, backfill_days, input.credential)
    items = slack_sources.stamp(items, utc_now())
    return probe, items, config, slack_sources.initial_state(items, found, config)


async def _probe_items(
    kind: str,
    items: list[dict[str, Any]],
    config: dict[str, Any],
    credential: Credential,
    suffix: str = "",
) -> tuple[KnowledgeSourceProbe, list[dict[str, Any]]]:
    """Probe the sample of `items` (`source_probes.sample`); the probe and `items` as
    the store names them, each once (a recursive folder the probe found is a shared
    drive's root becomes that drive). A refusal about one item ends with `suffix`."""
    checked = source_probes.sample(items, kind)
    with _store_refusals(suffix):
        found = await source_probes.probe(kind, config, credential, items=checked)
    if found.trashed:
        message = f"the source could not be listed: file {found.trashed[0]}: in the trash"
        raise ValidationError(f"{message}; restore it first{suffix}", code="SOURCE_UNREACHABLE")
    if found.foreign:
        fid, mime = next(iter(found.foreign.items()))
        message = f"file {fid}: {domain.unread_file_note(mime)}"
        raise BadConfigError(message + suffix)
    if found.items:
        items = domain.unique_items(items[: len(items) - len(checked)] + found.items)
    return _probe_answer(found, len(checked), len(items)), items


def _probe_answer(found: source_probes.Probe, checked: int, of: int) -> KnowledgeSourceProbe:
    """What a probe of `checked` of a source's `of` items found, as an op answers it."""
    return KnowledgeSourceProbe(
        documents=found.documents,
        more=found.more,
        sample=found.sample,
        checked=checked,
        sampled=checked < of,
        # A slack probe's channels, in item order, with what Slack answered of each.
        channels=[
            KnowledgeSourceChannel(id=i, name=found.names.get(i, ""), status=status)
            for i, status in found.statuses.items()
        ],
        participants=found.participants,
        missing_scope=found.missing_scope,
    )


async def _source_refusal(org: str, namespace: str) -> ValidationError | None:
    """Why `namespace` takes no source, or None. A person's own place (PERSONAL_NAMESPACE):
    a user erasure erases what the person wrote there, and a source's documents are the
    sync worker's, so they would stay. A namespace whose directory row is inactive, or a
    collection the tree no longer holds (NAMESPACE_INACTIVE): the sync skips it and no
    delete reaches it."""
    # Through identity's app layer (the package contract allows no cross-plane store
    # import), imported here since server.identity.app.namespace imports this module.
    from server.identity.app.collections import in_tree

    row = await store.directory_row(org, namespace)
    if is_personal_namespace(namespace, claimed_at_signup=row.claimed_at_signup):
        return ValidationError(
            f"{namespace!r} is a person's own collection or namespace and holds no "
            "document source; register it on a shared one",
            code="PERSONAL_NAMESPACE",
        )
    gone = is_collection(namespace) and not await in_tree(org, namespace)
    if gone or row.inactive:
        return ValidationError(
            f"{namespace!r} is not an active namespace", code="NAMESPACE_INACTIVE"
        )
    return None


def is_personal_namespace(namespace: str, *, claimed_at_signup: bool) -> bool:
    """Whether `namespace` is a person's own place: a name of that form, or a namespace
    claimed at signup, whose directory row names the namespace itself as its owner. The
    caller holds that row, stored or about to be written, and says what it shows."""
    return is_own_namespace(namespace) or claimed_at_signup


async def _require_no_erasure(org: str, namespace: str, *, ch: Any = None) -> None:
    """Refuse a new source while an erasure of the namespace will still run: its first step
    may have read the sources already, so what a later source wrote would outlast it."""
    # Imported here: the erasure saga imports this module.
    from server.erasure.app import ledger_reads
    from server.erasure.domain.scopes import may_cover

    for row in await ledger_reads.open_namespace_erasures(org, ch=ch):
        if may_cover(str(row["scope_type"]), str(row["scope_value"]), namespace):
            raise ErasureRunningError(
                f"an erasure of {namespace!r} will still run; change its sources once it finishes"
            )


async def _require_source_namespace(org: str, namespace: str) -> None:
    if refusal := await _source_refusal(org, namespace):
        raise refusal


def _require_self_service() -> None:
    """Refuse an op that takes a member's credential while the operator has turned
    self-service document sources off, before any probe or write."""
    if not settings.knowledge_source_self_service_enabled:
        raise ValidationError(
            "adding a document source or rotating its credential is off on this "
            "deployment (LOOM_KNOWLEDGE_SOURCE_SELF_SERVICE_ENABLED); ask the operator",
            code="SELF_SERVICE_OFF",
        )


def _require_kind(kind: str) -> None:
    if kind not in domain.KINDS:
        raise ValidationError(
            f"kind {domain.shown(kind)} is not served; one of: {', '.join(domain.KINDS)}",
            code="BAD_KIND",
        )


async def _source_or_404(org: str, namespace: str, name: str) -> KnowledgeSource:
    src = await store.get_source(org, namespace, domain.normalize_name(name))
    if src is None:
        raise NotFoundError(
            f"no document source {domain.shown(name)} in {namespace!r}", code="SOURCE_NOT_FOUND"
        )
    return src


def _require_served(src: KnowledgeSource) -> None:
    """This build's ops serve only sources shown to every reader of the namespace; its
    sync worker writes a mirrored `gdrive` one into the mirror (`mirror_synced`), and
    a later build serves it."""
    if not domain.served(src):
        raise ValidationError(
            f"source {src.name!r} is not served by this server yet (access "
            f"{src.access!r}); retry once the deployment's upgrade completes",
            code="SOURCE_NOT_SERVED",
        )


def _wire_kind(src: KnowledgeSource) -> str:
    # Any worker marker reads as `mcp`, so a client can tell every worker row apart.
    return "mcp" if domain.is_worker_source(src) else src.kind


async def _require_source_admin(org: str, namespace: str) -> None:
    if not await authz.row_in_scope(org, namespace, Role.ADMIN):
        raise await authz.scope_refusal(
            "a namespace administrator is required for a shared source", Role.ADMIN, org, namespace
        )


def _require_native(src: KnowledgeSource) -> None:
    if domain.is_worker_source(src):
        raise ValidationError(
            f"source {src.name!r} is a worker source, which this operation does not manage; "
            "retrying does not change that",
            code="SOURCE_WORKER_OWNED",
        )


@contextlib.contextmanager
def _store_refusals(suffix: str = "", about: Container[str] | None = None) -> Iterator[None]:
    """A probe's or a lookup's refusal, as the op answers it; one about an item (of
    `about`, when given) ends with `suffix`, which carries its own separator."""
    try:
        yield
    except source_probes.CredentialRefused as e:
        raise ValidationError(
            f"the source refused the credential: {e}", code="CREDENTIAL_REFUSED", **e.detail
        ) from None
    except source_probes.SourceUnreachable as e:
        named = e.item_id and (about is None or e.item_id in about)
        message = f"the source could not be listed: {e}"
        raise ValidationError(
            message + (suffix if named else ""), code="SOURCE_UNREACHABLE", **e.detail
        ) from None


def _answered_include(src: KnowledgeSource) -> list[str]:
    """`include` as the ops answer it: [] for a kind without file kinds."""
    return domain.include_in(src.config) if src.kind == "gdrive" else []


def _sync(src: KnowledgeSource, state: dict[str, str] | None) -> KnowledgeSourceSync:
    """The sync state the namespace's readers are shown, the held files as
    `_held_as_read` serves them."""
    return KnowledgeSourceSync(
        **_held_as_read(domain.sync_shown(src, (state or {}).get("detail", "")))
    )


def _participants(state: dict[str, str] | None) -> dict[str, Any]:
    """`participants` and `missing_scope` as the source's last sync pass found its
    credential; none before the first."""
    found = domain.json_object((state or {}).get("detail", "")).get("participants")
    if not isinstance(found, dict) or found.get("state") not in ("available", "unavailable"):
        return {}
    return {
        "participants": str(found["state"]),
        "missing_scope": str(found.get("missing_scope") or ""),
    }


def _held_as_read(shown: dict[str, Any]) -> dict[str, Any]:
    """`shown`, a sync block's fields, with its held files as the request may read them.
    A token narrowed below the namespace reads their addresses, suites and hashes, never
    a state or a count, as in the refusal of a write a suite holds."""
    if not shown.get("checks_held") or not request_narrowed():
        return shown
    withheld = {"state", "passed", "failed", "unavailable"}
    held = [{k: v for k, v in entry.items() if k not in withheld} for entry in shown["checks_held"]]
    return {**shown, "checks_held": held}


def _access_rule(
    src: KnowledgeSource, *, items_shown: bool, selection: str = ""
) -> KnowledgeSourceAccessRule:
    """Who reads `src`'s copies, as list, inspect and add answer it. `later_matches`
    follows from the items, so only a caller shown them (`items_shown`) gets it. An
    assigned source's follows from its `selection` (`_assignment`): it lists a container
    (`listed`) or reads the documents it names. A source worker's registration names
    exact resources and no mode adds one, so its answer is false for every reader."""
    rule = domain.access_rule(
        src,
        auth_on=settings.auth_actually_required(),
        mirrors_on=bool(settings.knowledge_mirrored_sources_enabled),
        team_reads_on=bool(settings.knowledge_source_worker_team_reads_enabled),
        copies_on=bool(settings.knowledge_source_worker_copies_enabled),
    )
    later_matches = None
    stated = rule.reader_policy != domain.POLICY_NOT_STATED
    if stated and domain.is_worker_source(src) and not domain.is_assigned(src):
        later_matches = False
    elif stated and items_shown:
        later_matches = (
            selection == "listed"
            if domain.is_assigned(src)
            else domain.takes_later_matches(src.kind, src.items)
        )
    return KnowledgeSourceAccessRule(
        reader_policy=rule.reader_policy,
        reason=rule.reason,
        stores_copy=rule.stores_copy,
        later_matches=later_matches,
        limits=list(rule.limits),
    )


def _assignment(src: KnowledgeSource) -> tuple[dict[str, Any], AssignedSourceConfig | None]:
    """What list and inspect show every reader of the namespace of a source assigned to
    a worker subject, which holds no private detail (its items, who syncs it, through
    which reader, who manages it, and the key range its copies are stored under), and
    the stored assignment. ({}, None) for any other row."""
    try:
        config, items = decode_assigned_source(src)
    except AssignedSourceRefused:
        return {}, None
    shown = {
        "items": [{"id": item.id} for item in items],
        "worker_subject": src.worker_subject,
        "reader": config.reader,
        "managed_by": src.registrant_subject,
        "max_documents": config.max_documents,
        # The start of every address the worker's upload writes (`assigned_uri`).
        "uri_prefix": assigned_prefix(src.source_id),
    }
    return shown, config


def _own_assignment(
    src: KnowledgeSource, config: AssignedSourceConfig | None
) -> KnowledgeSourceAssignment | None:
    """The assignment's fields inspect answers to the subject that assigned the source,
    which wrote them; None for any other caller and with sign-in off."""
    auth = current_auth()
    if config is None or auth is None or auth.subject != src.registrant_subject:
        return None
    return KnowledgeSourceAssignment(
        ref=config.ref,
        generation=config.generation,
        profile_digest=config.profile_digest,
        selection=config.selection,
        changed_since=config.changed_since,
    )


def assigned_interval(config: AssignedSourceConfig) -> int:
    """Seconds between the turns of a source assigned to a worker subject."""
    return schedule.interval_seconds(
        selection=config.selection,
        changed_since=config.changed_since,
        sync_interval=int(settings.knowledge_source_sync_interval_seconds),
        full_interval=int(settings.knowledge_source_sync_full_interval_seconds),
    )


def _assigned_sync(
    src: KnowledgeSource, state: dict[str, str] | None, now: datetime
) -> KnowledgeSourceSync:
    """The sync block of a source assigned to a worker subject, shown to every reader of
    the namespace: its turn's state holds counts, codes and, for a put a required suite
    holds, the copy's address, the hash of its text and the suite's name; never a
    document's id, title, link or text. The held puts are listed as a synced source's
    held files are (`domain.checks_held_shown`, `_held_as_read`). `now` is the one time
    a request compares every source with. A source whose copies are withheld at `now`
    with their deletion still ahead answers `copies_withheld` 0, for its caller to set
    to the copies the source holds."""
    try:
        config, _items = decode_assigned_source(src)
    except AssignedSourceRefused:
        return KnowledgeSourceSync()
    detail = domain.json_object((state or {}).get("detail", ""))
    turn = schedule.turn_state(detail)
    created_at = as_aware_utc(src.created_at) or now
    shown = schedule.shown(detail, version=src.version, interval=assigned_interval(config), now=now)
    if config.paused:
        shown["next_due_at"] = ""
    # The retirement pass's own predicate, so the list and the pass count the same sources.
    shown["silent"] = schedule.silent(
        turn,
        created_at=created_at,
        paused=config.paused,
        now=now,
        max_age=int(settings.knowledge_source_worker_copy_max_age_seconds),
    )
    # The stamp the withhold check judges by; a paused source has the times of any other.
    times = copy_freshness.times(schedule.verified_stamp(turn, created_at=created_at))
    shown["copies_withheld_at"] = times.withheld_at.replace(microsecond=0).isoformat()
    shown["copies_delete_at"] = times.delete_at.replace(microsecond=0).isoformat()
    shown["copies_withheld"] = 0 if times.withheld(now) else None
    shown["outside_bound"] = copy_bounds.outside_bound(shown["verified_gap_seconds"])
    shown.update(domain.checks_held_shown(detail))
    return KnowledgeSourceSync(**_held_as_read(shown))


def _exclusions(
    src: KnowledgeSource, stored: exclusion_store.StoredList | None
) -> tuple[exclusions.Exclusion, ...] | None:
    """The source's exclusion list from the row stored under its name; None for one
    that cannot be read, which is never an empty list."""
    if stored is None:
        return ()
    try:
        return exclusions.of_source(src.source_id, stored.source_id, stored.detail)
    except exclusions.ExclusionsUnreadable:
        return None


def _shown_sync(
    src: KnowledgeSource,
    state: dict[str, str] | None,
    now: datetime,
    *,
    details: bool,
    excluded: tuple[exclusions.Exclusion, ...] | None,
) -> KnowledgeSourceSync:
    """The sync block list and inspect answer. An assigned source whose exclusion list
    cannot be read (`excluded` None) is offered to no worker until the list is written
    again, so its block says `blocked` and names no next turn."""
    sync = _sync(src, state) if details else _assigned_sync(src, state, now)
    if excluded is None and domain.is_assigned(src):
        sync.status = schedule.BLOCKED
        sync.reason = exclusions.UNREADABLE
        sync.next_due_at = ""
    return sync


async def _count_withheld(
    org: str, namespace: str, found: list[KnowledgeSource], entries: list[KnowledgeSourceEntry]
) -> None:
    """Set `copies_withheld` of every listed source whose copies are withheld to the
    live copies it holds: one statement for each 500 of them (`count_copies_by_source`),
    and none when no source is withheld."""
    withheld = {
        s.source_id: e.sync
        for s, e in zip(found, entries, strict=True)
        if e.sync.copies_withheld is not None
    }
    if not withheld:
        return
    counts = await store.count_copies_by_source(org, namespace, list(withheld))
    for source_id, sync in withheld.items():
        sync.copies_withheld = counts.get(source_id, 0)


def _copy_counts(
    found: list[KnowledgeSource], entries: list[KnowledgeSourceEntry], now: datetime
) -> KnowledgeSourceCopyCounts:
    """The list's counts over its assigned sources, from the sync blocks it built."""
    assigned = [e.sync for s, e in zip(found, entries, strict=True) if domain.is_assigned(s)]
    return KnowledgeSourceCopyCounts(
        expired_sources_week=sum(
            schedule.expired_within(sync.copies_expired_at, now=now) for sync in assigned
        ),
        silent_sources=sum(sync.silent for sync in assigned),
        # By time alone: a withheld source that holds no copy counts.
        withheld_sources=sum(sync.copies_withheld is not None for sync in assigned),
    )


class _Caller:
    """The caller's canonical (org, subject), read at most once per request, inside private
    work, and only once a connected source or a worker registration needs it."""

    def __init__(self) -> None:
        self._read = False
        self._owner: tuple[str, str] | None = None

    async def owner(self) -> tuple[str, str] | None:
        if not self._read:
            self._read = True
            from server.knowledge.app import connected_accounts as accounts

            with private_work():
                try:
                    self._owner = await accounts.own_subject(current_auth())
                except Exception:  # noqa: BLE001 — an unverifiable caller owns nothing
                    self._owner = None
        return self._owner


class _WorkerViewer:
    """Who the caller is to a namespace's sources: a namespace administrator, or a worker
    registration's canonical owner who still writes there. Each grant and the caller's
    subject are read at most once per request, and only once a source needs them."""

    def __init__(self, caller: _Caller) -> None:
        self._caller = caller
        self._roles: dict[tuple[str, str, Role], bool] = {}

    async def _role(self, org: str, namespace: str, role: Role) -> bool:
        key = (org, namespace, role)
        if key not in self._roles:
            with private_work():
                try:
                    # What an answer shows; a refusal here refuses nothing the caller asked.
                    self._roles[key] = await authz.row_in_scope(
                        org, namespace, role, hides_answer=False
                    )
                except Exception:  # noqa: BLE001 — an unverifiable grant shows nothing
                    self._roles[key] = False
        return self._roles[key]

    async def admin(self, src: KnowledgeSource) -> bool:
        return await self._role(src.org, src.namespace, Role.ADMIN)

    async def owner(self, src: KnowledgeSource) -> bool:
        if await self._caller.owner() != (src.org, src.owner_subject):
            return False
        return await self._role(src.org, src.namespace, Role.WRITER)


class _Registration(NamedTuple):
    """What list and inspect answer of a source worker's registration: its `worker`
    block, whether it is paused, and whether the caller is its owner as the block
    answers it. Empty for any other row."""

    worker: KnowledgeSourceWorker | None = None
    paused: bool = False
    owned: bool = False


async def _worker_registration(
    src: KnowledgeSource,
    viewer: _WorkerViewer,
    state: dict[str, str] | None,
    *,
    resources: bool = False,
) -> _Registration:
    """What list and inspect show of a source worker's registration: how it reads and
    whether it is paused to every reader of the namespace; the worker and profile it runs
    on and its turn's state (from `state`, the source's namespace sync state) to its
    owner and a namespace administrator; and the registration's id, its team access and
    the owner's account on them, with the selected resource ids when `resources` asks
    (inspect), to its owner alone."""
    try:
        config, items = decode_worker_source(src)
    except WorkerSourceRefused:
        return _Registration()
    shown = KnowledgeSourceWorker(
        mode=config.mode,
        interval_seconds=config.interval_seconds,
        resource_count=len(items),
    )
    owner = await viewer.owner(src)
    if not (owner or await viewer.admin(src)) or not request_work.mark_mirrored():
        return _Registration(shown, config.paused)
    shown.worker_id = config.worker_id
    shown.profile_digest = config.profile_digest
    detail = (state or {}).get("detail", "")
    sync = domain.sync_shown(src, detail)
    shown.status = sync.get("status", "")
    shown.last_synced_at = sync.get("last_synced_at", "")
    shown.requested_at = sync.get("requested_at", "")
    # Read here and not through the sync block, which every reader of the namespace sees.
    hinted = domain.json_object(detail).get(HINTED_AT)
    shown.hinted_at = hinted if isinstance(hinted, str) else ""
    if owner:
        # What a replacement of the selection sends back (`replaces` and the fields that
        # must be the source's own).
        shown.source_id = uuid.UUID(src.source_id)
        shown.team_access = config.reader_policy == "current_team_access"
        shown.connection_id = config.owner_connection_id
        shown.connection_generation = str(config.owner_connection_generation)
        if resources:
            shown.resources = [item.id for item in items]
    return _Registration(shown, config.paused, owner)


async def _source_access(src: KnowledgeSource, caller: _Caller) -> tuple[bool, bool]:
    """(owned, details) for the caller. `owned`: the caller is a connected source's canonical
    owner. `details`: its private details may be shown, which also needs the account's
    standing; a shared source's details are the namespace's, and a crawl source's a
    current operator's (`crawl_sources.require_operator`); a crawl source is never owned.
    A worker source shows none of its private details, and whether the caller owns a
    source worker's registration is `_worker_registration`'s answer."""
    if domain.is_worker_source(src):
        return False, False
    if src.credential_mode == "shared":
        return False, True
    if src.credential_mode == "crawl":
        from server.knowledge.app.crawl_sources import require_operator

        with private_work():
            try:
                # Deciding what a listing shows keeps the org's grant caches.
                await require_operator(src, fresh=False)
                return False, True
            except Exception:  # noqa: BLE001 — unverifiable crawl selectors remain private
                return False, False
    if src.credential_mode != "connected" or not request_work.mark_mirrored():
        return False, False
    if await caller.owner() != (src.org, src.owner_subject):
        return False, False
    from server.knowledge.app import connected_accounts as accounts
    from server.knowledge.store import connected_accounts as account_store

    with private_work():
        try:
            account = await account_store.get(src.org, src.owner_subject, src.kind)
            if account is None:
                return True, False
            await accounts._source_standing(src, account)
            return True, True
        except Exception:  # noqa: BLE001 — unverifiable personal-source details stay private
            return True, False


async def _admin_reads(src: KnowledgeSource, viewer: _WorkerViewer) -> bool:
    """Whether the caller reads `src` as an administrator of its namespace: who connected
    it, and the listing state of a source no person owns. Never with sign-in off or on
    a call that carries no principal, which the grant check passes; never for a worker
    source; and only on a request that can be marked, as the worker binding an
    administrator is shown."""
    if not settings.auth_actually_required() or current_auth() is None:
        return False
    if domain.is_worker_source(src):
        return False
    return request_work.mark_mirrored() and await viewer.admin(src)


async def _owner_shown(src: KnowledgeSource, details: bool, viewer: _WorkerViewer) -> str:
    """`owner_subject` as list and inspect answer it: to a caller shown the source's
    details, and a connected source's to an administrator of its namespace, who is shown
    nothing else of it."""
    if details:
        return src.owner_subject
    if src.credential_mode != "connected" or not src.owner_subject:
        return ""
    return src.owner_subject if await _admin_reads(src, viewer) else ""


def _permission_evidence(plan: source_access.ReadPlan, src: KnowledgeSource) -> str:
    """A source's listing state, from the plan the request prepared: `unknown` when the
    plan was not read, failed or bound no mirror; `fresh` when it holds a current listing
    for the source; else `stale`, one code for any cause, since a plan that dropped the
    source admits nobody to its copies."""
    if not plan.marked or plan.unread or plan.failed:
        return "unknown"
    return "fresh" if plan.serves(src.namespace, src.source_id) else "stale"


async def handle_knowledge_source_list(
    input: KnowledgeSourceListInput,
) -> KnowledgeSourceListOutput:
    from server.knowledge.app import slack_sources  # it imports this module

    ch.set_query_tag("knowledge.source.list")
    found = await store.list_sources(input.org, input.namespace)
    states = await store.read_states(
        input.org, input.namespace, {s.name: s.source_id for s in found}
    )
    lists = await exclusion_store.read(input.org, input.namespace, [s.name for s in found])
    entries = []
    caller = _Caller()
    viewer = _WorkerViewer(caller)
    now = utc_now()
    titles: dict[str, str | None] = {}
    # Before the entries: a Slack source's notice names its retention and reaction.
    views = await _governance(input.org, input.namespace, found, states)
    for s in found:
        owned, details = await _source_access(s, caller)
        assigned, assignment = _assignment(s)
        registration = await _worker_registration(s, viewer, states.get(s.name))
        excluded = _exclusions(s, lists.get(s.name))
        slack = (
            await slack_sources.listed(s, states.get(s.name), titles, views.get(s.name))
            if details
            else {}
        )
        entries.append(
            KnowledgeSourceEntry(
                name=s.name,
                kind=_wire_kind(s),
                credential_mode=s.credential_mode,
                access=s.access,
                owner_subject=await _owner_shown(s, details, viewer),
                crawl_options=s.crawl_options if details and s.credential_mode == "crawl" else {},
                owned_by_caller=owned or registration.owned,
                paused=registration.paused or bool(assignment and assignment.paused),
                **(assigned or {"items": s.items if details else []}),
                include=_answered_include(s) if details else [],
                config=(domain.id_list_config(s) or {}) if details else {},
                created_by=s.created_by if details else "",
                created_at=_iso(s.created_at),
                sync=_shown_sync(s, states.get(s.name), now, details=details, excluded=excluded),
                access_rule=_access_rule(
                    s,
                    items_shown=details or bool(assigned),
                    selection=assignment.selection if assignment else "",
                ),
                mine_decisions=domain.mines(s),
                repo=s.repo,
                worker=registration.worker,
                excluded=len(excluded or ()),
                **_participants(states.get(s.name)),
                **slack,
            )
        )
    await _count_withheld(input.org, input.namespace, found, entries)
    await legal_holds.fill_sources(input.org, input.namespace, entries)
    _fill_governance(found, entries, views)
    await _fill_cascades(input.org, input.namespace, found, entries)
    return KnowledgeSourceListOutput(
        accepts_sources=await _source_refusal(input.org, input.namespace) is None,
        sources=entries,
        copy_counts=_copy_counts(found, entries, now),
        enabled=bool(settings.knowledge_source_sync_enabled),
        self_service=bool(settings.knowledge_source_self_service_enabled),
    )


async def _governance(
    org: str,
    namespace: str,
    found: list[KnowledgeSource],
    syncs: Mapping[str, Mapping[str, str]] | None = None,
) -> dict[str, GovernanceView]:
    """Each served source's governance view, from its controls, acting changes,
    governance row, rules and sync state (`syncs`, the caller's read; read here when
    None): four statements and the namespace's retention, whatever the count. One admin
    check: every pending change field and the rules show to an admin only."""
    from server.knowledge.app import source_controls  # it imports this module

    if not any(domain.served(s) for s in found):
        return {}
    admin = await source_controls.is_admin(org, namespace)
    return await source_controls.governance_views(org, namespace, found, admin=admin, syncs=syncs)


def _fill_governance(
    found: list[KnowledgeSource], entries: list[Any], views: Mapping[str, GovernanceView]
) -> None:
    """Each served source's retention, reaction and exclusion rule fields from its view;
    a source whose retention or rules cannot be read shows blocked."""
    for src, entry in zip(found, entries, strict=True):
        view = views.get(src.name)
        if view is None:
            continue
        for field, value in view.fields().items():
            setattr(entry, field, value)
        if view.unreadable and entry.sync is not None:
            entry.sync.status = "blocked"
            entry.sync.reason = controls_domain.RETENTION_UNREADABLE
        elif view.rules_unreadable and entry.sync is not None:
            entry.sync.status = "blocked"
            entry.sync.reason = controls_domain.RULES_UNREADABLE


async def _fill_cascades(
    org: str, namespace: str, found: list[KnowledgeSource], entries: list[Any]
) -> None:
    """Each entry's `cascade`, one statement for every row; a failed read leaves every
    one None."""
    if not found:
        return
    try:
        tallies = await decision_lineage.cascade_by_sources(org, namespace, [s.name for s in found])
    except Exception as e:  # noqa: BLE001 — the counts must not fail the source list
        degradations.partial("knowledge.source.list", "decision_counts_unread", e)
        return
    for src, entry in zip(found, entries, strict=True):
        t = tallies.get(src.name)
        if t is not None:
            entry.cascade = CascadeCounts(retired=t.retired, deleted=t.deleted, kept=t.kept)


async def failing_sources(
    org: str, *, sample: int, scope: str, scope_params: dict[str, Any]
) -> tuple[int, list[dict[str, str]]]:
    """How many of the org's sources that every reader of their namespace sees ended their
    last sync turn failing, and `sample` of them ({namespace, name, status}), the latest
    failure first. A mirrored source is not counted. The caller decides who may read
    them: they span every namespace of the org."""
    return await store.failing_sources(org, sample=sample, scope=scope, scope_params=scope_params)


async def slack_team_ids(org: str, namespace: str) -> tuple[str, ...]:
    """The team ids of the namespace's Slack sources, active or removed, sorted: each
    source's in `slack_sources.config_of`'s places (its row's config, else its sync
    state's copy), a source with neither left out; `source_links.MAX_SLACK_TEAMS` at most."""
    return await store.slack_team_ids(org, namespace)


async def document_address(org: str, namespace: str, value: str) -> str | None:
    """The address of the stored document `value` names (`document_addresses_in`); None
    when it names none."""
    return (await document_addresses_in(org, namespace, [value]))[value]


async def document_addresses_in(
    org: str, namespace: str, values: Sequence[str]
) -> dict[str, str | None]:
    """For each of `values`, keyed as given, the address of the stored document of the
    namespace it names, live or a tombstone still in its restore window: the first of
    its `source_links.document_addresses` that is one, else None. One value names one
    document, and its forms come most likely first (the thread a Slack link points at
    before its channel-day). One team-id read, only when a value is a Slack message link,
    and one head read over every candidate."""
    # in-body: restore's own imports reach this module
    from server.knowledge.app import restore

    teams = await slack_team_ids(org, namespace) if any(map(is_slack_message_link, values)) else ()
    candidates = {v: document_addresses(v, slack_team_ids=teams) for v in values}
    heads = await document_state.head_facts(
        org, namespace, {a for found in candidates.values() for a in found}
    )
    floor = utc_now() - restore.RESTORE_WINDOW

    def stored(address: str) -> bool:
        head = heads.get(address)
        if head is None:
            return False
        if not head.deleted:
            return True
        deleted_at = as_aware_utc(head.superseded_at)
        return deleted_at is not None and deleted_at >= floor

    return {v: next(filter(stored, found), None) for v, found in candidates.items()}


async def handle_knowledge_source_inspect(
    input: KnowledgeSourceInspectInput,
) -> KnowledgeSourceInspectOutput:
    from server.knowledge.app import slack_sources  # it imports this module

    plan = await source_access.prepare(input.org, [input.namespace])
    with private_work() if plan.marked else contextlib.nullcontext():
        src = await _source_or_404(input.org, input.namespace, input.name)
        caller = _Caller()
        viewer = _WorkerViewer(caller)
        owned, details = await _source_access(src, caller)
        assigned, assignment = _assignment(src)
        # A worker source's state is read for its `sync` or its `worker` block.
        states = (
            await store.read_states(src.org, src.namespace, {src.name: src.source_id})
            if details or domain.is_worker_source(src)
            else {}
        )
        registration = await _worker_registration(src, viewer, states.get(src.name), resources=True)
        lists = await exclusion_store.read(src.org, src.namespace, [src.name])
        excluded = _exclusions(src, lists.get(src.name))
        read = details or domain.is_worker_source(src)  # whether `states` was read above
        views = await _governance(src.org, src.namespace, [src], states if read else None)
        slack = (
            await slack_sources.listed(src, states.get(src.name), {}, views.get(src.name))
            if details
            else {}
        )
        output = KnowledgeSourceInspectOutput(
            name=src.name,
            kind=_wire_kind(src),
            credential_mode=src.credential_mode,
            access=src.access,
            owner_subject=await _owner_shown(src, details, viewer),
            crawl_options=src.crawl_options if details and src.credential_mode == "crawl" else {},
            owned_by_caller=owned or registration.owned,
            paused=registration.paused or bool(assignment and assignment.paused),
            **(assigned or {"items": src.items if details else []}),
            include=_answered_include(src) if details else [],
            config=(domain.id_list_config(src) or {}) if details else {},
            created_by=src.created_by if details else "",
            created_at=_iso(src.created_at),
            sync=_shown_sync(
                src, states.get(src.name), utc_now(), details=details, excluded=excluded
            ),
            access_rule=_access_rule(
                src,
                items_shown=details or bool(assigned),
                selection=assignment.selection if assignment else "",
            ),
            mine_decisions=domain.mines(src),
            repo=src.repo,
            worker=registration.worker,
            assignment=_own_assignment(src, assignment),
            exclusions=[KnowledgeSourceExclusion(**e._asdict()) for e in excluded or ()],
            **_participants(states.get(src.name)),
            **slack,
        )
        if output.sync.copies_withheld is not None:
            output.sync.copies_withheld = await store.count_assigned_copies(
                src.org, src.namespace, src.source_id
            )
        if src.access == domain.MIRRORED_ACCESS and details:
            titles = await source_titles.collect(
                plan, src.namespace, limit=200, source_id=src.source_id
            )
            output.documents = [
                KnowledgeSourceDocument(
                    source_uri=title.source_uri,
                    title=title.title,
                    source_revision=title.source_revision,
                    ingested_at=_iso(title.ingested_at),
                )
                for title in titles
            ]
            maps = await _title_maps(src, titles)
            for doc, title in zip(output.documents, titles, strict=True):
                if (tm := maps.get(title.stored_at)) is not None:
                    doc.item_time, doc.time_precision = _iso(tm.item_time), tm.time_precision
            for title in titles:
                source_publication.retain(title.proof)
            if src.credential_mode == "connected" and owned:
                # After the titles: a plan that failed while they were read is not `fresh`.
                output.permission_evidence = _permission_evidence(plan, src)
        elif domain.served(src):
            docs = await store.source_documents(src.org, src.namespace, domain.source_tag(src.name))
            held = await legal_holds.fill_sources(src.org, src.namespace, [output])
            uris = [str(d.get("source_uri") or "") for d in docs]
            precisions = await _fill_turn_times(src, output, uris) if details else {}
            output.documents = [
                KnowledgeSourceDocument(
                    source_uri=uri,
                    title=str(d.get("title") or ""),
                    source_revision=str(d.get("source_revision") or ""),
                    ingested_at=_iso(d.get("ingested_at")),
                    # What an exclusion of the document stores as its upstream id.
                    document_id=str(d.get("document_id") or uri),
                    item_time=_iso(parse_time(str(d.get("source_modified_at") or ""))),
                    time_precision=precisions.get(uri, ""),
                )
                for uri, d in zip(uris, docs, strict=True)
            ]
            for doc, d in zip(output.documents, docs, strict=True):
                doc.on_hold, doc.hold_ids = legal_holds.document_hold_fields(
                    held, doc.source_uri, d.get("tags") or ()
                )
        if (
            src.credential_mode in ("shared", "crawl")
            and output.access_rule is not None
            and output.access_rule.reader_policy == domain.POLICY_SOURCE_PERMISSION_CHECKED
            and await _admin_reads(src, viewer)
        ):
            # A source no person owns: its state says whether the collection's copies are
            # current, which its administrators read. After the titles, as an owner's.
            output.permission_evidence = _permission_evidence(plan, src)
        await _fill_decisions(src, output)
        _fill_governance([src], [output], views)
        return output


async def _fill_turn_times(
    src: KnowledgeSource, output: KnowledgeSourceInspectOutput, uris: list[str]
) -> dict[str, str]:
    """The source's meeting and chat documents by their turn maps' precision into
    `output` ({} when it holds none), and the precision of each of `uris`; nothing for a
    source whose documents get no turn map (`domain.turn_mapped`), so no count of
    `pending` waits for a map nothing writes. A failed read leaves both empty."""
    if not domain.turn_mapped(src):
        return {}
    namespace, tag = domain.home(src)
    try:
        counts = await discussion_turns.precision_counts(src.org, namespace, tag)
        precisions = await discussion_turns.precisions_of(src.org, namespace, uris)
    except Exception as e:  # noqa: BLE001 — the turn times must not fail the source's inspect
        degradations.partial("knowledge.source.inspect", "turn_times_unread", e)
        return {}
    output.time_precision_counts = counts if any(counts.values()) else {}
    return precisions


async def _title_maps(
    src: KnowledgeSource, titles: list[source_titles.Title]
) -> dict[tuple[str, str], TurnMap]:
    """Where each of a mirrored source's checked titles is stored -> the header of its
    map at the title's revision, from one read in the private scope the titles were read
    in. Nothing for a source whose documents get no turn map, for no title, and on a
    failed read, which leaves no note: a mirror's read says nothing of itself."""
    if not domain.turn_mapped(src) or not titles:
        return {}
    keys = [(*title.stored_at, title.revision) for title in titles]
    with private_work():
        try:
            maps = await discussion_turns.turn_maps_many(src.org, keys, with_turns=False)
        except Exception:  # noqa: BLE001 — the turn times must not fail the source's inspect
            return {}
    return {(ns, uri): tm for (ns, uri, _revision), tm in maps.items()}


async def _fill_decisions(src: KnowledgeSource, output: KnowledgeSourceInspectOutput) -> None:
    """The decisions mined from the source's documents: what the cascade did after a
    removal (`cascade`) and what a removal would do now (`decisions`). A failed read leaves
    the zero counts."""
    try:
        done = await decision_lineage.cascade_by_source(src.org, src.namespace, src.name)
        live = await decision_lineage.source_decisions(src.org, src.namespace, src.name)
    except Exception as e:  # noqa: BLE001 — the counts must not fail the source's inspect
        degradations.partial("knowledge.source.inspect", "decision_counts_unread", e)
        return
    output.cascade = CascadeCounts(retired=done.retired, deleted=done.deleted, kept=done.kept)
    output.decisions = SourceDecisions(unfrozen=live.unfrozen, frozen=live.frozen)


async def handle_knowledge_source_add(input: KnowledgeSourceAddInput) -> KnowledgeSourceAddOutput:
    from server.knowledge.app import slack_sources  # it imports this module

    _require_self_service()
    name = domain.normalize_name(input.name)
    if not domain.valid_name(name):
        raise ValidationError(
            "source name: 2-32 lower-case letters, digits, - or _, starting with a letter",
            code="BAD_NAME",
        )
    kind = input.kind.strip().lower()
    _require_kind(kind)
    controls, rules = _add_controls(input, name, kind), _add_rules(input, name, kind)
    backfill = slack_sources.require_add_fields(input, kind)
    sent = [f for f in ("items", "links") if getattr(input, f) is not None]
    config, items = _registration(input, kind, sent)
    if input.repo.strip() and input.credential_mode != "shared":
        raise BadConfigError(_MIRRORED_REPO)
    if input.credential_mode == "crawl":
        from server.knowledge.app.crawl_sources import add as add_crawl

        return await add_crawl(input, name=name, kind=kind, config=config, items=items)
    if input.crawl_options is not None:
        raise BadConfigError("crawl_options requires crawl credential mode")
    if input.credential_mode == "connected":
        from server.knowledge.app.connected_sources import add

        return await add(input, name=name, kind=kind, config=config, items=items, sent=sent)
    await _require_source_admin(input.org, input.namespace)
    # Before any Slack request: the notice is what the person must post first.
    await slack_sources.require_attested(
        input, kind, backfill, retention_days=_retention_days(controls)
    )
    if not input.credential.strip():
        raise ValidationError("a credential is required", code="CREDENTIAL_REFUSED")
    await _require_source_namespace(input.org, input.namespace)
    repo = await _source_repo(input.org, input.repo)
    await _require_no_erasure(input.org, input.namespace)
    await _require_free(input.org, input.namespace, name)
    # A deployment that cannot store the credential says so before the probe.
    _require_sealable(input.credential)
    await _require_rules_checkable(kind, rules, input.credential)
    # A project may be named by its short id (a link's, or an item's `slug_id`); the
    # store's id is the UUID.
    items = domain.unique_items(await _resolved(kind, items, input.credential))
    _require_count(kind, items, sent)
    if not input.dry_run:
        # The probe only turns a recursive folder into a drive, neither of which the
        # id-list form holds; a dry run stores nothing.
        await _require_fleet_for(kind, items)
        await _require_governance_fleet(controls, rules)
    probe, items, config, initial = await _probe_new(input, kind, items, config, backfill)
    src = KnowledgeSource(
        org=input.org,
        namespace=input.namespace,
        name=name,
        kind=kind,
        source_id=str(uuid.uuid4()),
        config=config,
        items=items,
        mine_decisions=input.mine_decisions,
        repo=repo,
        created_by=acting_subject(),
    )
    src = _with_credential(src, input.credential)
    _require_governable_add(src, controls, rules)
    shown = await slack_sources.add_answer(
        input, src, probe, initial, backfill, retention_days=_retention_days(controls)
    )
    out = KnowledgeSourceAddOutput(
        name=name,
        kind=kind,
        namespace=input.namespace,
        items=src.items,
        include=_answered_include(src),
        config=domain.id_list_config(src) or {},
        probe=probe,
        dry_run=input.dry_run,
        access_rule=_access_rule(src, items_shown=True),
        repo=src.repo,
        recording_links=input.recording_links,
        **shown,
    )
    if input.dry_run:
        return out
    async with sources_lease(input.org, input.namespace):
        # Under the lease nothing else writes this namespace's sources, so the checks
        # hold until the insert: the probe took seconds and ran outside it.
        # A namespace deleted during the probe (code.repo.remove deletes its own) has
        # retired its sources under this lease; the add must not land after it.
        with sequential_reads():
            await _require_source_namespace(input.org, input.namespace)
            await _require_no_erasure(input.org, input.namespace)
        await _require_free(input.org, input.namespace, name)
        # A new source starts with a full listing, never on the stamp an earlier
        # source of this name left; reset before the row goes active. A slack source's
        # starts with its channels' entries and the copy of its config.
        await store.write_state(
            input.org,
            input.namespace,
            name,
            source_id=src.source_id,
            state_value="",
            detail=initial,
        )
        await _insert_add_controls(src, controls)
        await _insert_add_rules(src, rules)  # both before the row goes active
        await store.insert_source(src)
    return out


def _retention_days(controls: tuple[controls_domain.Controls, str] | None) -> int:
    """The retention an add starts the source with, as its notice names it; 0 for none."""
    return controls[0].retention_days if controls is not None else 0


def _add_rules(input: KnowledgeSourceAddInput, name: str, kind: str) -> list[Rule]:
    """The exclusion rules an add sets, parsed before any probe: in force before the
    source's first sync pass. A document rule is refused (a new source holds no document
    yet); a crawl or connected source keeps its copies elsewhere and takes none."""
    if not input.rules:
        return []
    if input.credential_mode in ("crawl", "connected"):
        raise controls_domain.not_governable(name)
    out: list[Rule] = []
    for i, r in enumerate(input.rules):
        if r.kind == "document":
            raise BadConfigError(
                f"rules[{i}]: a new source holds no document yet; exclude one once it is stored.",
                reason="rule_kind",
                index=i,
            )
        try:
            rule_kind, value, keys = parse_rule(kind, r.kind, r.value, r.note.strip())
        except BadConfigError as e:
            raise BadConfigError(f"rules[{i}]: {e.message}", **{**e.extra, "index": i}) from None
        out.append(Rule(f"add:{i}", rule_kind, value, keys, r.note.strip(), "", utc_now()))
    return out


async def _require_rules_checkable(kind: str, rules: Sequence[Rule], credential: str) -> None:
    """A recording source's participant rule needs a credential that reads attendees, a
    Slack source's by email or name the scopes that read them."""
    people = [r for r in rules if r.kind == "participant"]
    if kind == "recording" and people:
        from server.knowledge.app import source_rules  # it imports this module

        await source_rules.require_participants_readable(credential)
    if kind == "slack" and people:
        from server.knowledge.app import slack_sources  # it imports this module

        await slack_sources.require_rule_scopes(credential, people)


def _require_governable_add(
    src: KnowledgeSource,
    controls: tuple[controls_domain.Controls, str] | None,
    rules: Sequence[Rule],
) -> None:
    """Controls and rules apply to a source Loom serves from its own copies."""
    if (controls is not None or rules) and not domain.served(src):
        raise controls_domain.not_governable(src.name)


async def _require_governance_fleet(
    controls: tuple[controls_domain.Controls, str] | None, rules: Sequence[Rule]
) -> None:
    """An add that sets controls waits for every live replica to read source controls,
    and one that sets rules for every live replica to read exclusion rules."""
    from server.knowledge.app import source_controls, source_rules  # they import this module

    if controls is not None:
        await source_controls.require_controls_fleet()
    if rules:
        await source_rules.require_rules_fleet()


async def _insert_add_rules(src: KnowledgeSource, rules: Sequence[Rule]) -> None:
    """The rules an add sets, under the sources lease before the source row goes active:
    three statements (the next rule number, a version, one insert)."""
    if not rules:
        return
    first = await rules_store.next_rule_no(src.org, src.namespace, src.name)
    version = await rules_store.rules_next_version(src.org, src.namespace, src.name)
    actor, now = writer_actor(), utc_now()
    await rules_store.insert(
        [
            rules_store.rule_row(
                src,
                dataclasses.replace(r, rule_id=f"r_{first + k}", created_at=now),
                actor=actor,
                version=version,
            )
            for k, r in enumerate(rules)
        ]
    )


async def _insert_add_controls(
    src: KnowledgeSource, asked: tuple[controls_domain.Controls, str] | None
) -> None:
    """The controls an add sets, in force before the source's first sync pass: written
    under the sources lease, before the source row goes active."""
    if asked is None:
        return
    controls, raw_scope = asked
    version = await controls_store.controls_next_version(src.org, src.namespace, src.name)
    row = controls_store.controls_row(
        src,
        dataclasses.replace(controls, source_id=src.source_id),
        raw_scope,
        actor=writer_actor(),
        version=version,
    )
    await controls_store.insert_controls([row])


def _add_controls(
    input: KnowledgeSourceAddInput, name: str, kind: str
) -> tuple[controls_domain.Controls, str] | None:
    """The controls an add sets, its `retention` (follow-the-store included: a new source
    stores nothing to check, so it is on at once) and `recording_links`, validated before
    any probe (a dry run validates and writes nothing), with the scope it sent; None when
    it sets nothing. A crawl or connected source keeps its copies elsewhere and takes
    none."""
    if input.recording_links and kind != "recording":
        raise BadConfigError("recording_links applies to a recording source")
    asked = input.retention
    retention = asked is not None and bool(
        asked.retention_days or asked.retention_scope or asked.follow_store
    )
    if not retention and not input.recording_links:
        return None
    if input.credential_mode in ("crawl", "connected"):
        raise controls_domain.not_governable(name)
    blank = controls_domain.StoredControls(controls_domain.defaults(kind, ""), "")
    controls, raw_scope = blank.controls, ""
    if asked is not None and retention:
        request = controls_domain.RetentionRequest(
            asked.retention_days, asked.retention_scope, asked.follow_store or None
        )
        controls = controls_domain.merge(kind, blank, request)
        raw_scope = asked.retention_scope or ""
    if controls.retention_days and kind not in controls_domain.RETENTION_KINDS:
        raise controls_domain.kind_not_ready(kind)
    return dataclasses.replace(controls, recording_links=input.recording_links), raw_scope


def _sources_lease_name(org: str, namespace: str) -> str:
    return f"knowledge-source:{org}:{namespace}"


def _busy(namespace: str) -> OverloadedError:
    return OverloadedError(
        f"another change to the document sources of {namespace!r} is running; retry"
    )


@contextlib.asynccontextmanager
async def sources_lease(
    org: str, namespace: str, *, wait_s: float = SOURCES_LEASE_WAIT_S, ch: Any = None
) -> AsyncIterator[None]:
    """Hold the lease that serializes every write of a namespace's sources. Busy
    past `wait_s`: OVERLOADED, retry; a lease store that cannot answer refuses
    (LeaseUnavailable), and a Postgres outage taking the source lock answers 503,
    never writing unlocked."""
    end = time.monotonic() + wait_s
    async with sources_queue.queued(org, namespace, wait_s) as admitted:
        if not admitted:
            raise _busy(namespace)
        async with _held_sources_lease(org, namespace, end, ch):
            yield


# The sources lease's TTL: it outlives the few reads and inserts of one write with room to
# spare (a holder that dies is taken over after it).
SOURCES_LEASE_TTL_S = 60.0  # not a setting: a bound on one write, not a knob


@contextlib.asynccontextmanager
async def _held_sources_lease(org: str, namespace: str, end: float, ch: Any) -> AsyncIterator[None]:
    async with leases.holding(
        _sources_lease_name(org, namespace),
        ttl_s=SOURCES_LEASE_TTL_S,
        wait_s=max(0.0, end - time.monotonic()),
        ch=ch,
        settle_writes=True,
    ) as held:
        if not held:
            raise _busy(namespace)
        if not pg.enabled():
            yield
            return
        # Live source frames hold this lock shared while they hand off a source's bytes.
        # The lease wait and the lock wait share one wait_s (see pg_source_lock).
        remaining = max(0.0, end - time.monotonic())
        async with pg_source_lock.exclusive(org, namespace, wait_s=remaining) as lock:
            try:
                yield
            finally:
                # The lease outlives a send the server has not answered; so must the
                # lock, or a frame could pass its reread before that write lands.
                if rmt_carry.unanswered_claim_writes():
                    lock.keep_s = rmt_carry.send_bound_s()


async def _require_free(org: str, namespace: str, name: str, *, owner_subject: str = "") -> None:
    """Refuse a taken name, a full namespace, a name an earlier source's live documents
    still carry, and the name of a removed assignment whose copies are still queued
    for retirement (SOURCE_RETIRING)."""
    with sequential_reads():
        if await store.get_source(org, namespace, name) is not None:
            raise ValidationError(
                f"a source named {name!r} exists in {namespace!r}", code="SOURCE_EXISTS"
            )
        limit = (
            settings.knowledge_connected_sources_max_per_namespace
            if owner_subject
            else settings.knowledge_sources_max_per_namespace
        )
        if await store.active_count(org, namespace, connected=bool(owner_subject)) >= limit:
            raise ValidationError(
                f"{namespace!r} has {limit} sources of this credential class; remove one first",
                code="SOURCE_QUOTA",
            )
        if (
            owner_subject
            and await store.active_count(
                org, namespace, connected=True, owner_subject=owner_subject
            )
            >= settings.knowledge_connected_sources_max_per_person
        ):
            raise ValidationError(
                "the person's connected source quota for this namespace is full",
                code="SOURCE_QUOTA",
            )
        documents = await store.count_documents(org, namespace, domain.source_tag(name))
        earlier = await store.latest_source(org, namespace, name)
        # A removed assignment owns its copies by its id, never by this name, so the
        # name is free once its retirement entry is cleared; until then the retirement
        # holds the turn lease the name's next source would sync under.
        freed = earlier is not None and domain.is_assigned(earlier)
        if earlier is not None and freed and await _retirement_pending(earlier):
            raise SourceRetiringError(
                f"the removed source {name!r} is still being retired; "
                "retry once that is done, or use another name"
            )
    # Any other removed worker source keeps its name here; SOURCE_NOT_SERVED would
    # wrongly tell the caller an upgrade frees it.
    if earlier is not None and not freed:
        _require_native(earlier)
    # A new row under the name would orphan a removed mirrored source's documents and
    # any delete request for them, which only the build that serves mirrored sources
    # (their ops and their delete requests) acts on.
    if earlier is not None and not freed and not domain.served(earlier):
        raise ValidationError(
            f"the name {name!r} belongs to a removed source this server does not serve "
            "yet; register the new source under another name, or retry once the "
            "deployment's upgrade completes",
            code="SOURCE_NOT_SERVED",
        )
    # A new source of the same name would take the earlier source's documents over:
    # its sync would rewrite or retire them.
    if documents and earlier is not None and earlier.pending_delete:
        raise ValidationError(
            f"documents of the removed source {name!r} are still waiting to be retired "
            f"({documents} left); register the new source under another name, or once "
            "they are gone",
            code="SOURCE_DELETE_PENDING",
        )
    if documents:
        raise ValidationError(
            f"the removed source {name!r} kept its documents ({documents} left); retire them "
            "with knowledge.source.remove and delete_documents=true before reusing the "
            "name, or register the source under another name",
            code="SOURCE_DOCUMENTS_KEPT",
        )


def _require_supported_recording_provider(src: KnowledgeSource) -> None:
    if src.kind == "recording" and src.config.get("provider") == "meet":
        raise ValidationError(
            "Meet transcripts and notes use a gdrive shared-folder source", code="BAD_CONFIG"
        )


async def handle_knowledge_source_check(
    input: KnowledgeSourceCheckInput,
) -> KnowledgeSourceCheckOutput:
    src = await _source_or_404(input.org, input.namespace, input.name)
    _require_native(src)
    if src.credential_mode == "crawl":
        from server.knowledge.app.crawl_sources import check

        return await check(src)
    if src.credential_mode == "connected":
        from server.knowledge.app.connected_sources import check

        return await check(src)
    await _require_source_admin(input.org, input.namespace)
    _require_served(src)
    _require_supported_recording_provider(src)
    checked_at = _now_iso()
    credential = credential_of(src)
    if not credential:
        # Fail closed: a credential that no longer opens is never read as "no auth".
        return KnowledgeSourceCheckOutput(
            name=src.name,
            reachable=False,
            summary="credential_invalid: the stored credential no longer opens; rotate it",
            checked_at=checked_at,
        )
    checked = source_probes.sample(src.items, src.kind)
    try:
        found = await source_probes.probe(
            src.kind, await _probe_config(src), credential, items=checked
        )
    except source_probes.CredentialRefused as e:
        return KnowledgeSourceCheckOutput(
            name=src.name,
            reachable=False,
            summary=f"credential refused: {e}",
            checked_at=checked_at,
        )
    except source_probes.SourceUnreachable as e:
        return KnowledgeSourceCheckOutput(
            name=src.name, reachable=False, summary=f"unreachable: {e}", checked_at=checked_at
        )
    plus = "+" if found.more else ""
    answer = _probe_answer(found, len(checked), len(src.items))
    if src.kind == "slack":
        from server.knowledge.app.slack_sources import check_summary

        # Reachable whatever the channels' states: each is answered with its own.
        summary = check_summary(found)
    else:
        summary = f"{found.documents}{plus} documents listed"
    return KnowledgeSourceCheckOutput(
        name=src.name,
        reachable=True,
        documents=found.documents,
        more=found.more,
        sample=found.sample,
        checked=answer.checked,
        sampled=answer.sampled,
        summary=summary,
        checked_at=checked_at,
        channels=answer.channels,
        participants=answer.participants,
        missing_scope=answer.missing_scope,
    )


async def _probe_config(src: KnowledgeSource) -> dict[str, Any]:
    """The config a probe of a stored source checks against: a slack source's from its
    row or its sync state's copy (`slack_sources.config_of`), so a token of another
    workspace is refused even after an older build rewrote the row."""
    if src.kind != "slack":
        return src.config
    from server.knowledge.app.slack_sources import config_of

    return config_of(src, domain.json_object((await _read_state(src)).get("detail", "")))


async def handle_knowledge_source_rotate(
    input: KnowledgeSourceRotateInput,
) -> KnowledgeSourceRotateOutput:
    _require_self_service()
    src = await _source_or_404(input.org, input.namespace, input.name)
    _require_native(src)
    if src.credential_mode == "crawl":
        from server.knowledge.app.crawl_sources import rotate

        return await rotate(src, input.credential)
    _require_served(src)
    _require_supported_recording_provider(src)
    if not input.credential.strip():
        raise ValidationError("a credential is required", code="CREDENTIAL_REFUSED")
    # A deployment that cannot store the credential says so before the probe.
    _require_sealable(input.credential)
    await _require_source_namespace(input.org, input.namespace)
    checked = source_probes.sample(src.items, src.kind)
    config = await _probe_config(src)
    with _store_refusals():
        found = await source_probes.probe(src.kind, config, input.credential, items=checked)
    probe = _probe_answer(found, len(checked), len(src.items))
    async with sources_lease(input.org, input.namespace):
        # The probe ran outside the lease: the source may have been removed, or removed
        # and added again as another source this credential was not probed against.
        with sequential_reads():
            fresh = await _source_or_404(input.org, input.namespace, src.name)
            # A source of a namespace that is gone gets no new credential.
            await _require_source_namespace(input.org, input.namespace)
        if fresh.source_id != src.source_id:
            raise SourceReplacedError(
                f"source {src.name!r} was removed and added again while its new credential "
                "was probed; rotate the current source"
            )
        _require_native(fresh)
        if _moved(fresh, src):
            # Another write changed what this credential was probed against.
            raise OverloadedError("the source changed during the probe; retry", retry_after_s=1)
        # A provider binding must be set up again for the new credential.
        from server.knowledge.app.source_push import retire

        await retire(fresh)
        # Only the credential changes; every other column is carried forward, and a
        # slack source's config is written back, which an older build's rewrite lost.
        if fresh.kind == "slack":
            fresh = dataclasses.replace(fresh, config={**fresh.config, **config})
        await store.insert_source(_with_credential(fresh, input.credential))
    return KnowledgeSourceRotateOutput(name=src.name, probe=probe, rotated_at=_now_iso())


async def handle_knowledge_source_update(
    input: KnowledgeSourceUpdateInput,
) -> KnowledgeSourceUpdateOutput:
    src = await _source_to_update(input)
    if input.paused is not None:
        # Before the mining check: `paused` beside any other change of a worker source,
        # mining turned on included, is refused as one (SOURCE_WORKER_OWNED).
        return await _set_paused(src, input, input.paused)
    _require_mined(src, input.mine_decisions)
    _require_native(src)
    if input.repo is not None and not domain.served(src):
        raise BadConfigError(_MIRRORED_REPO)
    # Before the crawl and connected branches, which take no such field.
    if input.recording_links is not None and src.kind != "recording":
        raise BadConfigError("recording_links applies to a recording source")
    if src.credential_mode == "crawl":
        from server.knowledge.app.crawl_sources import update

        return await update(src, input)
    if input.crawl_options is not None:
        raise BadConfigError("crawl_options requires crawl credential mode")
    if src.credential_mode == "connected":
        from server.knowledge.app.connected_sources import update

        return await update(src, input)
    await _require_source_admin(input.org, input.namespace)
    _require_served(src)
    _require_supported_recording_provider(src)
    if src.kind == "slack":
        from server.knowledge.app import slack_sources

        return await slack_sources.update(src, input)
    repo = await _source_repo(input.org, input.repo) if input.repo is not None else None
    if repo not in (None, src.repo):
        # The sync retags the source's documents: an agent may not close marks on
        # protected ones that way.
        await document_rules.judge_scope_change(
            input.org,
            act="source_repo",
            actor=document_rules.review_actor(),
            namespaces=[input.namespace],
        )
    plan = None
    # A switch alone changes no item, so it is set on a source that has none.
    switches = (
        input.mine_decisions is not None or repo is not None or input.recording_links is not None
    )
    if not switches or _names_items(input):
        if src.kind not in domain.ITEM_FIELDS:
            raise ValidationError(f"a {src.kind} source has no items", code="BAD_KIND")
        plan = await _update_plan(src, input)
    links = await _recording_links_asked(src, input)
    if (
        plan is None
        and not links.write
        and input.mine_decisions in (None, src.mine_decisions)
        and repo in (None, src.repo)
    ):
        return KnowledgeSourceUpdateOutput(
            name=src.name,
            items=src.items,
            include=_answered_include(src),
            config=domain.id_list_config(src) or {},
            repo=src.repo,
            recording_links=links.value,
        )
    updated, change = await _commit_update(src, input, plan, repo, links)
    return KnowledgeSourceUpdateOutput(
        name=updated.name,
        items=updated.items,
        include=_answered_include(updated),
        config=domain.id_list_config(updated) or {},
        added=change.added,
        removed=change.removed,
        probe=plan.probe if plan is not None else KnowledgeSourceProbe(),
        repo=updated.repo,
        recording_links=links.value,
    )


async def recording_links_in_force(src: KnowledgeSource) -> bool:
    """A recording source's switch as its controls hold it; off for another kind and for
    controls that cannot be read."""
    if src.kind != "recording":
        return False
    from server.knowledge.app import source_controls  # it imports this module

    try:
        return (await source_controls.controls_of(src)).recording_links
    except controls_domain.ControlsUnreadable:
        return False


class _LinksAsked(NamedTuple):
    """The `recording_links` an update answers, and whether `_commit_update` writes it."""

    value: bool
    write: bool


async def _recording_links_asked(
    src: KnowledgeSource, input: KnowledgeSourceUpdateInput
) -> _LinksAsked:
    """The `recording_links` an update sets, or the value in force when it sends none.
    Turning links on needs `confirm` equal to the source's name (CONFIRM_REQUIRED, with the
    transcripts that would carry one); turning them off needs nothing. Writes nothing:
    `_commit_update` writes a change after its own refusals, so a refused update leaves the
    switch as it was."""
    if input.recording_links is None:
        return _LinksAsked(await recording_links_in_force(src), write=False)
    from server.knowledge.app import source_controls  # it imports this module

    await source_controls.require_controls_fleet()
    try:
        controls = await source_controls.controls_of(src)
    except controls_domain.ControlsUnreadable:
        raise PreconditionFailedError(
            "Loom couldn't read this source's controls: save its retention again with "
            "knowledge.source.set_retention, then change its recording links.",
            reason=controls_domain.RETENTION_UNREADABLE,
        ) from None
    asked = input.recording_links
    if asked == controls.recording_links:
        return _LinksAsked(asked, write=False)
    if asked and domain.normalize_name(input.confirm) != domain.normalize_name(src.name):
        n = await discussion_turns.source_document_count(
            src.org, src.namespace, domain.source_tag(src.name)
        )
        raise ValidationError(
            f"Citations of {n:,} transcripts will carry a Zoom link that agents may paste. "
            f"Type the source name ({domain.shown(src.name)}) in `confirm` to turn links on.",
            code="CONFIRM_REQUIRED",
            transcripts=n,
        )
    return _LinksAsked(asked, write=True)


async def _write_recording_links(fresh: KnowledgeSource, asked: bool) -> None:
    """Write `recording_links` into the source's controls as the store holds them now, its
    retention and scope carried forward; the caller holds the sources lease."""
    from server.knowledge.app import source_controls  # it imports this module

    stored = await source_controls.stored_controls(fresh)
    if stored.controls.recording_links != asked:
        await source_controls.write_controls(
            fresh,
            dataclasses.replace(stored.controls, recording_links=asked),
            actor=writer_actor(),
            raw_scope=stored.raw_scope,
        )


async def _commit_update(
    src: KnowledgeSource,
    input: KnowledgeSourceUpdateInput,
    plan: _UpdatePlan | None,
    repo: str | None,
    links: _LinksAsked,
) -> tuple[KnowledgeSource, _Change]:
    """Write an update under the namespace's sources lease, to the source as it is now:
    its items as `plan` changes them, and its switches. Returns the source as written and
    the items added and removed."""
    async with sources_lease(input.org, input.namespace):
        # The probe ran outside the lease: what it checked holds only for the source as
        # it was read, so a source another change moved meanwhile is retried.
        with sequential_reads():
            fresh = await _source_or_404(input.org, input.namespace, src.name)
            # A namespace that went, or an erasure that started, during the probe.
            await _require_source_namespace(input.org, input.namespace)
            await _require_no_erasure(input.org, input.namespace)
        if fresh.source_id != src.source_id:
            raise SourceReplacedError(
                f"source {src.name!r} was removed and added again during this update; "
                "update the current source"
            )
        _require_native(fresh)
        # The switch alone ran no probe: it is set on the source as it is now.
        if plan is not None and _moved(fresh, src):
            raise OverloadedError("the source changed during the probe; retry", retry_after_s=1)
        # After every refusal, so a refused update leaves the links switch as it was.
        if links.write:
            await _write_recording_links(fresh, links.value)
        change = (
            _updated(fresh, plan.added, plan.removed, plan.include)
            if plan is not None
            else _Change(fresh, [], [])
        )
        updated = change.source
        if input.mine_decisions is not None:
            updated = dataclasses.replace(updated, mine_decisions=input.mine_decisions)
        if repo is not None:
            updated = dataclasses.replace(updated, repo=repo)
        # The probe can name an added folder as a drive the source already holds.
        if updated.items != fresh.items or (plan is not None and plan.include is not None):
            from server.knowledge.app.source_push import retire

            await retire(fresh)
            # Sealed again: the change may move the credential to the other column.
            await store.insert_source(_with_credential(updated, _stored_credential(fresh)))
            # A fresh full request, so the next turn lists the added items' older files.
            state = await _read_state(updated)
            await _update_state(updated, state, _asked(full=True))
            await start_soon(updated, state)
        elif (updated.mine_decisions, updated.repo) != (fresh.mine_decisions, fresh.repo):
            # Only a switch changes: every other column is carried forward, and nothing is
            # listed again; the sync turns retag the documents of a changed repository.
            await store.insert_source(updated)
    return updated, change


async def _source_to_update(input: KnowledgeSourceUpdateInput) -> KnowledgeSource:
    """The source an update names, refused first when it is sent an option of another
    kind, whatever else it asks."""
    src = await _source_or_404(input.org, input.namespace, input.name)
    slack_only = (input.members_notified, input.optout_reaction)
    if src.kind != "slack" and (any(v is not None for v in slack_only) or input.read_again):
        raise BadConfigError(
            "members_notified, read_again and optout_reaction: options of a slack source"
        )
    return src


async def _source_repo(org: str, ref: str) -> str:
    """The id of the repository a source's `repo` names, '' for none; one the caller cannot
    read is refused as an unknown one is."""
    if not ref.strip():
        return ""
    found = await readable_repo(org, ref)
    if found is None:
        raise BadConfigError(
            f"repo: {written_ref(ref)} is unknown to this server, or you cannot read it",
            reason="repository_unknown",
        )
    return found.repo_id


def _names_items(input: KnowledgeSourceUpdateInput) -> bool:
    """Whether an update names an item, a link or `include` to change."""
    named = (input.add_items, input.add_links, input.remove_items, input.remove_links)
    return any(named) or input.include is not None


async def _set_paused(
    src: KnowledgeSource, input: KnowledgeSourceUpdateInput, paused: bool
) -> KnowledgeSourceUpdateOutput:
    """Pause or resume a worker source, the one change `update` makes to one. A source
    worker's registration: by its owner or a namespace administrator, as its removal;
    one new version of the row holds the flag, written under the sources lease, and a
    value it already holds writes nothing. No account fence is taken: the write changes
    no authority, generation or selection. A source assigned to a worker subject: by the
    subject that assigned it (`assigned_sources.set_paused`). The answer's `copies` says
    what the call does to the stored copies."""
    if not domain.is_worker_source(src):
        raise BadConfigError("paused: only a worker source is paused")
    other = (input.crawl_options, input.mine_decisions, input.repo, input.recording_links)
    if _names_items(input) or any(change is not None for change in other):
        _require_native(src)
    if domain.is_assigned(src):
        from server.knowledge.app.assigned_sources import set_paused

        return await set_paused(src, paused)
    from server.knowledge.app.connected_sources import require_operator

    await require_operator(src)
    async with sources_lease(src.org, src.namespace):
        with sequential_reads():
            fresh = await _source_or_404(src.org, src.namespace, src.name)
        if fresh.source_id != src.source_id:
            raise SourceReplacedError(
                f"source {src.name!r} was removed and added again; call "
                "knowledge.source.update again for the current source"
            )
        await require_operator(fresh)
        config, selection = _registered(fresh)
        if config.paused != paused:
            row = encode_worker_source(
                org=fresh.org,
                namespace=fresh.namespace,
                name=fresh.name,
                source_id=uuid.UUID(fresh.source_id),
                owner=fresh.owner_subject,
                config=config.model_copy(update={"paused": paused}),
                selection=selection,
            )
            # The same registration: its creation carries on.
            await store.insert_worker_registration(
                dataclasses.replace(row, created_at=fresh.created_at, created_by=fresh.created_by)
            )
    return KnowledgeSourceUpdateOutput(
        name=src.name, copies="none" if config.mode == "live" else "kept"
    )


def _registered(
    src: KnowledgeSource,
) -> tuple[WorkerSourceConfig, tuple[ResourceIdentity, ...]]:
    """The registration of a source worker's row, config and selection; any other worker
    row is not one this build changes (SOURCE_WORKER_OWNED)."""
    try:
        return decode_worker_source(src)
    except WorkerSourceRefused:
        _require_native(src)
        raise


def _require_mined(src: KnowledgeSource, mine_decisions: bool | None) -> None:
    """Refuse turning mining on for a source this build never mines (`domain.mines`)."""
    if not mine_decisions or domain.served(src):
        return
    if domain.is_assigned(src):
        raise BadConfigError("A source filled by a document worker is never mined.")
    raise BadConfigError(
        "Decisions are mined only from a source shown to every reader of its namespace."
    )


class _UpdatePlan(NamedTuple):
    """An update's change, checked and probed before the lease."""

    added: list[dict[str, Any]]
    removed: list[dict[str, Any]]
    include: list[str] | None
    probe: KnowledgeSourceProbe


async def _update_plan(
    src: KnowledgeSource,
    input: KnowledgeSourceUpdateInput,
    *,
    credential: Credential | None = None,
) -> _UpdatePlan | None:
    """The change `input` asks of `src`, refused before any probe when it cannot be
    made, its added items (and, for a new `include`, the kept file items) probed; None
    when it changes nothing (an `include` restated, items added as they are held)."""
    # A link sent again names what the source holds, so it changes nothing.
    added = _items_of(src.kind, input.add_items, input.add_links, "add_", held=src)
    # A folder entry and a drive entry of one id both name the held drive: once.
    removed = domain.unique_items(
        _as_held(src, _items_of(src.kind, input.remove_items, input.remove_links, "remove_"))
    )
    added_fields = [f for f in ("add_items", "add_links") if getattr(input, f)]
    _require_count(src.kind, added, added_fields)
    # Each removed entry must match a held item, so this bounds the short-id lookup.
    if _named(removed) > len(src.items):
        fields = " and ".join(f for f in ("remove_items", "remove_links") if getattr(input, f))
        raise BadConfigError(f"{fields}: names more items than the source holds")
    include = _include(input.include, src.kind)
    if include == domain.include_in(src.config):
        include = None  # restated as it is: no change to check or store
    if not added and not removed and input.include is None:
        # Only a source this build serves takes the switch with no item change.
        if domain.served(src):
            raise BadConfigError("name an item, a link, include or mine_decisions to change")
        raise BadConfigError("name an item, a link or include to change")
    await _require_source_namespace(src.org, src.namespace)
    await _require_no_erasure(src.org, src.namespace)
    if not added and not removed and include is None:
        return None
    if credential is None:
        credential = _stored_credential(src)
    removing = {i["slug_id"] for i in removed if "slug_id" in i}
    # Short ids to UUIDs, the added and the removed in one lookup; a held project is
    # removed by its id, as knowledge.source.list shows.
    resolved = await _resolved(
        src.kind, added + removed, credential, "; remove a source's own project by its id", removing
    )
    n = len(added)
    added, removed = domain.unique_items(resolved[:n]), domain.unique_items(resolved[n:])
    _require_count(src.kind, added, added_fields)
    # Refuses a change it cannot make, before the probe: a rollout one too.
    change = _updated(src, added, removed, include)
    pending, new = change.source, change.added
    if pending.items == src.items and include is None:
        return None  # every added item is held as it is, as a retried call sends them
    await _require_fleet_for(pending.kind, pending.items)
    probe = KnowledgeSourceProbe()
    options = {"include": include} if include is not None else src.config
    probed = new
    if new:
        # The items as the probe names them (a recursive folder at a drive's root: the drive).
        probe, probed = await _probe_items(src.kind, new, options, credential)
    # A new `include` that names no kind of a file the source keeps would leave it
    # listing nothing: the kept files, not the added ones or the removed.
    kept = _kept_files(pending, probed) if include is not None else []
    if kept:
        kept_probe, _ = await _probe_items(
            src.kind, kept, options, credential, ", or remove it with remove_items"
        )
        if not probed:
            probe = kept_probe
    return _UpdatePlan(probed, removed, include, probe)


def _stored_credential(src: KnowledgeSource) -> str:
    credential = credential_of(src)
    if not credential:
        raise ValidationError(
            "the stored credential no longer opens; rotate it first", code="CREDENTIAL_REFUSED"
        )
    return credential


async def _resolved(
    kind: str,
    items: list[dict[str, Any]],
    credential: Credential,
    suffix: str = "",
    about: Container[str] | None = None,
) -> list[dict[str, Any]]:
    """`items` with each tracker project's short id resolved, in the same order and
    number; the caller drops what then names the same project twice (`domain.unique_items`).
    A short id the tracker does not know (one of `about`) ends its refusal with `suffix`."""
    with _store_refusals(suffix, about):
        return await source_probes.resolve(kind, items, credential)


def _moved(fresh: KnowledgeSource, src: KnowledgeSource) -> bool:
    """Whether another write changed the source between `src`'s read and `fresh`'s:
    its items, config or sealed credential, which a write rewrites and nothing else."""
    return (fresh.items, fresh.config, fresh.credential_enc, fresh.secret_enc) != (
        src.items,
        src.config,
        src.credential_enc,
        src.secret_enc,
    )


def _kept_files(src: KnowledgeSource, added: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The file items `src` holds that `added` did not bring."""
    return [i for i in src.items if i["type"] == "file" and i not in added]


def _as_held(src: KnowledgeSource, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """`items` as `src` holds them, so an answer and an audit row name the stored item:
    a folder link parses as `recursive: false`, so it takes the held folder's form, or
    the held drive's at a shared drive's root."""
    held = {domain.item_key(i): i for i in src.items}

    def held_form(item: dict[str, Any]) -> dict[str, Any]:
        key = domain.item_key(item)
        if key in held:
            return held[key]
        if item["type"] == "folder":
            return held.get(domain.item_key({"type": "shared_drive", "id": item["id"]}), item)
        return item

    return [held_form(i) for i in items]


class _Change(NamedTuple):
    """A source after an update, the items it added, and every held item it dropped."""

    source: KnowledgeSource
    added: list[dict[str, Any]]
    removed: list[dict[str, Any]]


def _updated(
    src: KnowledgeSource,
    added: list[dict[str, Any]],
    removed: list[dict[str, Any]],
    include: list[str] | None,
) -> _Change:
    """`src` changed: `removed` out and `added` in, answering every held item the change
    drops as removed. BAD_CONFIG for an item it does not hold, one both added and
    removed, no item left and too many."""
    held = {domain.item_key(i) for i in src.items}
    both = {domain.item_key(i) for i in added} & {domain.item_key(i) for i in removed}
    if both:
        raise BadConfigError(f"an item both added and removed: {sorted(both)[0]}")
    absent = [i for i in removed if domain.item_key(i) not in held]
    if absent:
        raise BadConfigError(f"not an item of the source: {domain.item_key(absent[0])}")
    # An added item held as it is changes nothing; one in another form (a folder made
    # recursive) replaces the held one, and a drive drops a folder of its id beside it.
    incoming = [i for i in added if i not in src.items]
    gone = {domain.item_key(i) for i in removed + incoming}
    kept = [i for i in src.items if domain.item_key(i) not in gone]
    items = _without_drive_folders(kept + incoming)
    added_now = [i for i in incoming if i in items]
    dropped = [i for i in src.items if i not in items]
    if not items:
        raise BadConfigError("that removes every item; knowledge.source.remove ends a source")
    if len(items) > domain.max_items(src.kind):
        raise BadConfigError(f"at most {domain.max_items(src.kind)} items for a {src.kind} source")
    config = _stored_options(src.kind, items, include or domain.include_in(src.config))
    return _Change(dataclasses.replace(src, items=items, config=config), added_now, dropped)


async def handle_knowledge_source_parse_links(
    input: KnowledgeSourceParseLinksInput,
) -> KnowledgeSourceParseLinksOutput:
    return KnowledgeSourceParseLinksOutput(
        links=[
            KnowledgeSourceParsedLink(
                link=p.link, kind=p.kind, item=p.item, unreadable=p.unreadable
            )
            for p in parse_links(input.links)
        ]
    )


async def handle_knowledge_source_remove(
    input: KnowledgeSourceRemoveInput,
) -> KnowledgeSourceRemoveOutput:
    name = domain.normalize_name(input.name)
    if domain.normalize_name(input.confirm) != name:
        raise ValidationError(
            f"type the source name ({domain.shown(name)}) in `confirm` to retire it",
            code="CONFIRM_REQUIRED",
        )
    async with sources_lease(input.org, input.namespace):
        with sequential_reads():
            src = await store.get_source(input.org, input.namespace, name)
            if src is None and input.delete_documents:
                # A retired source (removed keeping its documents, or retired with its
                # namespace) can still have its documents retired.
                src = await store.latest_source(input.org, input.namespace, name)
            if src is None:
                raise NotFoundError(
                    f"no document source {domain.shown(name)} in {input.namespace!r}",
                    code="SOURCE_NOT_FOUND",
                )
            worker = domain.is_worker_source(src)
            assigned = domain.is_assigned(src)
            await require_manager(src)
            pending = 0
            if input.delete_documents and src.access != domain.MIRRORED_ACCESS and not worker:
                pending = await store.count_documents(
                    src.org, src.namespace, domain.source_tag(src.name)
                )
            on_hold = (
                await legal_holds.held_count_of_source(src.org, src.namespace, src.name)
                if input.delete_documents
                else 0
            )
        # The delete request rides on the inactive registry row, which no sync-state
        # write touches. It is recorded even with no documents counted now: a sync
        # turn running meanwhile may still write one, and the worker clears the
        # request once none is left.
        pending_delete = input.delete_documents
        if assigned or src.access == domain.MIRRORED_ACCESS:
            # A mirrored source's copies, an owner's worker copies among them, always
            # go, and so do an assigned source's: every reader of the namespace reads
            # those until they are tombstoned.
            pending_delete = await _queue_retirement(src)
        copies = await _removed_copies(src, queued=pending_delete) if worker else ""
        retired = domain.retired(src, pending_delete)
        from server.knowledge.app.source_push import retire

        await retire(src)
        await store.insert_source(retired)
        await _drop_exclusions(src)
        unsettled = await _drop_governance(src.org, src.namespace, [src])
    # After the lease: candidates are paged, and a failure leaves them to governance.
    from server.knowledge.app import document_removals  # it builds on the write path

    for change_id in unsettled.get(src.name, []):
        try:
            await document_removals.cancel_candidates(src.org, src.namespace, change_id)
        except Exception as e:  # noqa: BLE001 — governance cancels what is left at its next pass
            log.warning(
                "source %s: candidates of %s not cancelled: %s", src.source_id, change_id, e
            )
    if assigned:
        # Outside the sources lease: the entry is queued and the row inactive, so the
        # worker finishes whatever this request's bound leaves.
        from server.knowledge.app.source_retirements import retire_removed

        note_budget_shape("assigned")  # the request retires copies before it answers
        pending = await retire_removed(src)
    return KnowledgeSourceRemoveOutput(
        name=src.name, documents_pending=pending, documents_on_hold=on_hold, copies=copies
    )


async def _removed_copies(src: KnowledgeSource, *, queued: bool) -> str:
    """`copies` of a removed worker source: `retiring` when it holds a stored copy,
    `none` otherwise. The caller holds the sources lease and reads this before the
    retirement runs. An assigned source's copies are counted in its namespace; a source
    worker's registration's in the mirror its retirement was queued under (`queued`),
    and a `live` one or a namespace without a mirror stores none."""
    from server.knowledge.app.mirrors import live_mirror

    with sequential_reads():
        if domain.is_assigned(src):
            held = await store.count_assigned_copies(src.org, src.namespace, src.source_id)
        elif queued and (mirror := await live_mirror(src.org, src.namespace)):
            held = await store.count_documents(src.org, mirror, domain.source_id_tag(src.source_id))
        else:
            held = 0
    return "retiring" if held else "none"


async def _drop_exclusions(src: KnowledgeSource) -> None:
    """The exclusion list of a source that was removed, or retired with its namespace,
    goes with it: the row that holds one is written empty. After the row went inactive,
    so a write that fails leaves a list that names the retired source's id and is
    nobody's (`exclusions.of_source`). The caller holds the sources lease."""
    with sequential_reads():
        stored = (await exclusion_store.read(src.org, src.namespace, [src.name])).get(src.name)
    if stored is not None and stored.detail:
        await exclusion_store.write(src.org, src.namespace, src.name, source_id="", detail="")


async def _drop_governance(
    org: str, namespace: str, srcs: list[KnowledgeSource]
) -> dict[str, list[str]]:
    """The retention controls, exclusion rules and pending changes of sources that were
    removed or retired with their namespace go with them, in keyed statements only,
    whatever the count: one read per table, each pending change written `cancelled`, each
    controls row of the live id written back to the defaults under the nil id (which
    stops a running governance leg before its next batch), each active rule written
    `removed` and blanked, and the governance rows reset keeping their `unsettled` ids
    plus the changes just cancelled. A recording source's store check row is written
    empty, and its follow-mode id, its check's id and the id of the check that one
    replaced join those ids. Answers {name: ids cancelled}, whose candidates the caller
    cancels after the lease. The caller holds the sources lease."""
    served = [s for s in srcs if domain.served(s)]
    if not served:
        return {}
    names = [s.name for s in served]
    recordings = [s.name for s in served if s.kind == "recording"]
    with sequential_reads():
        controls = await controls_store.read_controls(org, namespace, names)
        pending = await controls_store.read_changes(org, namespace, names, states=("pending",))
        states = await gov_store.read_states(org, namespace, names)
        rules = await rules_store.read_active(org, namespace, names)
        checks = await check_store.read_checks(org, namespace, recordings) if recordings else {}
    by_name = {s.name: s for s in served}
    cancelled: dict[str, list[str]] = {}
    change_rows: list[dict[str, Any]] = []
    for row in pending:
        src = by_name.get(str(row["source_name"]))
        if src is None or str(row.get("source_id")) != src.source_id:
            continue
        cancelled.setdefault(src.name, []).append(str(row["change_id"]))
        change_rows.append(
            {
                **row,
                "org": org,
                "namespace": namespace,
                "state": "cancelled",
                "changed_at": utc_now(),
                "agent": "-",
                "user_id": "-",
                "session_id": "-",
            }
        )
    blanks = [
        s
        for s in served
        if (kept := controls.get(s.name)) is not None and str(kept.get("source_id")) == s.source_id
    ]
    emptied: dict[str, check_store.StoredCheck] = {}
    for s in served:
        own, stored = controls.get(s.name), checks.get(s.name)
        if own is not None and str(own.get("source_id")) == s.source_id and own.get("follow_store"):
            cancelled.setdefault(s.name, []).append(check_domain.follow_change_id(s.source_id))
        if stored is not None and stored.source_id == s.source_id:
            emptied[s.name] = check_store.StoredCheck("", "")
            ran = check_domain.decode(stored.source_id, stored.detail, source_id=s.source_id)
            if ids := [i for i in (ran.check_id, ran.replaces) if i]:
                cancelled.setdefault(s.name, []).extend(ids)
    governed = {s.name for s in blanks} | set(cancelled) | set(states)
    if emptied:
        await check_store.write_checks(org, namespace, emptied)
    if change_rows:
        version = await controls_store.change_next_version(org, namespace)
        await controls_store.insert_changes([{**r, "version": version} for r in change_rows])
    if blanks:
        version = await controls_store.controls_next_version(org, namespace)
        await controls_store.insert_controls(
            [
                controls_store.controls_row(
                    s, controls_domain.defaults(s.kind, ""), "", actor="", version=version
                )
                for s in blanks
            ]
        )
    await _drop_rules(org, namespace, by_name, rules)
    deltas = {
        s.name: (
            s.source_id,
            controls_domain.StateDelta(reset=True, add_unsettled=tuple(cancelled.get(s.name, ()))),
        )
        for s in served
        if s.name in governed
    }
    await gov_store.update_states(org, namespace, deltas)
    return cancelled


async def _drop_rules(
    org: str,
    namespace: str,
    by_name: dict[str, KnowledgeSource],
    rows: Sequence[dict[str, Any]],
) -> None:
    """Each active rule of a dropped source id written `removed` and blanked, in one
    insert at one version past every rule row of the namespace."""
    mine = [
        (src, r)
        for r in rows
        if (src := by_name.get(str(r["source_name"]))) is not None
        and str(r.get("source_id")) == src.source_id
    ]
    if not mine:
        return
    version = await rules_store.rules_next_version(org, namespace)
    await rules_store.insert(
        [rules_store.removed_from_read(src, r, actor="", version=version) for src, r in mine]
    )


async def require_manager(src: KnowledgeSource) -> None:
    """Who removes a source, and who changes its exclusion list: the subject that
    assigned an assigned source or the deployment's operator; the owner or a namespace
    administrator for any other worker source and a connected one; a current operator
    for a crawl source; a namespace administrator for the rest."""
    if domain.is_assigned(src):
        _require_registrant_or_operator(src)
    elif domain.is_worker_source(src) or src.credential_mode == "connected":
        from server.knowledge.app.connected_sources import require_operator

        await require_operator(src)
    elif src.credential_mode == "crawl":
        from server.knowledge.app.crawl_sources import require_operator as crawl_operator

        await crawl_operator(src)
    else:
        await _require_source_admin(src.org, src.namespace)


def _require_registrant_or_operator(src: KnowledgeSource, does: str = "removes it") -> None:
    """An assigned source is removed only by the subject that assigned it, which
    `managed_by` shows every reader of the namespace. The deployment's operator, a
    token that wields `platform_admin`, removes it too, which is how a rollback takes
    the copies away. Anyone else, a namespace or org administrator included, is
    refused. With sign-in off no transport asks for a token, so there is no caller to
    refuse. The same callers accept a retirement its turn held; `does` ends the refusal
    with what the two alone do."""
    auth = current_auth()
    if auth is None:
        if not settings.auth_actually_required():
            return
    elif auth.subject == src.registrant_subject or auth.has_role(Role.PLATFORM_ADMIN):
        return
    refused = (
        f"source {src.name!r} is managed by {src.registrant_subject}; only that subject "
        f"or a platform administrator {does}"
    )
    raise AuthInsufficientError(
        authz.unwielded_note(refused, authz.wielding_admits(auth), auth),
        code="SOURCE_MANAGED_BY_REGISTRANT",
    )


async def _require_syncable(src: KnowledgeSource) -> None:
    _require_native(src)
    if src.credential_mode == "connected":
        from server.knowledge.app.connected_sources import require_operator

        await require_operator(src)
    elif src.credential_mode == "crawl":
        from server.knowledge.app.crawl_sources import require_operator as crawl_operator

        await crawl_operator(src)
    else:
        await _require_source_admin(src.org, src.namespace)
        _require_served(src)


async def handle_knowledge_source_sync_now(
    input: KnowledgeSourceSyncNowInput,
) -> KnowledgeSourceSyncNowOutput:
    src = await _source_or_404(input.org, input.namespace, input.name)
    if domain.is_assigned(src):
        return await _request_assigned_sync(input, src)
    if domain.is_worker_source(src):
        return await _request_worker_refresh(src)
    await _require_syncable(src)
    _require_supported_recording_provider(src)
    await _require_source_namespace(input.org, input.namespace)
    async with sources_lease(input.org, input.namespace):
        # A request meant for the source this call read must not be recorded on another
        # source added under the name meanwhile.
        with sequential_reads():
            fresh = await _source_or_404(input.org, input.namespace, src.name)
        if fresh.source_id != src.source_id:
            raise SourceReplacedError(
                f"source {src.name!r} was removed and added again; call "
                "knowledge.source.sync_now again for the current source"
            )
        await _require_syncable(fresh)
        state = await _read_state(fresh)
        # A full request waiting (an update's) already asks for more: a plain sync now
        # leaves it as it is, neither narrowed nor started over. Only an assigned
        # source holds a retirement, so here `accept_absent` asks for a full pass.
        full = bool(input.full or input.accept_absent)
        if full or not _full_request_waiting(state):
            await _update_state(fresh, state, _asked(full=full))
        starts_after = await start_soon(fresh, state)
    return KnowledgeSourceSyncNowOutput(
        name=src.name,
        enabled=bool(settings.knowledge_source_sync_enabled),
        starts_after=starts_after,
    )


async def start_soon(src: KnowledgeSource, state: dict[str, str]) -> str:
    """Mark the sync request recorded for `src` for the request worker, which starts its
    turn within a minute, and answer the earliest time that turn starts, ISO UTC. The
    caller holds `sources_lease` and passes the sync state it read under it. A marker
    that already reads pending is left as it is. No marker and '' for a request the
    sync worker's next pass serves instead: a source that is not shown to every reader
    of its namespace, one whose last turn did not end ok (a failing source gets no more
    turns than polling gives it), an inactive namespace, and a namespace an erasure
    will still run on."""
    detail = domain.json_object(state.get("detail", ""))
    if not domain.served(src) or str(detail.get("status") or "ok") != "ok":
        return ""
    with sequential_reads():
        if await store.inactive_namespaces([(src.org, src.namespace)]):
            return ""
        if await erasure_open(src.org, src.namespace):
            return ""
        marked = await request_markers.read(src.org, src.namespace, src.name)
    if not marked:
        await request_markers.write(src.org, src.namespace, src.name, pending=True)
    now = utc_now()
    gap_s = settings.knowledge_source_sync_request_gap_seconds
    # `sync_now` alone reads the answer, and its request is never held: the gap only.
    not_before = domain.prompt_not_before(detail, gap_s=gap_s, hold_s=0.0)
    return max(now, not_before or now).isoformat(timespec="seconds")


async def erasure_open(org: str, namespace: str) -> bool:
    """Whether an erasure of the namespace will still run. No request marker is written
    or cleared meanwhile: the erasure purges the table once, and a row written after
    that would outlast it."""
    try:
        await _require_no_erasure(org, namespace)
    except ErasureRunningError:
        return True
    return False


async def _request_assigned_sync(
    input: KnowledgeSourceSyncNowInput, src: KnowledgeSource
) -> KnowledgeSourceSyncNowOutput:
    """Record a sync request for a source assigned to a worker subject, from any writer
    of the namespace: the worker's next claim starts the turn. One request waits at a
    time, so a turn that started with it can tell it from a later one. A paused source
    takes none and refuses by name (SOURCE_PAUSED).
    With `accept_absent`, from the subject that assigned the source or the deployment's
    operator alone, the request is a full one that accepts the retirement a turn held.
    It is always written, with a stamp of its own in place of a request that waits: a
    turn already running started before that stamp, so only a turn claimed after the
    acceptance retires under it, and it ends with that turn (`schedule.ended`)."""
    async with sources_lease(input.org, input.namespace):
        with sequential_reads():
            fresh = await _source_or_404(input.org, input.namespace, src.name)
        if fresh.source_id != src.source_id:
            raise SourceReplacedError(
                f"source {src.name!r} was removed and added again; call "
                "knowledge.source.sync_now again for the current source"
            )
        if input.accept_absent:
            _require_registrant_or_operator(fresh, "accepts its held retirement")
        try:
            config, _items = decode_assigned_source(fresh)
        except AssignedSourceRefused:
            _require_native(fresh)
            raise
        if config.paused:
            raise _paused(src)
        state = await _read_state(fresh)
        # A turn compares the stamp with when its lease was taken.
        stamp = _request_stamp()
        if input.accept_absent:
            # The acceptance is stored as the stamp of its own request, so it is read
            # with that request alone. A full request kept beside the one that waited
            # (`full_again`) is answered by this one.
            asked = {"requested_at": stamp, "full": True, "accept_absent": stamp}
            await _update_state(fresh, state, {**asked, "full_again": False})
        elif not domain.json_object(state.get("detail", "")).get("requested_at"):
            await _update_state(fresh, state, {"requested_at": stamp, "full": bool(input.full)})
    return KnowledgeSourceSyncNowOutput(name=src.name, enabled=True, starts_after="", copies="kept")


def _paused(src: KnowledgeSource) -> SourcePausedError:
    return SourcePausedError(
        f"source {src.name!r} is paused; resume it with knowledge.source.update "
        "(paused: false), then ask again"
    )


def _refreshable(src: KnowledgeSource) -> None:
    """Refuse a refresh of a source worker's registration that stores nothing (`live`,
    BAD_CONFIG) or is paused (SOURCE_PAUSED)."""
    config, _selection = _registered(src)
    if config.mode == "live":
        raise BadConfigError("a live source stores nothing to refresh")
    if config.paused:
        raise _paused(src)


async def _request_worker_refresh(src: KnowledgeSource) -> KnowledgeSourceSyncNowOutput:
    """Record a refresh request for a source worker's registration, from its owner or a
    namespace administrator, as its removal: the source's next turn in the sync worker's
    pass reads every selected resource once (`source_sync_worker`). One request waits at
    a time, and it waits for the source's turn in the pass. A registration has no
    listing, so no request is a full one."""
    from server.knowledge.app.connected_sources import require_operator

    await require_operator(src)
    await _require_source_namespace(src.org, src.namespace)
    _refreshable(src)
    async with sources_lease(src.org, src.namespace):
        with sequential_reads():
            fresh = await _source_or_404(src.org, src.namespace, src.name)
        if fresh.source_id != src.source_id:
            raise SourceReplacedError(
                f"source {src.name!r} was removed and added again; call "
                "knowledge.source.sync_now again for the current source"
            )
        await require_operator(fresh)
        _refreshable(fresh)
        state = await _read_state(fresh)
        if not domain.json_object(state.get("detail", "")).get("requested_at"):
            await _update_state(fresh, state, {"requested_at": _request_stamp(), "full": False})
    return KnowledgeSourceSyncNowOutput(
        name=src.name,
        enabled=bool(
            settings.knowledge_source_sync_enabled
            and settings.knowledge_source_worker_copies_enabled
        ),
        starts_after="",
        copies="kept",
    )


async def current_native_source(src: KnowledgeSource) -> KnowledgeSource | None:
    """Read the active native registration before writing for a source read earlier."""
    fresh = await store.get_source(src.org, src.namespace, src.name)
    if fresh is None or fresh.source_id != src.source_id or domain.is_worker_source(fresh):
        return None
    return fresh


async def request_full_sync(src: KnowledgeSource) -> None:
    """Record a full sync request for `src`, as `sync_now(full=true)` does, unless
    one is already waiting: `loom knowledge sync --full` run again while a turn
    has not finished the request goes on with it rather than starting over. It
    records nothing when the source is gone, replaced or a worker source. Like every
    person's request it clears the hold an empty turn left: a plain `sync_now` over a
    waiting full request writes no state, so it could not clear the hold itself."""
    async with sources_lease(src.org, src.namespace):
        with sequential_reads():
            fresh = await current_native_source(src)
        if fresh is None:
            return
        state = await _read_state(fresh)
        if _full_request_waiting(state):
            return
        await _update_state(fresh, state, _asked(full=True))


async def save_sync_detail(src: KnowledgeSource, changes: dict[str, Any]) -> bool:
    """Merge `changes` into the source's sync state now, re-read under the sources lease
    as every write of it, keeping its stamp and every other key. False, writing nothing,
    when the source is gone, replaced or a worker source; a failed write raises."""
    async with sources_lease(src.org, src.namespace):
        with sequential_reads():
            fresh = await current_native_source(src)
        if fresh is None:
            return False
        await _update_state(fresh, await _read_state(fresh), changes)
    return True


async def request_full_turn(src: KnowledgeSource) -> None:
    """Record a full sync request for `src`, read under the sources lease the caller
    holds. An assigned source's is a new request, stamped now: a turn already running
    listed under the state it claimed with, so only a turn claimed after this stamp
    answers it. A waiting request the running turn started with keeps its stamp, by
    which that turn's commits know the request, and with it whether the turn is full,
    as their own (`schedule.own_request`); the new request is kept beside it as
    `full_again`, and the turn's end makes it the waiting one (`schedule.ended`).
    Any other source keeps a full request that already waits."""
    state = await _read_state(src)
    if not domain.is_assigned(src):
        if not _full_request_waiting(state):
            await _update_state(src, state, _asked(full=True))
        return
    detail = domain.json_object(state.get("detail", ""))
    # A lease row that cannot be read fails the call before anything is written.
    turn = await store.turn_holder(domain.turn_lease_name(src.org, src.namespace, src.name))
    if (
        turn is not None
        and not turn.stale
        and schedule.own_request(schedule.turn_state(detail), turn.acquired_at)
    ):
        detail["full_again"] = True
    else:
        # A turn claimed after this stamp lists after every request made so far. An
        # acceptance that waits with the request it replaces stays with this one.
        accepted = schedule.turn_state(detail).request_accept_absent
        detail.pop("full_again", None)
        detail.update(requested_at=_request_stamp(), full=True)
        if accepted:
            detail["accept_absent"] = detail["requested_at"]
    await store.write_state(
        src.org,
        src.namespace,
        src.name,
        source_id=src.source_id,
        state_value=state.get("state_value", ""),
        detail=detail,
    )


def _full_request_waiting(state: dict[str, str]) -> bool:
    """Whether a full sync request waits in `state` that no turn has finished yet."""
    detail = domain.json_object(state.get("detail", ""))
    return bool(detail.get("full") and detail.get("requested_at"))


async def _read_state(src: KnowledgeSource) -> dict[str, str]:
    """The source's stored sync state, {} when it has none, with its maps: every caller
    writes it back."""
    with sequential_reads():
        states = await store.read_states(
            src.org, src.namespace, {src.name: src.source_id}, maps=True
        )
    return states.get(src.name) or {}


async def _update_state(
    src: KnowledgeSource, state: dict[str, str], changes: dict[str, Any]
) -> None:
    """Merge `changes` into the sync state `state` read under the lease, keeping its
    stamp."""
    detail = domain.json_object(state.get("detail", ""))
    detail.update(changes)
    await store.write_state(
        src.org,
        src.namespace,
        src.name,
        source_id=src.source_id,
        state_value=state.get("state_value", ""),
        detail=detail,
    )


async def deactivate_namespace_sources(org: str, namespace: str) -> list[str]:
    """Retire every active source of a namespace that is going away (its repository
    removed, the namespace deleted or erased): an inactive row with the credential
    cleared, so nothing reads or opens it again. A worker source goes inactive with its
    config and items unchanged and its credentials cleared (and a crawl row's selected
    addresses, approval and registrant); a mirrored one, worker sources included, and one
    assigned to a worker subject have their copies queued for retirement, and a source's
    exclusion list goes with it. The caller holds `sources_lease`. The names retired."""
    with sequential_reads():
        found = await store.list_sources(org, namespace)
    from server.knowledge.app.source_push import retire

    for src in found:
        owns_copies = src.access == domain.MIRRORED_ACCESS or domain.is_assigned(src)
        pending = await _queue_retirement(src) if owns_copies else False
        await retire(src)
        await store.insert_source(domain.retired(src, pending or src.pending_delete))
        await _drop_exclusions(src)
    # Once for every source: the orphan rows' ids are cancelled by governance's next pass.
    await _drop_governance(org, namespace, found)
    return sorted(src.name for src in found)


async def retire_owner_inactive(src: KnowledgeSource) -> None:
    """Retire a source whose owner's authority is gone for good, as a removal does, its
    state reading `owner_inactive`. The caller holds `sources_lease` and read `src` under it."""
    pending = await _queue_retirement(src)
    from server.knowledge.app.source_push import retire

    await retire(src)
    await store.insert_source(domain.retired(src, pending or src.pending_delete))
    await store.write_state(
        src.org,
        src.namespace,
        src.name,
        source_id=src.source_id,
        state_value="",
        detail={"status": "owner_inactive"},
    )


async def _queue_retirement(src: KnowledgeSource, *, reason: str = REMOVED) -> bool:
    """Called under the sources lease, before inactivation; never creates a mirror. The
    entry is filed under the source's home: the namespace itself for an assigned source,
    its mirror for any other. `reason`: why the copies go (`store.source_retirements`)."""
    from server.knowledge.app.mirrors import live_mirror
    from server.knowledge.store.source_retirements import Retirement, write

    home = src.namespace if domain.is_assigned(src) else await live_mirror(src.org, src.namespace)
    if not home:
        return False  # inactivation fences the first mirror's creation under this lease
    item = Retirement(
        src.org,
        src.namespace,
        src.name,
        src.source_id,
        src.kind,
        home,
        reason=reason,
        queued_at=_now_iso(),
    )
    await write(item, pending=True)
    return True


async def _retirement_pending(src: KnowledgeSource) -> bool:
    """Whether a removed assigned source's copies are still queued for retirement."""
    from server.knowledge.store.source_retirements import Retirement, pending

    return await pending(
        Retirement(src.org, src.namespace, src.name, src.source_id, src.kind, src.namespace)
    )


async def retire_sources_of(org: str, namespaces: list[str], *, wait_s: float) -> int:
    """Retire the sources of `namespaces` (an erasure's) and wait for every sync turn of
    theirs still running; every lease wait (an add's, the retirement's, each sync turn's)
    shares one `wait_s` deadline. A source add while the saga runs is refused
    (`ERASURE_RUNNING`) under the namespace's lease, so once no add holds that lease, one
    sequential read finds every source an add wrote."""
    deadline = time.monotonic() + wait_s
    with sequential_reads():
        for namespace in sorted(set(namespaces)):
            await _wait_until_free(
                _sources_lease_name(org, namespace),
                deadline,
                f"a change to the document sources of {namespace!r} is running; retry",
            )
        found = await store.sources_in(org, namespaces)
    waits = set(found)
    retired = 0
    for namespace in sorted({ns for ns, _ in found}):
        async with sources_lease(org, namespace, wait_s=max(0.0, deadline - time.monotonic())):
            names = await deactivate_namespace_sources(org, namespace)
        retired += len(names)
        waits.update((namespace, name) for name in names)
    # Wait out turns that read their source before the retirement: inactive names too,
    # since a retried step finds none active.
    for namespace, name in sorted(waits):
        await _wait_until_free(
            domain.turn_lease_name(org, namespace, name),
            deadline,
            f"a sync turn of {name!r} in {namespace!r} is running; retry",
        )
    # The retention controls, changes, kept items and exclusion rules of every source of
    # the namespaces, once no turn or governance visit (both under the turn lease) can
    # write them again.
    await controls_store.delete_namespaces(org, namespaces)
    await rules_store.delete_namespaces(org, namespaces)
    return retired


async def retire_frozen_sources(org: str, namespaces: list[str]) -> int:
    """Under the Postgres authority, the namespace erasure's ClickHouse leg, once
    `retire_sources_of` has retired the Postgres rows: the registry rows the first boot
    copied and left in ClickHouse retired (`store.retire_frozen`), then the retention
    controls, changes, kept items and exclusion rules of the namespaces' sources, which a
    ClickHouse restore would bring back. How many rows were retired."""
    retired = await store.retire_frozen(org, namespaces)
    await controls_store.delete_namespaces(org, namespaces)
    await rules_store.delete_namespaces(org, namespaces)
    return retired


async def _wait_until_free(lease_name: str, deadline: float, busy: str) -> None:
    """Return once no live holder keeps `lease_name`; past `deadline`, OVERLOADED."""
    while await leases.has_live_holder(lease_name):
        if time.monotonic() >= deadline:
            raise OverloadedError(busy)
        await asyncio.sleep(0.5)


def source_add_audit_subject(input: KnowledgeSourceAddInput, response: Any) -> dict[str, Any]:
    """What an add's audit row records: the source as stored, never the
    credential. `loom.audit_log` outlives the source and must hold no secret."""
    if input.credential_mode == "crawl":
        return {
            "org": input.org,
            "namespace": input.namespace,
            "name": response["name"],
            "kind": response["kind"],
            "credential_mode": "crawl",
            "dry_run": input.dry_run,
            "delegation": response["crawl_proof"],
        }
    if input.credential_mode == "connected":
        return {
            "org": input.org,
            "namespace": input.namespace,
            "name": response["name"],
            "kind": response["kind"],
            "credential_mode": "connected",
            "dry_run": input.dry_run,
        }
    subject = {
        "org": input.org,
        "namespace": input.namespace,
        "name": response["name"],
        "kind": response["kind"],
        "items": response["items"],
        "include": response["include"],
        "config": response["config"],
        "mine_decisions": input.mine_decisions,
        "dry_run": input.dry_run,
    }
    if input.retention is not None:
        subject["retention"] = {
            "retention_days": input.retention.retention_days,
            "retention_scope": input.retention.retention_scope,
        }
    if input.rules:
        subject["rules"] = [{"kind": r.kind} for r in input.rules]
    if response["kind"] == "recording":
        subject["recording_links"] = input.recording_links
    if response["kind"] == "slack":
        # The attestation, and which notice it was given for: the server's text for these
        # options, by its hash. Never the text or a person's name.
        subject["members_notified"] = input.members_notified
        subject["backfill_days"] = response["backfill_days"]
        # A dry run's notice is '' when the namespace title was not read: no hash then,
        # so a recorded one always names a text the caller was shown.
        if response["notice"]:
            subject["notice_sha256"] = sha256_text(response["notice"])
    return subject


def source_update_audit_subject(input: KnowledgeSourceUpdateInput, response: Any) -> dict[str, Any]:
    """Which source changed and the items added and removed, never the credential."""
    if response.get("crawl_proof") is not None:
        return {
            "org": input.org,
            "namespace": input.namespace,
            "name": response["name"],
            "delegation": response["crawl_proof"],
            "items_added": len(response.get("added") or []),
            "items_removed": len(response.get("removed") or []),
        }
    # `paused` is a flag, not content: a marked request's row names it too.
    paused = {} if input.paused is None else {"paused": input.paused}
    if request_work.mirror_marked():
        return {"org": input.org, "namespace": input.namespace, "name": response["name"], **paused}
    attested: dict[str, Any] = {}
    if input.members_notified is not None:
        attested["members_notified"] = input.members_notified
        if input.members_notified:
            attested["notice_sha256"] = sha256_text(response["notice"])
    if input.read_again:
        attested["read_again"] = domain.channel_ids(input.read_again)  # as the update applied them
    if (optout := response.get("optout_reaction")) is not None:
        # The reaction the call stored, '' when cleared; none when it changed nothing. An
        # emoji name, never a person.
        attested["optout_reaction"] = optout
    return {
        "org": input.org,
        "namespace": input.namespace,
        "name": response["name"],
        "added": response["added"],
        "removed": response["removed"],
        "include": response["include"] if input.include is not None else None,
        "mine_decisions": input.mine_decisions,
        **({} if input.recording_links is None else {"recording_links": input.recording_links}),
        **paused,
        **attested,
    }


def source_rotate_audit_subject(input: KnowledgeSourceRotateInput, response: Any) -> dict[str, Any]:
    """Which source's credential was replaced, never the credential."""
    subject = {"org": input.org, "namespace": input.namespace, "name": response["name"]}
    if response.get("crawl_proof") is not None:
        subject["delegation"] = response["crawl_proof"]
    return subject


__all__ = [
    "credential_of",
    "deactivate_namespace_sources",
    "document_address",
    "document_addresses_in",
    "failing_sources",
    "retire_sources_of",
    "request_full_sync",
    "save_sync_detail",
    "assigned_interval",
    "erasure_open",
    "slack_team_ids",
    "sources_lease",
    "start_soon",
    "handle_knowledge_source_add",
    "handle_knowledge_source_check",
    "handle_knowledge_source_inspect",
    "handle_knowledge_source_list",
    "handle_knowledge_source_parse_links",
    "handle_knowledge_source_remove",
    "handle_knowledge_source_rotate",
    "handle_knowledge_source_sync_now",
    "handle_knowledge_source_update",
    "source_add_audit_subject",
    "source_rotate_audit_subject",
    "source_update_audit_subject",
]
