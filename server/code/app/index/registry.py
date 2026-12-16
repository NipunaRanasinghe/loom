"""Register code namespaces in the namespace directory.

The code plane keys every row on (org, namespace); without a loom.namespaces row its
namespaces would be invisible to the dashboard's sidebar, un-mintable from Setup, and
indistinguishable from memory namespaces. Each ingest pass calls
ensure_registered() once per process per repo entry: if no directory row exists, insert
one with kind='code' and visibility='private' (read access stays grant-driven — see
docs), from the registry row read then, or the snapshot when there is none. An
existing row is re-inserted in full in three cases only, each deciding from the registry
row read again under the namespace's claims, as this process's snapshot of it may
predate a maintainer's change: a standard row not yet open is opened when an access row
newer than it says open, or with no access row when the operator's entry says public; a
row not restricted is narrowed when the entry is restricted and no access row says
otherwise; an operator entry's restricted row is widened when a standard access row is
newer than it (the maintainer's own decision; a page branch's is widened only by
`code.repo.set_access`). A newer access row is required because
`code.repo.set_access` writes the directory row first. An add that takes a name back
from its soft-deleted row writes it again before the entry (`register_taken_back`); no
other caller brings a deleted row back. The ingest pass sets the entry's mirror and
checkouts to `repo_dir_mode`, not here.
"""

from __future__ import annotations

import logging
import math
from contextlib import nullcontext
from datetime import UTC, datetime
from typing import Any

from server.core import pg, pg_registry
from server.core.ttl_cache import TtlCache

logger = logging.getLogger("loom.code_index.registry")

# The branches this process registered, or found registered.
_DONE: TtlCache[tuple[str, str], bool] = TtlCache(math.inf, name="code.registered", maxsize=50_000)
# The branches whose maintainer sync ran in this process after the self-service
# registry was read: before that read the sync does nothing, so it runs again.
_SYNCED: TtlCache[tuple[str, str], bool] = TtlCache(
    math.inf, name="code.maintainers_synced", maxsize=50_000
)


def describe(repo: str, branch: str) -> str:
    return f"Code index of {repo} @ {branch} (read-only reference data)"


async def sync_maintainers(cfg: Any, client: Any) -> None:
    """On first sight of a branch namespace each process, bring onto it the admins
    of the repository's branches that reach it (`maintainers._reaches`); a restricted
    branch added from the page takes the operator entries' admins only. Until
    the self-service registry is first read the sync does nothing, and a later
    pass syncs the branch again."""
    from server.code.app.index import maintainers
    from server.code.app.index.repo_registry import registry_read

    read = registry_read()  # before the sync: a read landing during it is not this sync's
    await maintainers.sync_quietly(cfg.org, cfg.namespace, ch=client)
    if read:
        _SYNCED.put((cfg.org, cfg.namespace), True)


async def ensure_registered(
    cfg: Any, *, ch: Any | None = None, sync: bool = True, account_held: bool = False
) -> bool:
    """Idempotent. Returns True when a row was inserted this call. `sync=False` leaves the
    maintainers' fan-out, whose claims wait, to a caller that runs `sync_maintainers` once
    its own claim is released. `account_held`: the caller holds the namespace's account
    claim."""
    from server.auth.grant_claims import account_change, admins_change
    from server.core.ch import get_client

    key = (cfg.org, cfg.namespace)
    if key in _DONE:
        if sync and key not in _SYNCED:
            await sync_maintainers(cfg, ch or get_client())
        return False
    client = ch or get_client()
    try:
        # Account claim: every writer that rewrites the directory row holds it.
        # Admins claim: a maintainer copy onto this branch holds it, so it lands before a
        # narrowing or sees it.
        account = nullcontext() if account_held else account_change(cfg.org, cfg.namespace)
        async with account, admins_change(cfg.org, cfg.namespace):
            inserted = await _write_row(cfg, client)
        _DONE.put(key, True)
        if sync:
            await sync_maintainers(cfg, client)
        return inserted
    except Exception as e:  # noqa: BLE001 — the next ingest pass retries; indexing must not stop
        logger.warning(
            "code namespace registration skipped for %s/%s: %s", cfg.org, cfg.namespace, e
        )
        return False


async def insert_first_row(
    client: Any,
    *,
    org: str,
    namespace: str,
    description: str,
    restricted: bool,
    join_policy: str,
    replaces: dict[str, Any] | None = None,
    wait: bool = True,
) -> pg_registry.Written:
    """Write a code namespace's first directory row. The caller holds the namespace's
    account and admins claims, under which it found no row, or the soft-deleted row it
    `replaces`. Without `wait`, a caller with steps after it waits on the write last."""
    from server.auth.authz import identity_write
    from server.identity.domain.take_back import kept_policy

    now = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
    row = {
        **kept_policy(replaces),
        "org": org,
        "namespace": namespace,
        "owner_email": "",
        "description": description,
        "tags": ["code"],
        "active": True,
        "kind": "code",
        # Every code row is visibility=private. Discovery does not depend on it (the
        # Repositories page and namespace.browse list code rows by kind), and `public`
        # would let authz read the index without a join. join_policy alone says how a
        # person gets in.
        "visibility": "private",
        "classification": "restricted" if restricted else "standard",
        "join_policy": join_policy,
        "created_at": now,
        # Never behind the row it replaces: on a tie the row inserted last wins.
        "updated_at": max(now, replaces["updated_at"]) if replaces else now,
    }
    if pg.enabled():
        return await pg_registry.write([row], wait=wait)
    with identity_write(org):
        await client.insert("loom.namespaces", [row])
    return pg_registry.Written()


async def register_taken_back(
    org: str,
    namespace: str,
    description: str,
    replaces: dict[str, Any],
    *,
    restricted: bool,
    join_policy: str,
) -> pg_registry.Written:
    """Write again the soft-deleted row `replaces` of a name an add took back, before the
    add stores its entry: no pass writes a soft-deleted row again, so a failed write refuses
    the add while a retry can still take the name. The caller holds the account claim, and
    waits on the write it returns as its last step."""
    from server.auth.grant_claims import admins_change
    from server.core.ch import get_client
    from server.identity.app.namespace_classification import note_restricted

    async with admins_change(org, namespace):
        written = await insert_first_row(
            get_client(),
            org=org,
            namespace=namespace,
            description=description,
            restricted=restricted,
            join_policy=join_policy,
            replaces=replaces,
            wait=False,
        )
    if restricted:
        note_restricted(org, namespace)
    return written


async def _access_row(cfg: Any, client: Any) -> dict[str, Any] | None:
    """The namespace's registry row read now; None for an inactive one, which a removed
    branch added from the page leaves behind and which decides nothing."""
    from server.code.store.index import CodeRepo

    row = await CodeRepo(client).code_repo_row(cfg.org, cfg.namespace)
    return row if row is not None and row.get("active") is not False else None


async def _register_first_row(cfg: Any, client: Any, *, restricted: bool, public: bool) -> None:
    """The first directory row: the registry row read now decides over this process's
    snapshot of it (`restricted`, `public`), which decides only when there is none."""
    from server.identity.app.namespace_classification import note_restricted

    access = await _access_row(cfg, client)
    join_policy = "open" if public else "approval"
    if access is not None:
        restricted = str(access.get("classification")) == "restricted"
        join_policy = str(access.get("join_policy") or "approval")
        if restricted and join_policy == "open":
            join_policy = "approval"  # registered restricted, never open
    await insert_first_row(
        client,
        org=cfg.org,
        namespace=cfg.namespace,
        description=describe(cfg.repo, cfg.git_branch),
        restricted=restricted,
        join_policy=join_policy,
    )
    if restricted:
        note_restricted(cfg.org, cfg.namespace)
    logger.info(
        "registered code namespace %s/%s (kind=code, classification=%s)",
        cfg.org,
        cfg.namespace,
        "restricted" if restricted else "standard",
    )


async def _write_again(client: Any, cfg: Any, row: dict[str, Any], changes: dict[str, Any]) -> None:
    """Write the directory row `row` again with `changes`; under the Postgres authority,
    onto the head row as it stands under its lock."""
    from server.auth.authz import identity_write

    if pg.enabled():
        await pg_registry.change(cfg.org, cfg.namespace, lambda held: held and {**held, **changes})
        return
    new = dict(row)
    new.update(changes)
    with identity_write(cfg.org):
        await client.insert("loom.namespaces", [new])


async def _write_row(cfg: Any, client: Any) -> bool:
    """`ensure_registered`'s directory write; True when a row was inserted."""
    from server.identity.app.namespace_classification import note_restricted
    from server.identity.app.registration import namespace_row

    restricted = cfg.classification == "restricted"
    public = cfg.public and not restricted
    # SELECT * so a narrowing re-insert mirrors EVERY column forward
    # (ReplacingMergeTree: a partial row resets what it omits).
    row = await namespace_row(cfg.org, cfg.namespace, ch=client)
    now = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
    if row is None:
        await _register_first_row(cfg, client, restricted=restricted, public=public)
        return True
    classification = str(row.get("classification") or "standard")
    opening = public and classification == "standard" and str(row.get("join_policy")) != "open"
    narrowing = restricted and classification != "restricted"
    # An operator entry only: a branch added from the page is widened by set_access alone.
    widening = (
        not restricted
        and cfg.source == "config"
        and cfg.access_source == "registry"
        and classification == "restricted"
    )
    if not (opening or narrowing or widening):
        return False
    # Each follows the registry row read now: this process's snapshot of it may
    # predate a maintainer's change. With no registry row the operator's entry decides.
    access = await _access_row(cfg, client)
    access_restricted = access is not None and str(access.get("classification")) == "restricted"
    # A standard access row newer than the directory row: a maintainer's decision the
    # directory has not taken yet.
    follows_access = access is not None and not access_restricted and _newer(access, row)
    if access is None:
        access_open = cfg.source == "config"  # the operator's entry alone says public
    else:
        access_open = follows_access and str(access.get("join_policy")) == "open"
    if opening and access_open:
        # The access row newer than the row (or, with none, the operator's entry) says
        # public; the row is brought to open + discoverable. Open means joinable, not
        # readable — the row stays visibility=private; reads need the join.
        await _write_again(
            client, cfg, row, {"join_policy": "open", "visibility": "private", "updated_at": now}
        )
        logger.info(
            "code namespace %s/%s directory row set open (%s says public)",
            cfg.org,
            cfg.namespace,
            "the operator's entry" if access is None else "the access row",
        )
    if narrowing and (access is None or access_restricted):
        narrowing_to = {"classification": "restricted", "visibility": "private", "updated_at": now}
        await _write_again(client, cfg, row, narrowing_to)
        note_restricted(cfg.org, cfg.namespace)
        logger.warning(
            "code namespace %s/%s directory row narrowed to restricted "
            "(config says so; the row said %s)",
            cfg.org,
            cfg.namespace,
            row.get("classification"),
        )
    if widening and follows_access:
        # A maintainer opened the repository; the directory follows the access row,
        # written after it, not the entry's default
        widened_to = {
            "classification": "standard",
            "join_policy": str((access or {}).get("join_policy") or "approval"),
            "updated_at": now,
        }
        await _write_again(client, cfg, row, widened_to)
        logger.warning(
            "code namespace %s/%s directory row widened to standard (a maintainer's "
            "access row says so; the row said restricted)",
            cfg.org,
            cfg.namespace,
        )
    return False


def _newer(access: dict[str, Any], row: dict[str, Any]) -> bool:
    """The access row was written after the directory row: only then is it a decision
    the directory has not taken yet (`code.repo.set_access` writes the directory row
    first)."""
    written, seen = access.get("updated_at"), row.get("updated_at")
    return written is not None and seen is not None and written > seen


def reset_for_tests() -> None:
    _DONE.clear()
    _SYNCED.clear()
