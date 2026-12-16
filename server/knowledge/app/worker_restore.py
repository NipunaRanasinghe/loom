"""Offline restore of worker sources, before the connected-account and crawl cleanups.

The store the restore did not touch is the record of an owner's deletion. After a
ClickHouse restore that is Postgres's account table: an account row stays, active or
revoked, until an erasure deletes it, so a registration whose account is absent is
removed again. After a Postgres restore it is the directory's deleted user and the
revocations: a deleted owner's accounts, challenges, reader links and worker source rows
are deleted again by the cutoff rule of the deletion. An assignment names no owner and is left as
restored. No worker is asked for anything.

The row of a link in flight (`link_until` set) is an account row to both: it answers as
held, and it goes with a deleted owner's rows. No step completes or undoes a link: a
row left here is undone, once its deadline has passed, by the pass of
`server.knowledge.workers.worker_account_links`.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from typing import TYPE_CHECKING, Any
from uuid import UUID

from server.auth import aliases, scim
from server.core import ch as ch_module
from server.core import pg
from server.core.ch import set_query_tag
from server.erasure.app.connected_accounts import require_worker_accounts_erased
from server.knowledge.app import connected_accounts as accounts
from server.knowledge.app import sources as source_ops
from server.knowledge.app.connected_restore import offline_refusal
from server.knowledge.domain.restore import RestoreRefused
from server.knowledge.domain.sources import KnowledgeSource
from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts
from server.knowledge.store import sources as source_store

if TYPE_CHECKING:
    from server.erasure.app.replay import Restored


async def _named_accounts(ch: Any) -> dict[str, list[UUID]]:
    """The accounts the registry's worker rows other than assignments name, by org.
    Refuses when a row names no owner or no account a worker account row can match."""
    by_org: dict[str, list[UUID]] = defaultdict(list)
    unreadable = 0
    for org, connection, bad in await source_store.worker_restore_inventory(ch=ch):
        unreadable += bad
        if not bad:
            by_org[org].append(UUID(connection))
    if unreadable:
        # No rerun clears it: no account can vouch for such a row.
        raise RestoreRefused(
            f"{unreadable} source worker rows name no owner or no worker account, so "
            "nothing can verify them"
        )
    return by_org


async def _gone_accounts(ch: Any) -> dict[str, list[str]]:
    """After a ClickHouse restore: by org, the accounts the registry names that Postgres
    does not hold. The absence is Postgres's own answer, never a difference taken here."""
    gone: dict[str, list[str]] = {}
    for org, connections in (await _named_accounts(ch)).items():
        if absent := await worker_accounts.absent_accounts(org, connections):
            gone[org] = absent
    return gone


async def _deleted_owners() -> list[tuple[str, str, int | None]]:
    """After a Postgres restore: each `(org, owner)` holding a subject-keyed worker row
    whom the directory deleted and who is revoked, with the `before` of the cutoff rule.
    An owner only deactivated, and one with no revocation, is left out."""
    try:
        identities = await worker_accounts.owner_identities()
    except worker_accounts.OwnerBound:
        raise RestoreRefused(
            "more source worker owners than LOOM_KNOWLEDGE_CONNECTED_REGISTRY_SCAN_LIMIT reads"
        ) from None
    spellings = {
        (org, owner): await aliases.verified_spellings(org, owner) for org, owner in identities
    }
    deleted = await scim.deleted_subjects([s for tied in spellings.values() for s in tied])
    owners = []
    for (org, owner), tied in spellings.items():
        if deleted.intersection(tied):
            revoked, before = await accounts.worker_erasure_cutoff(tied)
            if revoked:
                owners.append((org, owner, before))
    return owners


async def _require_no_owned_row(ch: Any) -> None:
    """A cleanup with no second store: nothing says whether a row's owner was deleted."""
    if await source_store.worker_restore_inventory(ch=ch):
        how = "; run loom reconcile" if pg.enabled() else ""
        raise RestoreRefused(
            "the deployment holds source worker rows that name an owner, and this cleanup "
            f"cannot tell whether that owner was deleted{how}"
        )


async def check(restored: Restored, ch: Any) -> None:
    """Refuse a reconcile that may not run over this deployment's worker sources. Reads
    only, before anything is held."""
    if restored == "clickhouse":
        await _gone_accounts(ch)
    else:
        await _deleted_owners()


async def _remove(
    org: str,
    connections: list[str],
    *,
    apply: bool,
    ch: Any,
    say: Callable[[str], None],
) -> tuple[int, int]:
    """Remove the org's registrations bound to accounts that are gone, each namespace
    under its source lease after their copies are queued for retirement, then verify
    none is left. The registrations and the namespaces it found."""
    by_namespace: dict[str, list[KnowledgeSource]] = defaultdict(list)
    for source in await source_store.worker_account_sources(org, connections, ch=ch):
        by_namespace[source.namespace].append(source)
    if apply:
        if why := await offline_refusal(ch):
            raise RestoreRefused(why)
        for namespace, sources in sorted(by_namespace.items()):
            async with source_ops.sources_lease(org, namespace):
                for source in sources:
                    await source_ops._queue_retirement(source)
                await source_store.erase_worker_accounts(org, namespace, connections, ch=ch)
            say(f"worker sources removed: {len(sources)} in org {org}, namespace {namespace}")
        await require_worker_accounts_erased(org, connections, ch=ch)
    return sum(len(sources) for sources in by_namespace.values()), len(by_namespace)


async def restore_all(
    restored: Restored | None, *, apply: bool, ch: Any, say: Callable[[str], None]
) -> None:
    """Maintenance for the configured deployment, with every server and worker stopped:
    recent worker activity always refuses. `restored` is the store a backup replaced, or
    None for a cleanup with no second store to verify against. `say` is given each line
    of the report, which holds counts, organizations and namespaces, never an owner, a
    source name or a connection."""
    if ch is not ch_module.get_client():
        raise RestoreRefused("worker_restore_target_mismatch")
    set_query_tag("knowledge.worker_sources.restore")
    if why := await offline_refusal(ch):
        raise RestoreRefused(why)
    if restored is None:
        await _require_no_owned_row(ch)
    elif restored == "postgres":
        owners = await _deleted_owners()
        if not apply:
            say(f"worker rows of deleted owners, to delete again: {len(owners)} owners")
            return
        rows = 0
        for org, owner, before in owners:
            rows += await worker_accounts.erase_subject(org, owner, before=before)
            # The registry is a Postgres table too: the owner's worker sources came back.
            await accounts._erase_worker_sources(org, owner, before)
        say(f"worker rows of deleted owners, deleted again: {rows} of {len(owners)} owners")
    else:
        found = namespaces = 0
        for org, connections in (await _gone_accounts(ch)).items():
            sources, held = await _remove(org, connections, apply=apply, ch=ch, say=say)
            found, namespaces = found + sources, namespaces + held
        done = "removed" if apply else "to remove"
        say(
            f"worker sources whose owner's account is gone, {done}: {found} in "
            f"{namespaces} namespaces"
        )
