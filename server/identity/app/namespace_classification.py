"""Namespace classification — the narrowing axis.

`loom.namespaces.visibility` only ever widens access (`public` = every
principal of the org). `classification = 'restricted'` says the opposite:
no default applies, and a read needs BOTH a token that names the namespace
explicitly AND a live direct grant (server/auth/authz.py, `_check_restricted`).

Two inputs, restricted wins:

* the code-plane repo config (`RepoConfig.classification`, no I/O) — so the
  private repository's index is restricted even if its directory row is lost
  or reset;
* the directory row (`loom.namespaces.classification`) — so any namespace of
  any kind (a tracker mirror, a memory namespace) can be
  restricted by the operator.

**This IS an authorization input**, unlike `namespace_visibility`, and it
fails CLOSED: one statement per org, cached for `_TTL_S`; on a ClickHouse
error the last good snapshot for that org is served; with no snapshot the
lookup raises `ClassificationUnavailable`, and the authorization gate denies.
A stale snapshot can only delay a *new* restriction by `_TTL_S`; it can never
widen access on a namespace already restricted, and the config input is
never stale.

Under the Postgres authority the org's restricted or closed rows are read from the head
(`namespaces_restricted`), kept for `_TTL_S` and patched by name from the registry's
notices (`server.core.registry_snapshots`). A failed read serves the last snapshot only
for a namespace no notice named since, while no registry move of the org was heard since
that read began, and while it began under `jwt_revocation_max_stale_seconds` ago; else it
raises `ClassificationUnavailable`. A restriction is then enforced in every process
within the listener's delay while Postgres is readable, and within
`jwt_revocation_max_stale_seconds` in one that cannot read it.
"""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING, Any

from server.auth.directory import ClassificationUnavailable
from server.core import pg, pg_registry
from server.core.errors import caller_text
from server.core.logging_config import log_value
from server.core.registry_snapshots import OrgSnapshots, Snapshot
from server.settings import settings

if TYPE_CHECKING:
    from server.auth.jwt import AuthInfo

log = logging.getLogger(__name__)

RESTRICTED = "restricted"
STANDARD = "standard"
CLASSIFICATIONS = (STANDARD, RESTRICTED)

# Shorter than the visibility cache: a newly restricted namespace should be
# enforced within half a minute on every process.
_TTL_S = 30.0

# org -> (expires_at_monotonic, frozenset of restricted namespaces)
_cache: dict[str, tuple[float, frozenset[str]]] = {}
# org -> namespaces whose directory row's rule is `closed`, from the read that fills `_cache`
# and kept as long (`may_be_closed`).
_closed: dict[str, frozenset[str]] = {}


# The head's rows of each org's restricted or closed namespaces: (restricted, closed).
_RULES = ("namespace", "classification", "join_policy")
_RESTRICTED_OR_CLOSED = "org = $1 AND (classification = 'restricted' OR join_policy = 'closed')"


async def _head_rules(org: str) -> dict[str, tuple[bool, bool]]:
    rows = await pg_registry.select(_RULES, _RESTRICTED_OR_CLOSED, org)
    return {str(r["namespace"]): _rule(r) for r in rows}


async def _head_rules_of(org: str, names: list[str]) -> dict[str, tuple[bool, bool]]:
    where = f"{_RESTRICTED_OR_CLOSED} AND namespace = ANY($2::text[])"
    rows = await pg_registry.select(_RULES, where, org, names)
    return {str(r["namespace"]): _rule(r) for r in rows}


def _rule(row: dict[str, Any]) -> tuple[bool, bool]:
    return row["classification"] == RESTRICTED, row["join_policy"] == "closed"


_head: OrgSnapshots[tuple[bool, bool]] = OrgSnapshots(_head_rules, _head_rules_of, lambda: _TTL_S)


def reset() -> None:
    """Drop every entry. For tests and an operator-facing cache flush."""
    _cache.clear()
    _closed.clear()
    _head.clear()


def note_restricted(org: str, namespace: str) -> None:
    """Add `namespace` to the org's snapshot right away — called by the
    writers that classify a row so this process enforces without waiting
    out the TTL."""
    if pg.enabled():
        _head.heard(org, namespace)  # read again at its next use, before the notice lands
    hit = _cache.get(org)
    if hit is None:
        return
    _cache[org] = (hit[0], hit[1] | {namespace})


def config_classification(org: str, namespace: str) -> str:
    """Classification from the code-plane repo config, `standard` when the
    namespace is not a configured code entry. No I/O."""
    from server.code.domain.index.repos import config_entry

    cfg = config_entry(org, namespace)
    if cfg is None:
        return STANDARD
    return str(getattr(cfg, "classification", STANDARD) or STANDARD)


async def restricted_set(org: str) -> frozenset[str]:
    """Namespaces of `org` whose directory row says `restricted`. The same read notes the
    rows whose rule is `closed` (`may_be_closed`)."""
    if pg.enabled():
        return await _restricted_in_head(org, None)
    now = time.monotonic()
    hit = _cache.get(org)
    if hit is not None and hit[0] > now:
        return hit[1]

    from server.core.ch import get_client

    client = get_client()
    if getattr(client, "_client", "absent") is None:
        # A process that never connected (a unit test, an offline CLI) has no
        # directory and therefore no directory-restricted (or closed) namespaces. Only a
        # connection that FAILS is an outage; see the module docstring.
        _closed[org] = frozenset()
        return frozenset()
    try:
        rows = await client.query_all(
            """
            SELECT namespace, classification = 'restricted' AS restricted,
                   join_policy = 'closed' AS closed
            FROM loom.namespaces FINAL
            WHERE org = {org:String} AND (classification = 'restricted' OR join_policy = 'closed')
            """,
            params={"org": org},
        )
    except Exception as e:
        if hit is not None:
            log.warning(
                "namespace classification lookup failed for org %s; serving the "
                "last good snapshot (%d restricted): %s",
                log_value(org),
                len(hit[1]),
                log_value(e),
            )
            return hit[1]
        log.error(
            "namespace classification lookup failed for org %s with no snapshot: %s",
            log_value(org),
            log_value(e),
        )
        raise ClassificationUnavailable(str(e)) from e

    rows = [r for r in rows if r.get("namespace")]
    names = frozenset(str(r["namespace"]) for r in rows if r["restricted"])
    _closed[org] = frozenset(str(r["namespace"]) for r in rows if r["closed"])
    _cache[org] = (time.monotonic() + _TTL_S, names)
    return names


async def _restricted_in_head(org: str, namespace: str | None) -> frozenset[str]:
    """`restricted_set` under Postgres. `namespace` is the one name the caller asks of,
    which a failed read may answer for (the module docstring)."""
    if pg.unstorable(org):
        _closed[org] = frozenset()
        return frozenset()  # Postgres stores no row of such an org
    try:
        snapshot = await _head.snapshot(org)
    except Exception as e:
        hit = _head.kept(org)
        if hit is None or not hit.may_stand_in(
            org, namespace, settings.jwt_revocation_max_stale_seconds
        ):
            log.error(
                "namespace classification lookup failed for org %s and no snapshot may "
                "stand in: %s",
                log_value(org),
                log_value(e),
            )
            raise ClassificationUnavailable(caller_text(e)) from e
        log.warning(
            "namespace classification lookup failed for org %s; serving the last good snapshot: %s",
            log_value(org),
            log_value(e),
        )
        snapshot = hit
    return _served(org, snapshot)


def _served(org: str, snapshot: Snapshot[tuple[bool, bool]]) -> frozenset[str]:
    """The restricted names of `snapshot`, kept for the readers that do no I/O."""
    names = frozenset(ns for ns, (restricted, _) in snapshot.rows.items() if restricted)
    _closed[org] = frozenset(ns for ns, (_, closed) in snapshot.rows.items() if closed)
    _cache[org] = (snapshot.expires, names)
    return names


def may_be_closed(org: str, namespace: str) -> bool:
    """Whether (org, namespace)'s directory row may say `closed`: the org's snapshot
    (`restricted_set`, stale or not) lists it, or there is none, so the rule is unknown.
    No I/O. For a refusal's join hint, which on a closed repository would tell a caller
    with no grant or request there that the name exists, where `namespace.join` and
    `code.repos` answer it as absent."""
    closed = _closed.get(org)
    return closed is None or namespace in closed


def is_restricted_cached(org: str, namespace: str) -> bool:
    """Synchronous, no I/O: the config input plus the org's cached snapshot
    (stale or not). For the writers that run AFTER the authorization gate in
    the same request — the trace row, the argument projection, the repo
    listing — the gate has already populated the snapshot, so this answers
    what the gate answered. With no snapshot it says False: those writers
    only reduce what is recorded and never widen a read."""
    if config_classification(org, namespace) == RESTRICTED:
        return True
    hit = _cache.get(org)
    return hit is not None and namespace in hit[1]


async def is_restricted(org: str, namespace: str) -> bool:
    """True when either input classifies (org, namespace) as restricted.
    Raises `ClassificationUnavailable` when the directory cannot be read
    and no snapshot exists — the caller denies."""
    if config_classification(org, namespace) == RESTRICTED:
        return True
    if pg.enabled():
        return namespace in await _restricted_in_head(org, namespace)
    return namespace in await restricted_set(org)


async def may_administer(
    info: AuthInfo, org: str, namespace: str, *, row: dict[str, Any] | None
) -> bool:
    """Whether `info` may make or unmake admins of a namespace (claim release,
    adoption): for a restricted one, only as the restricted gate admits it at
    admin. `row`, the directory row the caller read, restricts too, since it may
    be newer than the classification snapshot. An unreadable classification
    refuses. These routes take no delegated token (no org role is delegated)."""
    from server.auth.authz import Role, restricted_allows

    try:
        restricted = await is_restricted(org, namespace)
    except ClassificationUnavailable:
        return False
    if not restricted:
        if row is None or row.get("classification") != RESTRICTED:
            return True
        note_restricted(org, namespace)  # the row is newer: the audit row reads the snapshot
    return await restricted_allows(info, Role.ADMIN, org, namespace)


__all__ = [
    "CLASSIFICATIONS",
    "RESTRICTED",
    "STANDARD",
    "config_classification",
    "is_restricted",
    "is_restricted_cached",
    "may_administer",
    "may_be_closed",
    "note_restricted",
    "reset",
    "restricted_set",
]
