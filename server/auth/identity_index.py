"""A cell's side of the router's email-to-org index (server/router/identity.py,
docs/architecture/cells.md, "Platform sign-in"): the posts that keep its rows following each
account's contact email, its active flag and its link state, and each grant stored under an
email; the reads the shared host's platform sign-in makes; and its orgs' verified mail
domains.

Only a cell with a router writes the index (`on`); elsewhere nothing here posts or reads.
Every address is posted and compared as the router keys it (`hashing.index_email`).

Under `oidc_jit_org_mode=personal` an account writer posts `add` before its account write,
within CLAIM_TTL_S of it (`bounded`), so a failure between them leaves at most a row with
no account, which only misroutes a sign-in to an org that refuses it, never an account
with no row; a failed `add` fails its write (503). Under `fixed` nothing reads the index
for sign-in, so every post is best effort and runs on its own: the write never waits for
the router. A best-effort post (every post under `fixed`; a `remove` and a grant writer's
post, which follow a write already stored, under `personal` too) that fails is logged at
most once a minute, counted on `loom.identity_index.posts_skipped` and left to the daily
reconcile.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, NamedTuple

from server.core import cell_router, mail_domains, pg_mirrors, shielded
from server.core.hashing import index_email
from server.settings import settings

if TYPE_CHECKING:
    import httpx

log = logging.getLogger(__name__)

_skip_logged_at = -60.0


def on() -> bool:
    """Whether this process keeps the index: a cell with its router configured."""
    return bool(settings.cell) and not cell_router.unset()


def personal() -> bool:
    return settings.oidc_jit_org_mode == "personal"


async def _ask(
    what: str,
    path: str,
    body: dict[str, Any],
    org: str = "-",
    client: httpx.AsyncClient | None = None,
) -> dict[str, Any]:
    """The router's answer to identity route `path`; the caller's error otherwise, which
    the caller logs (`_skipped`, or its own line)."""
    from server.auth import tenancy

    path = f"/cells/v1/cells/{settings.cell}/identity/{path}"
    return await tenancy.ask_router(org, what, "POST", path, json=body, client=client, quiet=True)


def _skipped(what: str, e: Exception) -> None:
    from server.observability import metrics

    global _skip_logged_at
    metrics.record_identity_index_skip()
    if time.monotonic() - _skip_logged_at > 60:
        _skip_logged_at = time.monotonic()
        log.warning("identity index: %s not posted, left to the reconcile: %s", what, e)


async def _post(what: str, path: str, body: dict[str, Any], org: str) -> None:
    try:
        await _ask(what, path, body, org)
    except Exception as e:  # noqa: BLE001 — a best-effort post never fails its writer
        _skipped(what, e)


async def _best_effort(what: str, path: str, body: dict[str, Any], org: str) -> None:
    """Post, a failure skipped. Under `fixed` the post runs on its own, held to its end
    (`shielded.held`), so the write it follows never waits for the router."""
    if personal():
        await _post(what, path, body, org)
    else:
        shielded.held(_post(what, path, body, org), name="identity_index.post")


@asynccontextmanager
async def bounded() -> AsyncIterator[None]:
    """The bound an account writer runs its `add` and its account write within under
    `personal`: CLAIM_TTL_S for the whole block and its share for each ClickHouse
    statement, as an email claim bounds them, so a write that has not landed by then fails
    as a write does. The reconcile's grace (`identity.RECONCILE_GRACE_S`) is ten times it.
    Under `fixed`, whose posts the write never waits for, and off the index, no bound is
    added."""
    if not on() or not personal():
        yield
        return
    from server.auth.self_signup import CLAIM_TTL_S
    from server.core import leases
    from server.core.ch import statement_timeout

    async with asyncio.timeout(CLAIM_TTL_S):
        with statement_timeout(leases.statement_bound(CLAIM_TTL_S)):
            yield


async def account_added(email: str, org: str, *, role: str, verified: bool) -> None:
    """Before an account write that names `email` in `org`: its row, with `role` (`owner`
    for the org's first owner, else `member`) and `verified` (an SSO account, or a
    password account linked to the email). Under `personal` a failure raises, so the write
    is not made."""
    if not on() or not email:
        return
    row = {"email": index_email(email), "org": org, "role": role, "verified": verified}
    body = {"rows": [row]}
    if personal():
        await _ask("index add", "add", body, org)
    else:
        await _best_effort("index add", "add", body, org)


async def invited(email: str, org: str) -> None:
    """After a grant stored under `email`, which no account of `org` holds: its invited row
    (best effort; an add never lowers an account's row)."""
    if on():
        row = {"email": index_email(email), "org": org, "role": "invited", "verified": False}
        await _best_effort("index add", "add", {"rows": [row]}, org)


async def removed(email: str, org: str) -> None:
    """`email`'s row of `org` (best effort; the reconcile deletes what this misses)."""
    if on() and email:
        body = {"email": index_email(email), "org": org}
        await _best_effort("index remove", "remove", body, org)


async def named(org: str, email: str) -> bool:
    """Whether an active account of `org` names `email`, as the router keys an address
    (`hashing.index_email`), read past every write that landed."""
    from server.core.ch import get_client, own_write_reads

    with own_write_reads():
        with pg_mirrors.reading(pg_mirrors.orgs([org])):
            row = await get_client().query_one(
                "SELECT 1 AS x FROM loom.namespaces FINAL WHERE org = {org:String} "
                "AND lowerUTF8(trimBoth(normalizeUTF8NFKC(contact_email))) = {email:String} "
                "AND active = 1 LIMIT 1",
                params={"org": org, "email": index_email(email)},
            )
    return row is not None


async def holds_registry_rows(org: str) -> bool:
    """Whether `org`'s loom.namespaces holds any row, active or not. A release and a delete
    keep an account's row, so an org with one is past its first account even with none
    active."""
    from server.core.ch import get_client

    # Any version of a row will do, so no FINAL.
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        row = await get_client().query_one(
            "SELECT 1 AS x FROM loom.namespaces WHERE org = {org:String} LIMIT 1",
            params={"org": org},
        )
    return row is not None


async def account_gone(email: str, org: str) -> None:
    """After an account write that took `email` off an active account of `org` (a release,
    a delete, a relink): its row goes unless another active account still names it."""
    if not on() or not email:
        return
    try:
        still = await named(org, email)
    except Exception as e:  # noqa: BLE001 — the account write stands; the reconcile repairs
        _skipped("index remove", e)
        return
    if not still:
        await removed(email, org)


async def account_reactivated(row: dict[str, Any], org: str) -> None:
    """Before a write that puts account `row` of `org` back to active (a register, a
    restore): its member row, verified when the account has no password or is linked to
    its email in loom.sso_links."""
    email = str(row.get("contact_email") or "")
    if not on() or not email:
        return
    verified = not row.get("password_hash")
    if not verified:
        from server.auth.sso_links import linked

        verified = (org, str(row.get("namespace") or "")) in await linked(email)
    await account_added(email, org, role="member", verified=verified)


async def unlinked(email: str, org: str) -> None:
    """After an unlink in `org`: the row goes, and comes back unverified while an active
    account still names the email (an add never lowers)."""
    if not on():
        return
    await removed(email, org)
    try:
        still = await named(org, email)
    except Exception as e:  # noqa: BLE001 — the unlink stands; the reconcile repairs
        _skipped("index add", e)
        return
    if still:
        row = {"email": index_email(email), "org": org, "role": "member", "verified": False}
        await _best_effort("index add", "add", {"rows": [row]}, org)


class Reach(NamedTuple):
    """What the router's index answers for an email."""

    orgs: list[dict[str, Any]]  # the active orgs it reaches, verified rows first
    domain: dict[str, Any] | None  # the active org that verified its domain


async def lookup(email: str) -> Reach:
    """The active orgs `email` reaches, and the org of its verified domain, from the router
    (the first cell's read; a later cell's of its own orgs)."""
    answer = await _ask("index lookup", "lookup", {"email": email})
    return Reach(list(answer.get("orgs") or []), answer.get("domain") or None)


async def personal_org(email: str) -> dict[str, Any]:
    """`email`'s personal org's directory row, made on first ask."""
    return await _ask("personal org", "personal_org", {"email": email})


async def admissions(email: str, org: str) -> list[str]:
    """What the router knows admits `email` to `org`: `owner` (the owner row of a personal
    org) and `domain` (the org verified the email's domain)."""
    answer = await _ask("index check", "check", {"email": email, "org": org}, org)
    return [str(a) for a in answer.get("admissions") or []]


def joins_by_domain(email: str, hd: str) -> bool:
    """Whether a first sign-in of `email` through the deployment's IdP may join the org
    that verified its domain (`oidc_domain_authority`): under `hd` only when `hd`, the
    verified ID token's claim, is that domain, since an IdP verifies addresses it does not
    administer too; under `issuer` always; under `off` never. Never at a public mail
    domain."""
    domain = mail_domains.of_email(email)
    if not domain or mail_domains.public(domain):
        return False
    authority = settings.oidc_domain_authority
    return authority == "issuer" or (authority == "hd" and mail_domains.normalized(hd) == domain)


async def domain_claim(org: str, domain: str) -> str:
    """Record that `org` verified `domain` (`DomainClaimedError` when another org holds
    it). When it was verified."""
    answer = await _ask("domain claim", "domain_claim", {"org": org, "domain": domain}, org)
    return str(answer["verified_at"])


async def domains(org: str) -> list[dict[str, Any]]:
    """The domains `org` verified, by name, each with when."""
    answer = await _ask("domain list", "domains", {"org": org}, org)
    return list(answer["domains"])


async def domain_release(org: str, domain: str) -> bool:
    """Release `org`'s claim of `domain`; whether it held one."""
    answer = await _ask("domain release", "domain_release", {"org": org, "domain": domain}, org)
    return bool(answer["released"])


# A reconcile's calls, through the one client its pass keeps (`tenancy.router_client`).


async def add_page(
    rows: list[dict[str, Any]], t0: str, org: str, client: httpx.AsyncClient | None = None
) -> None:
    """A reconcile page: `rows` written as sent where last seen before `t0`."""
    await _ask("index reconcile", "add", {"rows": rows, "t0": t0}, org, client)


async def reconcile_begin(org: str, client: httpx.AsyncClient | None = None) -> str:
    answer = await _ask("index reconcile", "reconcile_begin", {"org": org}, org, client)
    return str(answer["t0"])


async def reconcile_finish(
    org: str, t0: str, *, keep_owner: bool, client: httpx.AsyncClient | None = None
) -> int:
    body = {"org": org, "t0": t0, "keep_owner": keep_owner}
    return int((await _ask("index reconcile", "reconcile_finish", body, org, client))["removed"])
