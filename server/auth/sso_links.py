"""Password accounts carried over to single sign-on.

Self-signup never verifies the email it is given, so an SSO sign-in does not
reach a password account on an email match alone: whoever typed the address
first would own the real person's sign-in. It does once the account is linked
here, by its owner proving the password once from an SSO sign-in, or by an
operator vouching for the domain (`loom sso adopt`). The account keeps its
subject, grants and namespaces; no new one is made.

An org's own sign-in connection (`server.auth.org_connections`) reaches only its org's
accounts: its reads here name the org. Its links carry its issuer, and the accounts it
made carry `ORG_SSO_TAG`. Under the Postgres authority the deployment's own IdP reads
past those links and accounts, and past every row of an org with a serving connection
(`env_scope`), so what an org's IdP wrote never captures nor blocks another org's
sign-in. ClickHouse alone has no connections, and its reads are unchanged.
"""

from __future__ import annotations

import re
from contextlib import AsyncExitStack
from datetime import UTC, datetime
from typing import Any, NamedTuple

from server.auth import aliases
from server.core import grant_cache, pg_mirrors, pg_registry
from server.core.ch import get_client
from server.core.versions import next_version

TABLE = "loom.sso_links"
# Marks an account an org's sign-in connection made (beside `jit.JIT_TAG`).
ORG_SSO_TAG = "org-sso"


class Scope(NamedTuple):
    """What one sign-in's reads of accounts and links add to their WHERE, and the params."""

    rows: str
    links: str
    params: dict[str, Any]


async def scope(org: str, *, platform_org: str = "") -> Scope:
    """A connection of `org` reads `org`'s accounts and links alone; with `org` '' the
    deployment's own IdP reads its view (`env_scope`), within `platform_org` alone when a
    sign-in under `oidc_jit_org_mode=personal` names the org it signs in to."""
    if org:
        return Scope(" AND org = {org:String}", " AND org = {org:String}", {"org": org})
    seen = await env_scope()
    if not platform_org:
        return seen
    within = " AND org = {platform_org:String}"
    return Scope(
        seen.rows + within, seen.links + within, {**seen.params, "platform_org": platform_org}
    )


async def env_scope() -> Scope:
    """The deployment's own IdP's view under the Postgres authority: no account an org's
    connection made, no link one made (an issuer neither '' nor its own), and no row of an
    org with a serving connection. Nothing left out with ClickHouse alone."""
    from server.auth import org_connections
    from server.core import pg
    from server.settings import settings

    if not pg.enabled():
        return Scope("", "", {})
    own = settings.oidc_issuer.rstrip("/")
    return Scope(
        " AND NOT has(tags, {org_sso_tag:String}) AND org NOT IN {closed_orgs:Array(String)}",
        " AND issuer IN {env_issuers:Array(String)}",
        {
            "org_sso_tag": ORG_SSO_TAG,
            "closed_orgs": sorted(await org_connections.closed_orgs()),
            "env_issuers": ["", own, f"{own}/"],
        },
    )


# The registry columns these reads and `env_scope`'s predicate name. Each read decides
# with every org's accounts, so under the Postgres authority an org that owes the mirror a
# row is read from the head instead (`pg_registry.patching`), until sso_links moves too.
_ACCOUNT_COLUMNS = (
    "org",
    "namespace",
    "owner_email",
    "contact_email",
    "created_at",
    "password_hash",
    "active",
    "tags",
)

# Active password accounts naming an email and not linked to it.
_UNLINKED = f"""
    SELECT org, namespace, owner_email, contact_email, created_at, password_hash
    FROM {{source}}
    WHERE active = 1 AND password_hash != '' AND {{where}}{{rows}}
      AND (contact_email, org, namespace) NOT IN (
          SELECT email, org, namespace FROM {TABLE} FINAL WHERE linked = 1{{links}}
      )
    ORDER BY contact_email, org, namespace
"""


async def unlinked_accounts(
    email: str, *, org: str = "", platform_org: str = ""
) -> list[dict[str, Any]]:
    """The password accounts naming `email` that SSO does not reach yet: in `org` for its
    connection, else in the deployment IdP's view (`env_scope`), in `platform_org` alone
    when one is named."""
    email = email.strip().lower()
    if not email:  # accounts with no email are nobody's to link
        return []
    seen = await scope(org, platform_org=platform_org)
    unlinked = "contact_email = $2 AND active AND password_hash <> ''"
    with pg_registry.patching(_ACCOUNT_COLUMNS, unlinked, email) as patch:
        params = {"email": email, **seen.params}
        source = await patch.source(params)
        return await get_client().query_all(
            _UNLINKED.format(
                source=source,
                where="contact_email = {email:String}",
                rows=seen.rows,
                links=seen.links,
            ),
            params=params,
        )


async def unlinked_in_domain(domain: str, org: str = "") -> list[dict[str, Any]]:
    """Every password account at `domain` (in `org`, if given) no link reaches, for an
    operator's `loom sso adopt`."""
    where = "endsWith(contact_email, {suffix:String})"
    if org:
        where += " AND org = {org:String}"
    suffix = "@" + domain.strip().lower().lstrip("@")
    at_domain = "active AND password_hash <> '' AND right(contact_email, char_length($2)) = $2"
    with pg_registry.patching(_ACCOUNT_COLUMNS, at_domain, suffix) as patch:
        params: dict[str, Any] = {"suffix": suffix, "org": org}
        source = await patch.source(params)
        return await get_client().query_all(
            _UNLINKED.format(source=source, where=where, rows="", links=""), params=params
        )


async def reached_by_sso(emails: list[str]) -> set[str]:
    """Which of `emails` a sign-in through the deployment's own IdP already reaches: an
    SSO account, or a link, in its view (`env_scope`)."""
    if not emails:
        return set()
    seen = await env_scope()
    reached = "active AND password_hash = '' AND contact_email = ANY($2::text[])"
    with pg_registry.patching(_ACCOUNT_COLUMNS, reached, emails) as patch:
        params = {"emails": emails, **seen.params}
        source = await patch.source(params)
        rows = await get_client().query_all(
            f"""
            SELECT contact_email AS email FROM {source}
            WHERE active = 1 AND password_hash = '' AND contact_email IN {{emails:Array(String)}}
                  {seen.rows}
            UNION DISTINCT
            SELECT email FROM {TABLE} FINAL
            WHERE linked = 1 AND email IN {{emails:Array(String)}}{seen.links}
            """,
            params=params,
        )
    return {r["email"] for r in rows}


async def link(
    email: str, accounts: list[tuple[str, str]], linked_by: str, *, issuer: str = ""
) -> None:
    """Let an SSO sign-in with `email` reach each (org, namespace), and the grants
    stored under `email` admit it (the email is verified). `issuer`: the org connection's
    whose sign-in made the link; '' for the deployment's own IdP or an operator. Each org's
    verified row of the router's email-to-org index is posted first."""
    from server.auth import identity_index

    async with identity_index.bounded():
        for org in sorted({org for org, _ in accounts}):
            await identity_index.account_added(email, org, role="member", verified=True)
        await _write(email, accounts, linked_by, linked=1, issuer=issuer)


async def link_live(
    email: str, accounts: list[tuple[str, str]], linked_by: str, *, issuer: str = ""
) -> list[tuple[str, str]]:
    """`link` the accounts still active and naming `email`, each held as a
    release holds it: one released since it was found keeps no link for the
    next holder of its name. Returns those linked."""
    from server.auth.grant_claims import account_change

    async with AsyncExitStack() as held:
        for org, namespace in sorted(set(accounts)):
            await held.enter_async_context(account_change(org, namespace))
        with pg_mirrors.reading(pg_mirrors.orgs({org for org, _ in accounts})):
            rows = await get_client().query_all(
                "SELECT org, namespace FROM loom.namespaces FINAL WHERE active = 1 "
                "AND contact_email = {email:String} "
                "AND (org, namespace) IN {accounts:Array(Tuple(String, String))}",
                params={"email": email.strip().lower(), "accounts": accounts},
            )
        found = {(r["org"], r["namespace"]) for r in rows}
        live = [a for a in accounts if a in found]
        await link(email, live, linked_by, issuer=issuer)
    return live


def hosted_domain(claim: object) -> str:
    """A signed DNS domain, normalized for exact permission matching."""
    if not isinstance(claim, str) or not claim or len(claim) > 253:
        return ""
    domain = claim.lower()
    labels = domain.split(".")
    if any(not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label) for label in labels):
        return ""
    return domain


async def attest_domain(email: str, org: str, owner: str, claims: dict[str, Any]) -> None:
    """Record verified sign-in evidence only while the same passwordless owner holds it."""
    from server.auth.grant_claims import account_change
    from server.core.ch import own_write_reads

    ch = get_client()
    where = (
        "org = {org:String} AND owner_email = {owner:String} "
        "AND contact_email = {email:String} AND active = 1 AND password_hash = ''"
    )
    params = {"org": org, "owner": owner, "email": email.strip().lower()}
    query = "SELECT namespace FROM loom.namespaces FINAL WHERE " + where
    with own_write_reads(), pg_mirrors.reading(pg_mirrors.orgs([org])):
        candidates = await ch.query_all(query, params=params)
        if not candidates:
            return
        names = sorted({r["namespace"] for r in candidates})
        async with AsyncExitStack() as held:
            for namespace in names:
                await held.enter_async_context(account_change(org, namespace))
            rows = await ch.query_all(
                query + " AND namespace IN {names:Array(String)}",
                params={**params, "names": names},
            )
            if not rows:
                return
            issuer = claims.get("iss")
            await _write(
                email,
                [(org, r["namespace"]) for r in rows],
                owner,
                linked=1,
                hosted_domain=hosted_domain(claims.get("hd")),
                issuer=issuer if isinstance(issuer, str) else "",
                ch=ch,
            )


async def linked(email: str) -> list[tuple[str, str]]:
    """The (org, namespace) accounts linked to `email`."""
    rows = await get_client().query_all(
        f"SELECT org, namespace FROM {TABLE} FINAL WHERE email = {{email:String}} AND linked = 1",
        params={"email": email.strip().lower()},
    )
    return [(r["org"], r["namespace"]) for r in rows]


async def forget_account(org: str, namespace: str, by: str, *, ch: Any = None) -> None:
    """Drop every link to (org, namespace): it was released, and a next holder
    of the name is not the person who linked it."""
    ch = ch or get_client()
    rows = await ch.query_all(
        f"SELECT email FROM {TABLE} FINAL WHERE org = {{org:String}} "
        "AND namespace = {ns:String} AND linked = 1",
        params={"org": org, "ns": namespace},
    )
    for r in rows:
        await _write(r["email"], [(org, namespace)], by, linked=0, ch=ch)


async def reaching(email: str, *, org: str = "", platform_org: str = "") -> list[tuple[str, str]]:
    """The active accounts SSO reaches: passwordless or linked, still naming the email; in
    `org` for its connection, else in the deployment IdP's view (`env_scope`), in
    `platform_org` alone when one is named."""
    seen = await scope(org, platform_org=platform_org)
    email = email.strip().lower()
    with pg_registry.patching(_ACCOUNT_COLUMNS, "contact_email = $2 AND active", email) as patch:
        params = {"email": email, **seen.params}
        source = await patch.source(params)
        rows = await get_client().query_all(
            f"""
            SELECT org, namespace FROM {source}
            WHERE contact_email = {{email:String}} AND active = 1{seen.rows}
              AND (password_hash = '' OR (org, namespace) IN (
                  SELECT org, namespace FROM {TABLE} FINAL
                  WHERE email = {{email:String}} AND linked = 1{seen.links}
              ))
            """,
            params=params,
        )
    return [(r["org"], r["namespace"]) for r in rows]


async def unlink(email: str, accounts: list[tuple[str, str]], linked_by: str) -> None:
    """Stop SSO sign-ins with `email` reaching `accounts`, and the grants stored
    under `email` admitting them. Each org's row of the router's email-to-org index is
    lowered to unverified after."""
    from server.auth import identity_index

    await _write(email, accounts, linked_by, linked=0)
    for org in sorted({org for org, _ in accounts}):
        await identity_index.unlinked(email.strip().lower(), org)


async def _write(
    email: str,
    accounts: list[tuple[str, str]],
    by: str,
    *,
    linked: int,
    ch: Any = None,
    hosted_domain: str = "",
    issuer: str = "",
) -> None:
    """Write the link rows through `ch`; the grant watermark goes through the
    default client (`grant_cache.changed`), as every grant write's does."""
    from server.auth.authz import identity_write

    if not accounts:
        return
    ch = ch or get_client()
    # Past the email's newest link row, whichever replica's clock wrote it: under
    # FINAL a later unlink with a lower version would be lost.
    version = await next_version(ch, TABLE, {"email": email.strip().lower()})
    now = datetime.now(UTC)
    # A link verifies the account's email, which ties it to the owner's grants
    # (`server.auth.aliases`): an unlink must not leave a cached tie admitting,
    # even when its reply is lost after the row landed.
    orgs = sorted({org for org, _ in accounts})
    async with AsyncExitStack() as announced:
        for org in orgs:
            await announced.enter_async_context(grant_cache.announced(org))
        try:
            with identity_write(*orgs):
                await ch.insert(
                    TABLE,
                    [
                        {
                            "email": email.strip().lower(),
                            "org": org,
                            "namespace": namespace,
                            "linked": linked,
                            "hosted_domain": hosted_domain,
                            "issuer": issuer,
                            "linked_by": by,
                            "linked_at": now,
                            "version": version,
                        }
                        for org, namespace in accounts
                    ],
                )
        finally:
            for org in orgs:
                aliases.invalidate_org(org)
