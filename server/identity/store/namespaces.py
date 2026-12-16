"""Repository for loom.namespaces, the namespace directory.

ReplacingMergeTree(updated_at) keyed on (org, namespace): a writer that re-inserts a row
must carry every column forward, so the rewrite paths read the whole row here first.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from server.core import pg_mirrors
from server.core.ch import own_write_reads
from server.core.grant_sql import VERIFIED_EMAIL_SQL
from server.core.repo_base import _CHClient, _default_client

# The namespace switches a capture reads: nullable Bool columns, NULL when never set.
SwitchColumn = Literal["user_corrections", "link_suggestions"]


async def fetch_row(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    """The directory row of (org, namespace), every column, active or soft-deleted; None when
    the name was never registered."""
    ch = ch or _default_client()
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        row = await ch.query_one(
            """
            SELECT * FROM loom.namespaces FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
            LIMIT 1
            """,
            params={"org": org, "ns": namespace},
        )
    return dict(row) if row else None


async def classifications(
    org: str, namespaces: list[str], *, ch: _CHClient | None = None
) -> dict[str, str]:
    """The classification of each of `namespaces` that has a directory row."""
    ch = ch or _default_client()
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        rows = await ch.query_all(
            """
            SELECT namespace, toString(classification) AS classification
            FROM loom.namespaces FINAL
            WHERE org = {org:String} AND namespace IN {ns:Array(String)}
            LIMIT {n:UInt32}
            """,
            params={"org": org, "ns": list(namespaces), "n": len(namespaces)},
        )
    return {str(r["namespace"]): str(r["classification"]) for r in rows}


async def unclaimed_rows(
    namespace: str, unclaimed_sql: str, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """(org, namespace, password_hash) of the active accounts named `namespace`
    that `unclaimed_sql` (`claim_codes.UNCLAIMED_SQL`, constants only) matches,
    in every org."""
    ch = ch or _default_client()
    return await ch.query_all(
        """
        SELECT org, namespace, password_hash FROM loom.namespaces FINAL
        WHERE namespace = {ns:String} AND active = 1 AND {unclaimed}
        ORDER BY org
        """.replace("{unclaimed}", unclaimed_sql),
        params={"ns": namespace},
    )


def claimed_row(
    row: dict[str, Any], password_hash: str, tag: str, description: str, now: datetime
) -> dict[str, Any]:
    """`row` as a claim leaves it, every other column carried forward: the
    claimer's password, the claim's tag, and `description` in place of the
    sign-up's default."""
    return {
        **row,
        "password_hash": password_hash,
        "tags": [*row["tags"], tag],
        "description": description,
        "updated_at": max(now, row["updated_at"]),
    }


async def is_active(org: str, namespace: str, *, ch: _CHClient | None = None) -> bool:
    """Is (org, namespace) a registered, active namespace? A soft-deleted one is not."""
    ch = ch or _default_client()
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        row = await ch.query_one(
            """
            SELECT 1 AS one FROM loom.namespaces FINAL
            WHERE org = {org:String} AND namespace = {ns:String} AND active
            LIMIT 1
            """,
            params={"org": org, "ns": namespace},
        )
    return row is not None


async def active_kind(org: str, namespace: str, *, ch: _CHClient | None = None) -> str | None:
    """The kind of (org, namespace) when it is registered and active (`memory` for a row
    whose kind is empty); None otherwise. Read past a namespace another replica just registered."""
    with own_write_reads():
        with pg_mirrors.reading(pg_mirrors.orgs([org])):
            row = await (ch or _default_client()).query_one(
                """
                SELECT kind FROM loom.namespaces FINAL
                WHERE org = {org:String} AND namespace = {ns:String} AND active
                LIMIT 1
                """,
                params={"org": org, "ns": namespace},
            )
    return None if row is None else str(row["kind"] or "memory")


async def account_handle(org: str, subject: str, *, ch: _CHClient | None = None) -> str | None:
    """The owner, as stored, of an active row of `org` owned under `subject` in any case
    (an account's own row, or a namespace registered for that owner); None when none is.
    Read past a row another replica just made."""
    with own_write_reads():
        with pg_mirrors.reading(pg_mirrors.orgs([org])):
            row = await (ch or _default_client()).query_one(
                """
                SELECT owner_email FROM loom.namespaces FINAL
                WHERE org = {org:String} AND active AND lower(owner_email) = lower({sub:String})
                ORDER BY owner_email
                LIMIT 1
                """,
                params={"org": org, "sub": subject},
            )
    return None if row is None else str(row["owner_email"])


async def holds_login_email(org: str, email: str, *, ch: _CHClient | None = None) -> bool:
    """Whether a password account of `org` signs in with `email` (its `contact_email`, one
    per account in the org), in any case. Read past an account another replica just made."""
    with own_write_reads():
        with pg_mirrors.reading(pg_mirrors.orgs([org])):
            row = await (ch or _default_client()).query_one(
                """
                SELECT 1 AS held FROM loom.namespaces FINAL
                WHERE org = {org:String} AND active AND password_hash != ''
                  AND lower(contact_email) = lower({email:String})
                LIMIT 1
                """,
                params={"org": org, "email": email},
            )
    return row is not None


async def login_emails(org: str, subjects: list[str], *, ch: _CHClient | None = None) -> list[str]:
    """The email of each active account of `org` one of `subjects` names, in any case: by
    its handle, or by its email where that is verified (a grant written under the address
    before the person signed in). Only an account's row holds an email
    (`self_signup.provision_account`), so an agent is left out; and an unverified email
    names nobody, so a sign-up that typed another person's address gets none of their mail.
    One email per address, in address order."""
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        rows = await (ch or _default_client()).query_all(
            """
            SELECT any(contact_email) AS email FROM loom.namespaces FINAL
            WHERE org = {org:String} AND active AND contact_email != ''
              AND (lower(owner_email) IN {subs:Array(String)}
                   OR (lower(contact_email) IN {subs:Array(String)} AND {verified}))
            GROUP BY lower(contact_email)
            ORDER BY lower(contact_email)
            """.replace("{verified}", VERIFIED_EMAIL_SQL),
            params={"org": org, "subs": [s.lower() for s in subjects]},
        )
    return [str(r["email"]) for r in rows]


async def labels(
    org: str, namespaces: list[str], *, ch: _CHClient | None = None
) -> dict[str, dict[str, str]]:
    """The directory title and description of each of `namespaces` that has either."""
    if not namespaces:
        return {}
    ch = ch or _default_client()
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        rows = await ch.query_all(
            """
            SELECT namespace, title, description FROM loom.namespaces FINAL
            WHERE org = {org:String} AND namespace IN {ns:Array(String)}
              AND (title != '' OR description != '')
            LIMIT {n:UInt32}
            """,
            params={"org": org, "ns": namespaces, "n": len(namespaces)},
        )
    return {
        str(r["namespace"]): {"title": str(r["title"]), "description": str(r["description"])}
        for r in rows
    }


async def logging_ever_set(org: str, namespace: str, *, ch: _CHClient | None = None) -> bool:
    """Whether anybody ever set the namespace's Record conversations switch, by its audit
    rows: a `conversation.set_logging`, or a `namespace.register` that sent
    `conversation_logging_enabled` as true or false (a settings save that left it alone
    sends null). Every build audits both ops, so a turn-off made before the switch's
    change time was stored, or served by the previous build, still counts."""
    row = await (ch or _default_client()).query_one(
        """
        SELECT 1 AS set FROM loom.audit_log
        WHERE org = {org:String} AND namespace = {ns:String}
          AND (event_type = 'conversation.set_logging'
               OR (event_type = 'namespace.register'
                   AND JSONExtractRaw(subject, 'conversation_logging_enabled')
                       IN ('true', 'false')))
        LIMIT 1
        """,
        params={"org": org, "ns": namespace},
    )
    return row is not None


async def switch(
    org: str, namespace: str, column: SwitchColumn, *, ch: _CHClient | None = None
) -> bool | None:
    """The namespace's `column` switch: None when it was never set or the name is not
    registered."""
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        row = await (ch or _default_client()).query_one(
            f"""
            SELECT {column} FROM loom.namespaces FINAL
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
            LIMIT 1
            """,
            params={"org": org, "ns": namespace},
        )
    value = row.get(column) if row else None
    return None if value is None else bool(value)
