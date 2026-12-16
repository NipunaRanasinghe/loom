"""OAuth state's statements under the Postgres authority (`server.auth.oauth_store`):
`loom.oauth_state` holds a row per (org, record_type, id), written in place. A registered
client and an owed session revocation belong to no org (org ''); a refresh grant is under
its session's org, keyed by its token's hash and read by that hash alone. A client a sign-in
never used expires a day after its registration (`oauth_unused_client_seconds`); the first
code issued for it marks it used (expires_at 0), kept 90 days after its registration. The
retention sweeps, the copy of ClickHouse's rows at the upgrade's boot, the sessions
`loom cell scim` reads and the grants `loom secrets reseal` waits for are here too. Expiries are
epoch seconds on the Postgres clock."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from server.core import pg, pg_copy
from server.core.errors import ValidationError

log = logging.getLogger(__name__)

# Now on the Postgres clock as whole epoch seconds, the type of `expires_at`. The statement's
# time, not clock_timestamp(): stable within the statement and a bigint, so a bound on
# `expires_at` is read as a range of its index, not a filter over every row of it.
NOW_S = "floor(extract(epoch FROM statement_timestamp()))::bigint"
_CLIENT = "org = '' AND record_type = 'client' AND id = $1"
_GRANT_COLUMNS = (
    "client_id",
    "subject",
    "namespaces",
    "roles",
    "expires_at",
    "family",
    "generation",
    "upstream_refresh",
    "verified_email",
    "connection_id",
    "connection_issuer",
)
# Every column the copy writes.
_COPY_COLUMNS = (
    "org",
    "record_type",
    "id",
    "client_id",
    "redirect_uris",
    "client_name",
    "subject",
    "namespaces",
    "roles",
    "created_at",
    "expires_at",
    "family",
    "generation",
    "upstream_refresh",
    "verified_email",
    "connection_id",
    "connection_issuer",
)
# A client used by a sign-in is kept this long after its registration, as ClickHouse's TTL
# keeps every row.
_USED_CLIENT_DAYS = 90


def _refuse_unstorable(values: Any, what: str) -> None:
    if pg.unstorable(values):
        raise ValidationError(f"the {what} holds a NUL character or a lone surrogate")


async def save_client(client_id: str, redirect_uris: list[str], name: str, unused_s: int) -> None:
    """A newly registered client, kept `unused_s` unless a sign-in uses it."""
    _refuse_unstorable([client_id, redirect_uris, name], "client registration")
    await pg.execute(
        "INSERT INTO loom.oauth_state (org, record_type, id, redirect_uris, client_name, "
        f"expires_at) VALUES ('', 'client', $1, $2::text[], $3, {NOW_S} + $4)",
        client_id,
        list(redirect_uris),
        name,
        int(unused_s),
    )


async def get_client(client_id: str) -> dict[str, Any] | None:
    if pg.unstorable(client_id):
        return None
    row = await pg.fetchrow(
        "SELECT redirect_uris, client_name FROM loom.oauth_state "
        f"WHERE {_CLIENT} AND (expires_at = 0 OR expires_at > {NOW_S})",
        client_id,
    )
    if row is None:
        return None
    return {"redirect_uris": list(row["redirect_uris"]), "client_name": row["client_name"]}


async def mark_client_used(client_id: str) -> None:
    """Keep the client 90 days after its registration: a sign-in used it. Writes nothing
    once it is marked, or for a client no row holds (`loom-cli`'s)."""
    if pg.unstorable(client_id):
        return
    await pg.execute(
        f"UPDATE loom.oauth_state SET expires_at = 0 WHERE {_CLIENT} AND expires_at <> 0",
        client_id,
    )


async def save_refresh_grant(rid: str, row: dict[str, Any]) -> None:
    """Write the grant of the refresh token whose hash is `rid` in place: a new token's, or
    one put back with the identity provider token it rotated, which replaces it."""
    values = [row[c] for c in _GRANT_COLUMNS]
    _refuse_unstorable([row["org"], rid, values], "sign-in session")
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in _GRANT_COLUMNS)
    await pg.execute(
        "INSERT INTO loom.oauth_state (org, record_type, id, "
        f"{', '.join(_GRANT_COLUMNS)}) VALUES ($1, 'session_refresh', $2, "
        f"{', '.join(f'${i}' for i in range(3, len(_GRANT_COLUMNS) + 3))}) "
        f"ON CONFLICT (org, record_type, id) DO UPDATE SET {sets}, "
        "created_at = clock_timestamp()",
        row["org"],
        rid,
        *values,
    )


async def refresh_grant(rid: str) -> dict[str, Any] | None:
    """The grant of the refresh token whose hash is `rid`, in whichever org it is."""
    if pg.unstorable(rid):
        return None
    row = await pg.fetchrow(
        f"SELECT org, {', '.join(_GRANT_COLUMNS)} FROM loom.oauth_state "
        f"WHERE record_type = 'session_refresh' AND id = $1 LIMIT 1",
        rid,
    )
    return None if row is None else dict(row)


async def owe_revocation(family: str, reason: str, until: int) -> None:
    """Record that the session `family` is owed its revocation until `until` (epoch s), with
    the next revocation seq, as a revocation write takes it (`pg_revocation.NEXT_SEQ`)."""
    from server.auth.pg_revocation import NEXT_SEQ  # which imports this module's NOW_S

    _refuse_unstorable([family, reason], "owed revocation")
    await pg.execute(
        f"{NEXT_SEQ}INSERT INTO loom.oauth_state "
        "(org, record_type, id, client_name, expires_at, seq) "
        "VALUES ('', 'revocation_owed', $1, $2, $3, (SELECT seq FROM s)) "
        "ON CONFLICT (org, record_type, id) DO UPDATE SET client_name = EXCLUDED.client_name, "
        "expires_at = EXCLUDED.expires_at, seq = EXCLUDED.seq",
        family,
        reason,
        int(until),
    )


async def session_families(subject: str) -> dict[str, int]:
    """Each session of `subject` that holds an unexpired refresh token, and when its newest
    grant was written (epoch seconds)."""
    if pg.unstorable(subject):
        return {}
    rows = await pg.fetch(
        # Whole seconds down, as ClickHouse's DateTime stores them: a session written in the
        # second of a cutoff is before it.
        "SELECT family, floor(extract(epoch FROM max(created_at)))::bigint AS at "
        f"FROM loom.oauth_state WHERE record_type = 'session_refresh' AND subject = $1 "
        f"AND family <> '' AND expires_at > {NOW_S} GROUP BY family",
        subject,
    )
    return {str(r["family"]): int(r["at"]) for r in rows}


async def live_sessions(after: str | None, limit: int) -> list[dict[str, Any]]:
    """Up to `limit` unexpired refresh grants past the token hash `after`, in hash order
    (`loom cell scim`'s sessions)."""
    rows = await pg.fetch(
        "SELECT id, org, subject, verified_email, family, generation, created_at "
        f"FROM loom.oauth_state WHERE record_type = 'session_refresh' AND id > $1 "
        f"AND expires_at > {NOW_S} ORDER BY id LIMIT $2",
        after or "",
        int(limit),
    )
    return [dict(r) for r in rows]


# -- the copy at the upgrade's boot (`server.core.pg_copy`) --------------------------------


def _copied(r: dict[str, Any]) -> dict[str, Any]:
    """A ClickHouse row as the copy stores it: a client or an owed revocation under org ''."""
    out = {name: r.get(name) for name in _COPY_COLUMNS}
    if r["record_type"] != "session_refresh":
        out["org"] = ""
    return out


async def copy_rows(conn: Any, page: Sequence[dict[str, Any]]) -> int:
    """Insert a page of ClickHouse's live rows; a key Postgres holds already was written by
    the new build, so it is newer. A row holding text Postgres cannot store is left out and
    logged: a missing client or grant refuses its sign-in or refresh, and owed revocations
    are of session ids Loom makes. Then check that every row kept is stored, or stop the
    boot: an owed revocation lost would let its session back in. The rows inserted."""
    kept = []
    for r in page:
        row = _copied(r)
        if pg.unstorable(row):
            log.warning(
                "oauth_state %s row %r holds text Postgres cannot store; not copied",
                r["record_type"],
                r["id"],
            )
            continue
        row["created_at"] = pg_copy.json_time(row["created_at"])
        kept.append(row)
    if not kept:
        return 0
    status = await conn.execute(
        f"INSERT INTO loom.oauth_state ({', '.join(_COPY_COLUMNS)}) "
        f"SELECT {', '.join(_COPY_COLUMNS)} FROM jsonb_populate_recordset("
        "NULL::loom.oauth_state, $1::jsonb) ON CONFLICT DO NOTHING",
        kept,
    )
    held = await conn.fetchval(
        "SELECT count(*) FROM loom.oauth_state WHERE (org, record_type, id) IN "
        "(SELECT * FROM unnest($1::text[], $2::text[], $3::text[]))",
        [r["org"] for r in kept],
        [r["record_type"] for r in kept],
        [r["id"] for r in kept],
    )
    if held != len(kept):
        raise RuntimeError(
            f"the copy of loom.oauth_state stored {held} of a page's {len(kept)} rows; the "
            "boot stops so that no owed revocation is lost"
        )
    return int(status.split()[-1])


# -- `loom secrets reseal` -----------------------------------------------------------------


async def last_grant_lapse(before: int | None) -> int:
    """When the last unexpired refresh grant holding an identity provider token that lapses
    before `before` (epoch seconds; None: any) lapses, 0 for none: the top of that range of
    `oauth_state_sealed_grants`, about one entry whatever the table holds."""
    last = await pg.fetchval(
        "SELECT max(expires_at) FROM loom.oauth_state "
        f"WHERE expires_at > {NOW_S} "
        "AND expires_at < coalesce($1::bigint, 9223372036854775807) "
        "AND record_type = 'session_refresh' AND upstream_refresh <> ''",
        before,
    )
    return int(last or 0)


# -- the retention sweeps (`server.auth.pg_retention_sweep`) -------------------------------

# Rows past their expiry: refresh grants, owed revocations and clients no sign-in used.
_EXPIRED = (
    f"expires_at <> 0 AND expires_at < {NOW_S} "
    "AND expires_at >= coalesce(extract(epoch FROM $1::timestamptz)::bigint, 0)"
)
# Clients a sign-in used, 90 days after their registration.
_OLD_CLIENTS = (
    f"record_type = 'client' AND expires_at = 0 AND created_at < now() - interval "
    f"'{_USED_CLIENT_DAYS} days' AND created_at >= coalesce($1::timestamptz, '-infinity')"
)


async def expire(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
    """Delete up to `limit` rows past their expiry, the earliest first from `after`: how
    many, and the latest expiry deleted."""
    row = await pg.fetchrow(
        "WITH gone AS (DELETE FROM loom.oauth_state WHERE ctid IN (SELECT ctid FROM "
        f"loom.oauth_state WHERE {_EXPIRED.replace('$1', '$2')} ORDER BY expires_at "
        "LIMIT $1 FOR UPDATE SKIP LOCKED) RETURNING expires_at) "
        "SELECT count(*), to_timestamp(max(expires_at)) FROM gone",
        int(limit),
        after,
    )
    return int(row[0]), row[1]


async def expired_age(after: datetime | None) -> float:
    """Seconds since the first row `expire` would delete from `after` expired; 0 for none."""
    age = await pg.fetchval(
        f"SELECT {NOW_S} - expires_at FROM loom.oauth_state WHERE {_EXPIRED} "
        "ORDER BY expires_at LIMIT 1",
        after,
    )
    return float(age or 0)


async def expire_used_clients(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
    """Delete up to `limit` used clients 90 days past their registration, the oldest first
    from `after`: how many, and the latest registration deleted."""
    row = await pg.fetchrow(
        "WITH gone AS (DELETE FROM loom.oauth_state WHERE ctid IN (SELECT ctid FROM "
        f"loom.oauth_state WHERE {_OLD_CLIENTS.replace('$1', '$2')} ORDER BY created_at "
        "LIMIT $1 FOR UPDATE SKIP LOCKED) RETURNING created_at) "
        "SELECT count(*), max(created_at) FROM gone",
        int(limit),
        after,
    )
    return int(row[0]), row[1]


async def used_clients_age(after: datetime | None) -> float:
    """Seconds since the first used client `expire_used_clients` would delete from `after`
    became due; 0 for none."""
    age = await pg.fetchval(
        f"SELECT extract(epoch FROM now() - interval '{_USED_CLIENT_DAYS} days' - created_at) "
        f"FROM loom.oauth_state WHERE {_OLD_CLIENTS} ORDER BY created_at LIMIT 1",
        after,
    )
    return float(age or 0)
