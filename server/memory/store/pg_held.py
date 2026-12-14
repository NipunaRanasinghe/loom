"""Held writes under the Postgres authority (`loom.memory_held_writes`).

A `memory.set` or `memory.update_by_id` whose embedding failed, or a `memory.set` whose
admission check reached `pg_admission_deadline_ms`, is stored here instead of
answering 503: not a revision, with no delivery, so no publisher sends it and no read
serves its value. `hold` stores one under the same scope locks a commit takes, so a hold
that commits before a page of an erasure of its scope is deleted by the erasure, and one
tried while a page holds them is refused; its answer is the idempotency key's in the same
transaction, so a retry replays it. A verdict later replaces `held`, and the request is
cleared then (docs/architecture/storage-authority.md#held-writes).
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, NamedTuple

import asyncpg

from server.core import idempotency, pg
from server.core.secrets_at_rest import resealed, seal, unseal
from server.memory.store import refusals
from server.memory.store.rows import IDENTITY_COLUMNS, IdentityKey
from server.settings import settings

# The advisory lock of an org's holds (`$1`, the org): they take turns under it to count the
# bounds and store.
_HOLD_LOCK = "hashtextextended('loom.held/' || $1::text, 0)"


class _NoTurn(Exception):
    """The org's hold lock not taken within the lock timeout or the statement timeout,
    whichever ends the wait first."""


_KEY = (
    "org = $1 AND namespace = $2 AND agent = $3 AND user_id = $4 AND session_id = $5 "
    "AND memory_key = $6"
)


# The purpose a held write's signing key identity is sealed for.
SIGNING_PURPOSE = "held-write-signing-key"


def sealed_signing(signing: Mapping[str, Any]) -> str:
    """A held write's signing key identity, sealed as its stored claims keep it."""
    return seal(SIGNING_PURPOSE, json.dumps(signing))


@dataclass(frozen=True)
class HeldWrite:
    """A write to hold: its key, the op and its validated input, the writer's claims and
    the provenance its commit stamps, the hash of its value and why it is held."""

    key: IdentityKey
    operation: str
    request: Mapping[str, Any]
    principal: Mapping[str, Any]
    actor: str
    source_class: str
    content_sha256: str
    reason: str
    # The head version the write read, for a revision of it (memory.update_by_id): held only
    # while that head is the key's, as its commit would check.
    over_version: int | None = None


async def hold(write: HeldWrite, answer: Mapping[str, Any]) -> str | None:
    """Store `write` and, when the request claimed an idempotency key, `answer` as that
    key's answer, returning its held id. None, with nothing stored, for a write that is
    not held (docs/architecture/storage-authority.md#held-writes). Raises the refusal a
    commit of it would raise, and IdempotencyFenced when a retry took the key over."""
    from server.memory.store import pg_memory  # which imports this module

    if pg.unstorable([*write.key, write.actor, dict(write.request), dict(write.principal)]):
        return None  # text Postgres cannot store: the commit refuses it too
    org, namespace, agent, user_id, session_id, memory_key = write.key
    if namespace in pg_memory.POLICY_SCOPE_NAMES:
        return None  # the org's policy scope, which holds no memory: the commit refuses it
    held_id = uuid.uuid4()
    try:
        async with pg.transaction() as conn:
            await pg.bound_lock_waits(conn)
            # The org's holds take turns; taken before any other lock, so a waiting hold
            # blocks no commit, erasure or redaction.
            try:
                await conn.execute(f"SELECT pg_advisory_xact_lock({_HOLD_LOCK})", org)
            except (asyncpg.LockNotAvailableError, asyncpg.QueryCanceledError):
                raise _NoTurn from None
            # Scope admission locks: an erasure of it holds them alone (RefusalLocked).
            await refusals.lock_postgres(
                conn, [{"org": org, "namespace": namespace, "user_id": user_id}]
            )
            # Refusal check under these locks, before the generation row, as a commit does.
            policy_row = dict(zip(IDENTITY_COLUMNS, write.key, strict=True))
            value = write.request.get("value")
            await refusals.check_postgres(conn, [refusals.content_policy_row(policy_row, value)])
            per_namespace = settings.pg_held_writes_per_namespace
            per_org = settings.pg_held_writes_per_org
            counts = await conn.fetchrow(
                "SELECT (SELECT count(*) FROM (SELECT 1 FROM loom.memory_held_writes "
                "  WHERE org = $1 AND namespace = $2 AND verdict = 'held' LIMIT $3) n) AS ns, "
                "(SELECT count(*) FROM (SELECT 1 FROM loom.memory_held_writes "
                "  WHERE org = $1 AND verdict = 'held' LIMIT $4) o) AS org",
                org,
                namespace,
                per_namespace,
                per_org,
            )
            if counts["ns"] >= per_namespace or counts["org"] >= per_org:
                return None
            # Created at 0 so a hold also waits for a first commit in flight.
            await conn.execute(
                "INSERT INTO loom.scope_generations (org, scope, generation) VALUES ($1, $2, 0) "
                "ON CONFLICT (org, scope) DO NOTHING",
                org,
                namespace,
            )
            await conn.execute(
                "SELECT 1 FROM loom.scope_generations WHERE org = $1 AND scope = $2 FOR SHARE",
                org,
                namespace,
            )
            base = await conn.fetchrow(
                f"SELECT seq, memory_id, version FROM loom.memory_current WHERE {_KEY}",
                *write.key,
            )
            if write.over_version is not None and (
                base is None or int(base["version"]) != write.over_version
            ):
                return None
            await conn.execute(
                "INSERT INTO loom.memory_held_writes (org, held_id, namespace, agent, user_id, "
                "session_id, memory_key, operation, request, principal, actor, source_class, "
                "content_sha256, base_seq, memory_id, reason) VALUES ($1, $2, $3, $4, $5, $6, "
                "$7, $8, $9, $10, $11, $12, $13, $14, $15, $16)",
                org,
                held_id,
                namespace,
                agent,
                user_id,
                session_id,
                memory_key,
                write.operation,
                _json(write.request),
                _json(write.principal),
                write.actor,
                write.source_class,
                write.content_sha256,
                int(base["seq"]) if base else 0,
                base["memory_id"] if base else None,
                write.reason,
            )
            claim = idempotency.claim_of(write.operation)
            if claim is not None:
                # memory.update_by_id is addressed by a row's id: its answer records the row's
                # namespace, as post_rows does, for `gates.idempotency_check`.
                row_namespace = namespace if write.operation == "memory.update_by_id" else None
                stored = await conn.fetchval(
                    "UPDATE loom.idempotency SET state = 'done', status_code = 200, "
                    "response_body = $4, response_headers = '{}', row_namespace = $5, "
                    "lease_until = NULL WHERE org = $1 AND key_hash = $2 AND lease_token = $3 "
                    "AND state = 'running' RETURNING 1",
                    *claim,
                    _json({**answer, "held_id": str(held_id)}),
                    row_namespace,
                )
                if stored is None:
                    raise pg_memory.IdempotencyFenced()
    except _NoTurn:
        return None
    return str(held_id)


# Each statement built on this one supersedes the held writes `o` selects and locks, clears
# their requests and claims, and returns their key and value (`v`), whose text the delete
# refuses as a committed row's (`refusals.held_text_rows`). A verdict takes the time it is
# decided, not its transaction's start: a delete that waited on a lock decides writes held
# meanwhile.
_SUPERSEDE = """
UPDATE loom.memory_held_writes h SET verdict = 'superseded', verdict_at = clock_timestamp(),
  detail = 'deleted', request = '{}', principal = '{}'
FROM o WHERE (h.org, h.held_id) = (o.org, o.held_id)
RETURNING o.org, o.namespace, o.agent, o.user_id, o.session_id, o.memory_key, o.v
"""
# A forget (`forget`) and a redaction (`pg_memory.redact`) share no earlier lock, so both
# take held writes in this order, and so does an erasure page's delete
# (`steps_pg._erase_held`): a user's last page reaches namespaces whose generation rows it
# does not hold, where only this order keeps it from a redaction. The other lockers meet
# before they reach them: a redaction, a commit and an erasure page on the namespace's
# generation row inside the page's cut, and an erasure page, a forget and a forgetting
# commit on the scope's admission locks. A statement of `reseal_signing` locks one row.
_HELD_ORDER = "ORDER BY h.org, h.held_id"
_HELD = (
    "SELECT h.org, h.held_id, h.namespace, h.agent, h.user_id, h.session_id, h.memory_key, "
    "h.request->'value' AS v FROM loom.memory_held_writes h"
)

# A memory.delete's commit (`HeldForget.head`): the writes held to the key of the head it
# tombstones ($1-$6), by the actor $7 when it is not NULL (a code namespace's member deletes
# only what it wrote).
SUPERSEDE_HELD = f"""
WITH o AS ({_HELD}
  WHERE (h.org, h.namespace, h.agent, h.user_id, h.session_id, h.memory_key)
    = ($1, $2, $3, $4, $5, $6) AND h.verdict = 'held'
    AND ($7::text IS NULL OR h.actor = $7) {_HELD_ORDER} FOR UPDATE OF h)
{_SUPERSEDE}"""

# A memory.delete of a key as such (`HeldForget.key` in its commit, `forget` for a key with
# no head): the key's writes held under the user ($4) and session ($5, NULL for every
# session), by the actor $6 when it is not NULL, by any agent but one whose agent's live
# head is still the head it was held over (`base_seq`). A write held while its key had no
# head, or over a deleted head, goes even when a head has been written or restored since:
# that head has another seq, as has one any commit revised since (an unpin too), since this
# build moves no held write's base.
FORGET_HELD = f"""
WITH o AS ({_HELD}
  WHERE h.org = $1 AND h.namespace = $2 AND h.memory_key = $3 AND h.user_id = $4
    AND ($5::text IS NULL OR h.session_id = $5) AND h.verdict = 'held'
    AND ($6::text IS NULL OR h.actor = $6)
    AND NOT EXISTS (SELECT 1 FROM loom.memory_current c
      WHERE (c.org, c.namespace, c.agent, c.user_id, c.session_id, c.memory_key)
        = (h.org, h.namespace, h.agent, h.user_id, h.session_id, h.memory_key)
        AND c.seq = h.base_seq AND c.row->>'tombstoned_at' IS NULL)
  {_HELD_ORDER} FOR UPDATE OF h)
{_SUPERSEDE}"""

# A redaction (`pg_memory.redact`): the key's ($1-$6) writes still held whose text is the
# redacted version's ($7), refused and their requests and claims cleared.
REFUSE_REDACTED_HELD = f"""
WITH o AS (SELECT h.org, h.held_id FROM loom.memory_held_writes h
  WHERE (h.org, h.namespace, h.agent, h.user_id, h.session_id, h.memory_key)
    = ($1, $2, $3, $4, $5, $6) AND h.verdict = 'held' AND h.content_sha256 = $7
  {_HELD_ORDER} FOR UPDATE OF h)
UPDATE loom.memory_held_writes h SET verdict = 'refused', verdict_at = clock_timestamp(),
  detail = 'redacted', request = '{{}}', principal = '{{}}'
FROM o WHERE (h.org, h.held_id) = (o.org, o.held_id)
"""


class HeldKey(NamedTuple):
    """A key's held writes under one user, in the order `ANY_HELD` and `FORGET_HELD` take
    it ($1-$5): those a memory.delete of the key as such forgets, or a get reads."""

    org: str
    namespace: str
    memory_key: str
    user_id: str
    session_id: str | None  # None: every session


@dataclass(frozen=True)
class HeldForget:
    """The writes held a memory.delete supersedes in its commit, their text refused as a
    committed row's: those to the key of the head it tombstones and, for a delete of the key
    as such, those `FORGET_HELD` picks for `key` (only `actor`'s when it is set)."""

    head: IdentityKey
    key: HeldKey | None = None
    actor: str | None = None


# Whether a write is held to the key ($3) of the namespace ($1, $2) under the user ($4), in
# the session ($5, NULL for every session), by the actor ($6 when it is not NULL): every
# write `SUPERSEDE_HELD` and `FORGET_HELD` may take is one.
ANY_HELD = (
    "SELECT EXISTS (SELECT 1 FROM loom.memory_held_writes WHERE org = $1 AND namespace = $2 "
    "AND memory_key = $3 AND user_id = $4 AND ($5::text IS NULL OR session_id = $5) "
    "AND ($6::text IS NULL OR actor = $6) AND verdict = 'held')"
)


async def _any_held(key: HeldKey, actor: str | None) -> bool:
    """Whether a write is held to `key` (`actor`'s only, when set), read with no lock. A
    hold answers only once it commits, so this sees every hold answered before the read;
    one held meanwhile may outlive the delete that reads none, as a `memory.set` sent
    meanwhile may, and with none the delete takes no lock."""
    return bool(await pg.fetchval(ANY_HELD, *key, actor))


async def held_to_forget(held: HeldForget | None) -> HeldForget | None:
    """`held` when a write is held to its key (`_any_held`, read before the commit), else
    None, so a delete with none takes no held write."""
    if held is None:
        return None
    org, namespace, _, user_id, _, memory_key = held.head
    if not await _any_held(HeldKey(org, namespace, memory_key, user_id, None), held.actor):
        return None
    return held


async def forget_in_commit(conn: Any, held: HeldForget | None) -> None:
    """Supersede the held writes `held` names, if any, and refuse their text, in a commit's
    transaction (`conn`, `pg_memory.commit_versions`)."""
    if held is None:
        return
    gone = list(await conn.fetch(SUPERSEDE_HELD, *held.head, held.actor))
    if held.key is not None:
        gone += await conn.fetch(FORGET_HELD, *held.key, held.actor)
    await refusals.record_postgres(conn, refusals.held_text_rows(gone))


async def forget(key: HeldKey, *, actor: str | None = None) -> None:
    """Supersede the key's held writes `FORGET_HELD` picks (`actor`: only its writes),
    clear their requests and refuse their text as a committed row's: what `memory.delete`
    of a key with no head asks of the writes held before it."""
    if pg.unstorable((*key, actor)) or not await _any_held(key, actor):
        return
    async with pg.transaction() as conn:
        # The user's admission lock, as a forgetting commit takes it: every hold answered
        # before the delete is seen, and the refusal is in before a write checks it.
        scope = {"org": key.org, "namespace": key.namespace, "user_id": key.user_id}
        await refusals.lock_postgres(conn, [scope], forgetting=True)
        gone = await conn.fetch(FORGET_HELD, *key, actor)
        await refusals.record_postgres(conn, refusals.held_text_rows(gone))


async def status(org: str, held_id: str) -> dict[str, Any] | None:
    """The held write `held_id` of `org` and its verdict, without its request; None for
    an id that names none."""
    try:
        hid = uuid.UUID(held_id)
    except ValueError:
        return None
    if pg.unstorable(org):
        return None
    row = await pg.fetchrow(
        "SELECT held_id::text AS held_id, namespace, user_id, session_id, memory_key, "
        "operation, content_sha256, reason, held_at, verdict, verdict_at, revision, detail "
        "FROM loom.memory_held_writes WHERE org = $1 AND held_id = $2",
        org,
        hid,
    )
    return None if row is None else dict(row)


async def reseal_signing(*, dry_run: bool) -> tuple[int, list[str]]:
    """Seal again under the root secret the signing key identity the undecided writes'
    claims keep, so a rotation that drops the previous root leaves them checkable: how
    many it wrote again (with `dry_run`, how many opened only with the previous root),
    and the `org/held_id` of those neither root opens. Each row is written alone, only
    while it still holds the value read, so no lock outlives its statement."""
    rows = await pg.fetch(
        "SELECT org, held_id, principal->>'signing_authority' AS sealed "
        "FROM loom.memory_held_writes WHERE verdict = 'held' "
        "AND jsonb_typeof(principal->'signing_authority') = 'string'"
    )
    count = 0
    lost: list[str] = []
    for r in rows:
        new = resealed(SIGNING_PURPOSE, r["sealed"])
        if new is None:
            if not unseal(SIGNING_PURPOSE, r["sealed"], warn=False):
                lost.append(f"{r['org']}/{r['held_id']}")
            continue
        if dry_run:
            count += 1
            continue
        done = await pg.execute(
            "UPDATE loom.memory_held_writes SET principal = "
            "jsonb_set(principal, '{signing_authority}', to_jsonb($4::text)) "
            "WHERE org = $1 AND held_id = $2 AND verdict = 'held' "
            "AND principal->>'signing_authority' = $3",
            r["org"],
            r["held_id"],
            r["sealed"],
            new,
        )
        if done == "UPDATE 1":
            count += 1
    return count, lost


async def newest_held(key: HeldKey) -> dict[str, Any] | None:
    """The newest write to `key` still held under its user, any agent's, or None: the last
    in the order the admission takes them, by `held_at`, then `held_id`."""
    if pg.unstorable(key):
        return None
    # The session as a condition of its own, not a parameter that may be NULL, so the plan
    # of a prepared statement reads the session's writes from the index, newest first.
    in_session = "" if key.session_id is None else "AND h.session_id = $5 "
    row = await pg.fetchrow(
        "SELECT h.held_id::text AS held_id, h.held_at, h.content_sha256, h.operation "
        "FROM loom.memory_held_writes h WHERE h.org = $1 AND h.namespace = $2 "
        f"AND h.memory_key = $3 AND h.user_id = $4 {in_session}AND h.verdict = 'held' "
        # The table's `held_id`: the bare name would be the text the statement selects.
        "ORDER BY h.held_at DESC, h.held_id DESC LIMIT 1",
        *(key if in_session else key[:4]),
    )
    return None if row is None else dict(row)


def _json(value: Mapping[str, Any]) -> Any:
    """Through JSON once: a datetime or an enum in the value becomes its text."""
    return json.loads(json.dumps(value, default=str))
