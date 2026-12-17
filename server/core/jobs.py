"""The cell's jobs under the Postgres authority (`loom.jobs`, with `loom.job_users` and
`loom.job_memories` indexing the content each job carries): enqueue, the claims, a run's
fenced writes and its renewed lease, cancel and withdraw, the publish loop's claim across
orgs and its batch completion, the backlog reading, the copy of a moved queue's rows, the
retention sweeps, and the steps erasure and redaction run. The protocol is
docs/architecture/storage-layout.md, "Jobs". A ClickHouse-only deployment has no such
tables.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import time
from collections.abc import AsyncIterator, Collection, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, NamedTuple
from uuid import UUID, uuid4

from server.core import election_fence, org_registry, pg, pg_lease
from server.core.error_summary import error_summary
from server.core.errors import ValidationError
from server.core.hashing import as_valid_unicode

log = logging.getLogger(__name__)

FINISHED = ("done", "failed", "cancelled")

# A claim reads this many due jobs of the org for each one it takes, and takes each fairness
# key's in turn among them.
_CANDIDATES_PER_JOB = 8  # not a setting: a bound on one statement, not a knob

_OPEN = "j.state IN ('ready', 'running')"
_DUE = f"{_OPEN} AND j.lease_until <= now()"
# A job of no serial key, a running one past its lease, or one whose key no job runs.
_SERIAL_FREE = (
    "(j.serial_key IS NULL OR j.state = 'running' OR NOT EXISTS ("
    "SELECT 1 FROM loom.jobs r WHERE r.org = j.org AND r.kind = j.kind "
    "AND r.serial_key = j.serial_key AND r.serial_key IS NOT NULL AND r.state = 'running'))"
)


def _org_pick(past: str) -> str:
    """The first org (past $3 with `past`) holding a job of kind $1 a claim may take, the
    refused orgs ($2) and deleted ones aside. A skip scan: each step is one descent of
    `jobs_due` to the next org holding an open job of the kind, so an org's backlog costs a
    claim that passes it one descent and one refusal check, however many jobs it holds."""
    return f"""
WITH RECURSIVE orgs(org) AS (
    (SELECT j.org FROM loom.jobs j WHERE j.kind = $1 AND {_OPEN}{past} ORDER BY j.org LIMIT 1)
    UNION ALL
    SELECT (SELECT j.org FROM loom.jobs j WHERE j.kind = $1 AND {_OPEN} AND j.org > c.org
            ORDER BY j.org LIMIT 1)
    FROM orgs c WHERE c.org IS NOT NULL
)
SELECT c.org FROM orgs c
WHERE c.org IS NOT NULL AND {org_registry.pg_refused_sql("c.org", 2)}
  AND EXISTS (SELECT 1 FROM loom.jobs j WHERE j.kind = $1 AND j.org = c.org AND {_DUE}
              AND {_SERIAL_FREE})
LIMIT 1
"""


_FIRST_ORG = _org_pick("")
_NEXT_ORG = _org_pick(" AND j.org > $3")
# The org $3 when it holds a job of kind $1 a claim may take and is not refused ($2).
_THIS_ORG = f"""
SELECT j.org FROM loom.jobs j
WHERE j.kind = $1 AND j.org = $3 AND {_DUE} AND {_SERIAL_FREE}
  AND {org_registry.pg_refused_sql("j.org", 2)}
LIMIT 1
"""
# The org's earliest due jobs ($3 of them), then a serial key's oldest, then each fairness
# key's first, each one's second, and so on ($4 in all).
_PICK = f"""
WITH due AS (
    SELECT j.org, j.id, j.fair_key, j.serial_key, j.lease_until, j.created_at
    FROM loom.jobs j
    WHERE j.org = $1 AND j.kind = $2 AND {_DUE} AND {_SERIAL_FREE}
    ORDER BY j.lease_until, j.created_at, j.id LIMIT $3
), heads AS (
    SELECT *, row_number() OVER (PARTITION BY serial_key ORDER BY created_at, id) AS place
    FROM due
), turns AS (
    SELECT *, row_number() OVER (
        PARTITION BY fair_key ORDER BY lease_until, created_at, id) AS turn
    FROM heads WHERE serial_key IS NULL OR place = 1
)
SELECT org, id, serial_key FROM turns ORDER BY turn, lease_until, created_at, id LIMIT $4
"""
# The listed jobs of the org still due, oldest first, for `claim_ids`.
_PICK_IDS = f"""
SELECT j.org, j.id, j.serial_key FROM loom.jobs j
WHERE j.org = $1 AND j.kind = $2 AND j.id = ANY($3::uuid[]) AND {_DUE} AND {_SERIAL_FREE}
ORDER BY j.created_at, j.id
"""
# The kinds `jobs_due_by_key` holds, the only ones `claim_keys` serves.
_KEYED_KINDS = ("webhook", "extraction")
_KEYED = ", ".join(f"'{kind}'" for kind in _KEYED_KINDS)
# `claim_keys`'s pick: each named key's ($2, $3) head, its first due job by (created_at,
# id), one probe of `jobs_due_by_key` a key, past the refused orgs ($4). A key whose serial
# key runs a job under a live lease is left out; one whose running job's lease passed has
# that job as its head, taken again in place, since `jobs_serial` holds one running job a
# key whatever its lease. The heads go oldest first, one a serial key, $5 of them. The
# index's predicate is repeated as literal SQL, since a bound kind does not prove it under a
# generic plan.
_PICK_KEYS = f"""
WITH keys AS (
    SELECT DISTINCT k.org, k.fair_key FROM unnest($2::text[], $3::text[]) AS k(org, fair_key)
    WHERE {org_registry.pg_refused_sql("k.org", 4)}
), firsts AS (
    SELECT f.* FROM keys k CROSS JOIN LATERAL (
        SELECT j.org, j.id, j.created_at, j.serial_key FROM loom.jobs j
        WHERE j.org = k.org AND j.kind = $1 AND j.kind IN ({_KEYED})
          AND j.fair_key = k.fair_key AND {_DUE}
        ORDER BY j.created_at, j.id LIMIT 1) f
), heads AS (
    SELECT f.org, coalesce(r.id, f.id) AS id, coalesce(r.created_at, f.created_at) AS created_at,
        f.serial_key
    FROM firsts f LEFT JOIN loom.jobs r ON r.org = f.org AND r.kind = $1
        AND r.serial_key = f.serial_key AND r.serial_key IS NOT NULL AND r.state = 'running'
    WHERE r.id IS NULL OR r.lease_until <= now()
), places AS (
    SELECT *, serial_key IS NULL OR row_number() OVER (
        PARTITION BY org, serial_key ORDER BY created_at, id) = 1 AS first
    FROM heads
)
SELECT org, id, serial_key FROM places WHERE first ORDER BY created_at, id LIMIT $5
"""
# The serial keys of $2 and $3, (org, key) pairs, no other claim holds, each now held to
# this transaction's end.
_TRY_KEYS = (
    "SELECT o, k FROM unnest($2::text[], $3::text[]) AS t(o, k) "
    "WHERE pg_try_advisory_xact_lock("
    "hashtextextended('loom.jobs/' || o || '/' || $1::text || '/' || k, 0))"
)
# The picked jobs ($2, $3: their orgs and ids) still due once locked, a serial one only
# under its key's lock ($4, $5: the orgs and keys held) and while no job of its key runs; a
# job another transaction holds is skipped.
_TAKE = f"""
WITH picked AS (
    SELECT j.org, j.id FROM unnest($2::text[], $3::uuid[]) AS p(org, id)
    JOIN loom.jobs j ON j.org = p.org AND j.id = p.id
    WHERE j.kind = $1 AND {_DUE} AND {_SERIAL_FREE} AND (j.serial_key IS NULL
        OR (j.org, j.serial_key) IN (SELECT * FROM unnest($4::text[], $5::text[])))
    FOR UPDATE OF j SKIP LOCKED
)
UPDATE loom.jobs j SET state = 'running', token = j.token + 1, attempts = j.attempts + 1,
    lease_until = clock_timestamp() + make_interval(secs => $6), updated_at = clock_timestamp()
FROM picked WHERE j.org = picked.org AND j.id = picked.id
RETURNING j.org, j.id, j.namespace, j.agent, j.user_id, j.session_id, j.payload, j.summary,
    j.attempts, j.token, j.created_at
"""
# A spread claim: a loose index scan of `jobs_due` walks up to $3 orgs holding a due job of
# kind $1 with no serial key, from the first org, or with `_SPREAD_NEXT` from the first past
# $5, the refused ($2) and deleted orgs aside; each gives its earliest due jobs, up to an
# equal share of $3 (the first orgs walked one more, so the shares add up to $3), leased for
# $4 seconds. Every row names the last org walked, with a job when the claim took one; no
# row comes back when no org was walked.
_SPREAD_DUE = f"j.kind = $1 AND {_DUE} AND j.serial_key IS NULL"
_SPREAD_ORG = (
    f"SELECT j.org FROM loom.jobs j WHERE {_SPREAD_DUE} "
    f"AND {org_registry.pg_refused_sql('j.org', 2)}"
)


def _spread(start: str) -> str:
    return f"""
WITH RECURSIVE walk AS (
    SELECT ({_SPREAD_ORG} {start} ORDER BY j.org LIMIT 1) AS org, 1 AS n
    UNION ALL
    SELECT ({_SPREAD_ORG} AND j.org > walk.org ORDER BY j.org LIMIT 1), walk.n + 1
    FROM walk WHERE walk.org IS NOT NULL AND walk.n < $3
), orgs AS MATERIALIZED (
    SELECT org, $3 / count(*) OVER () + (n <= $3 % count(*) OVER ())::int AS share
    FROM walk WHERE org IS NOT NULL
), picked AS (
    SELECT p.org, p.id FROM orgs, LATERAL (
        SELECT j.org, j.id FROM loom.jobs j WHERE j.org = orgs.org AND {_SPREAD_DUE}
        ORDER BY j.lease_until, j.created_at, j.id
        LIMIT orgs.share FOR UPDATE OF j SKIP LOCKED
    ) p
), taken AS (
    UPDATE loom.jobs j SET state = 'running', token = j.token + 1, attempts = j.attempts + 1,
        lease_until = clock_timestamp() + make_interval(secs => $4),
        updated_at = clock_timestamp()
    FROM picked WHERE j.org = picked.org AND j.id = picked.id
    RETURNING j.org, j.id, j.namespace, j.agent, j.user_id, j.session_id, j.payload,
        j.summary, j.attempts, j.token, j.created_at
)
SELECT last.org AS last_org, taken.* FROM (SELECT max(org) AS org FROM orgs) last
LEFT JOIN taken ON true WHERE last.org IS NOT NULL
"""


_SPREAD_FIRST = _spread("")
_SPREAD_NEXT = _spread("AND j.org > $5")
# The held jobs of a batch ($1 orgs, $2 ids, $3 tokens), locked in key order, as the fences
# lock theirs, so a batch and an erasure never deadlock; a job whose token moved is left.
_HELD_MANY = """
WITH held AS (
    SELECT j.org, j.id FROM loom.jobs j
    JOIN unnest($1::text[], $2::uuid[], $3::bigint[]) AS h(org, id, token)
      ON j.org = h.org AND j.id = h.id AND j.token = h.token
    WHERE j.state = 'running' ORDER BY j.org, j.id FOR UPDATE OF j
)"""
_COMPLETE_MANY = f"""{_HELD_MANY}
UPDATE loom.jobs j SET state = 'done', lease_until = clock_timestamp(),
    finished_at = clock_timestamp(), updated_at = clock_timestamp()
FROM held WHERE j.org = held.org AND j.id = held.id
RETURNING j.org, j.id
"""
# `_RETRY` for a batch, each job ready again after its own delay ($5).
_RETRY_MANY = f"""{_HELD_MANY}
UPDATE loom.jobs j SET state = 'ready', last_error = $4,
    fenced_until = LEAST(j.lease_until, clock_timestamp()),
    lease_until = clock_timestamp() + make_interval(secs => d.delay),
    updated_at = clock_timestamp()
FROM held JOIN unnest($1::text[], $2::uuid[], $5::float8[]) AS d(org, id, delay)
    ON d.org = held.org AND d.id = held.id
WHERE j.org = held.org AND j.id = held.id
"""
# A kind's ($1) ready and running jobs, counted up to $2 through `jobs_due`, and how long
# the oldest org queue has waited: a loose index scan of `jobs_due` walks up to $2 orgs
# holding such a job, and each gives the enqueue time of the job a claim takes first. So a
# late org's stuck job shows however many jobs the orgs before it hold.
_PENDING = f"j.kind = $1 AND {_OPEN}"
_BACKLOG = f"""
WITH RECURSIVE walk AS (
    SELECT (SELECT j.org FROM loom.jobs j WHERE {_PENDING} ORDER BY j.org LIMIT 1) AS org,
        1 AS n
    UNION ALL
    SELECT (SELECT j.org FROM loom.jobs j WHERE {_PENDING} AND j.org > walk.org
            ORDER BY j.org LIMIT 1), walk.n + 1
    FROM walk WHERE walk.org IS NOT NULL AND walk.n < $2
)
SELECT (SELECT count(*) FROM (SELECT 1 FROM loom.jobs j WHERE {_PENDING} LIMIT $2) c)
        AS pending,
    (SELECT extract(epoch FROM clock_timestamp() - min(head.created_at)) FROM walk,
        LATERAL (SELECT j.created_at FROM loom.jobs j WHERE {_PENDING} AND j.org = walk.org
                 ORDER BY j.lease_until LIMIT 1) head) AS oldest
"""
# A job and its index rows, the VALUES clause's end left to `_INSERT` and `_INSERT_HELD`.
_INSERT_TEMPLATE = """
WITH job AS (
    INSERT INTO loom.jobs AS j (org, id, kind, namespace, agent, user_id, session_id,
        fair_key, serial_key, dedup_key, payload, summary, lease_until, state, token, attempts)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, $12::jsonb, {lease_and_state})
    ON CONFLICT (org, kind, dedup_key)
        WHERE state = 'ready' AND attempts = 0 AND dedup_key IS NOT NULL
    DO UPDATE SET updated_at = clock_timestamp()
    RETURNING j.id, j.created_at
), users AS (
    INSERT INTO loom.job_users (org, user_id, job_id)
    SELECT $1, u, job.id FROM job, unnest($14::text[]) AS u WHERE job.id = $2
), memories AS (
    INSERT INTO loom.job_memories (org, namespace, memory_id, job_id, user_id)
    SELECT $1, m.ns, m.id, job.id, m.user_id
    FROM job, unnest($15::text[], $16::text[], $17::uuid[]) AS m(ns, user_id, id)
    WHERE job.id = $2
)
SELECT id, created_at FROM job
"""
# A ready job, due $13 seconds from now.
_INSERT = _INSERT_TEMPLATE.format(
    lease_and_state="now() + make_interval(secs => $13), 'ready', 0, 0"
)
# A job its writer holds from the start: running under a lease of $13 seconds from the
# statement's own clock, so the writer's deadline, read before it, ends first.
_INSERT_HELD = _INSERT_TEMPLATE.format(
    lease_and_state="clock_timestamp() + make_interval(secs => $13), 'running', 1, 1"
)
# Jobs of given ids, at the state and times given, with the index rows of those it inserted:
# a job whose id the org holds already is left as it is.
_INSERT_MANY = """
WITH job AS (
    INSERT INTO loom.jobs AS j (org, id, kind, namespace, agent, user_id, session_id,
        fair_key, serial_key, payload, summary, state, lease_until, attempts, last_error,
        created_at, finished_at)
    SELECT r.org, r.id, r.kind, r.namespace, r.agent, r.user_id, r.session_id, r.fair_key,
        r.serial_key, r.payload, r.summary, r.state,
        CASE WHEN r.state = 'ready'
            THEN coalesce(r.due_at, now() + make_interval(secs => r.delay_s))
            ELSE coalesce(r.finished_at, now()) END,
        r.attempts, r.last_error, coalesce(r.created_at, clock_timestamp()),
        CASE WHEN r.state = 'ready' THEN NULL ELSE coalesce(r.finished_at, now()) END
    FROM unnest($1::text[], $2::uuid[], $3::text[], $4::text[], $5::text[], $6::text[],
        $7::text[], $8::text[], $9::text[], $10::jsonb[], $11::jsonb[], $12::text[],
        $13::timestamptz[], $14::float8[], $15::integer[], $16::text[], $17::timestamptz[],
        $18::timestamptz[])
        AS r(org, id, kind, namespace, agent, user_id, session_id, fair_key, serial_key,
            payload, summary, state, due_at, delay_s, attempts, last_error, created_at,
            finished_at)
    ON CONFLICT (org, id) DO NOTHING
    RETURNING j.org, j.id
), users AS (
    INSERT INTO loom.job_users (org, user_id, job_id)
    SELECT job.org, u.user_id, job.id
    FROM job JOIN unnest($19::text[], $20::uuid[], $21::text[]) AS u(org, job_id, user_id)
        ON u.org = job.org AND u.job_id = job.id
), memories AS (
    INSERT INTO loom.job_memories (org, namespace, memory_id, job_id, user_id)
    SELECT job.org, m.ns, m.id, job.id, m.user_id
    FROM job JOIN unnest($22::text[], $23::uuid[], $24::text[], $25::text[], $26::uuid[])
        AS m(org, job_id, ns, user_id, id) ON m.org = job.org AND m.job_id = job.id
)
SELECT count(*) FROM job
"""
_HELD = "j.org = $1 AND j.id = $2 AND j.token = $3 AND j.state = 'running'"
_RENEW = (
    "UPDATE loom.jobs j SET lease_until = clock_timestamp() + make_interval(secs => $4), "
    f"updated_at = clock_timestamp() WHERE {_HELD} RETURNING 1"
)
# The payload, the summary when given ($9), and the index rows of its users and memories,
# replaced.
_SAVE = f"""
WITH saved AS (
    UPDATE loom.jobs j SET payload = $4::jsonb, summary = coalesce($9::jsonb, j.summary),
        updated_at = clock_timestamp()
    WHERE {_HELD} RETURNING j.org, j.id
), users_gone AS (
    DELETE FROM loom.job_users u USING saved WHERE u.org = saved.org
    AND u.job_id = saved.id AND u.user_id <> ALL($5::text[])
), users_new AS (
    INSERT INTO loom.job_users (org, user_id, job_id)
    SELECT saved.org, u, saved.id FROM saved, unnest($5::text[]) AS u ON CONFLICT DO NOTHING
), memories_gone AS (
    DELETE FROM loom.job_memories m USING saved WHERE m.org = saved.org
    AND m.job_id = saved.id AND (m.namespace, m.memory_id) NOT IN (
        SELECT ns, id FROM unnest($6::text[], $7::text[], $8::uuid[]) AS u(ns, user_id, id))
), memories_new AS (
    INSERT INTO loom.job_memories AS m (org, namespace, memory_id, job_id, user_id)
    SELECT saved.org, n.ns, n.id, saved.id, n.user_id
    FROM saved, unnest($6::text[], $7::text[], $8::uuid[]) AS n(ns, user_id, id)
    ON CONFLICT (org, namespace, memory_id, job_id) DO UPDATE SET user_id = EXCLUDED.user_id
    WHERE m.user_id <> EXCLUDED.user_id
)
SELECT 1 FROM saved
"""
_COMPLETE = (
    "UPDATE loom.jobs j SET state = 'done', lease_until = clock_timestamp(), "
    "finished_at = clock_timestamp(), updated_at = clock_timestamp() "
    f"WHERE {_HELD} RETURNING 1"
)
# A retry: the run's failed send started before now, so an erasure waits out the insert
# bound from now (`fenced_until`); `lease_until` becomes the job's next due time.
_RETRY = (
    "UPDATE loom.jobs j SET state = 'ready', last_error = $4, "
    "fenced_until = LEAST(j.lease_until, clock_timestamp()), "
    "lease_until = clock_timestamp() + make_interval(secs => $5), "
    f"updated_at = clock_timestamp() WHERE {_HELD} RETURNING 1"
)
_FAIL = (
    "UPDATE loom.jobs j SET state = 'failed', last_error = $4, lease_until = clock_timestamp(), "
    f"finished_at = clock_timestamp(), updated_at = clock_timestamp() WHERE {_HELD} RETURNING 1"
)
# A cancel: a ready job ends now, and a running one keeps its lease, since its run may still
# send until then, unaware of the cancel.
_CANCEL_SET = (
    "token = j.token + 1, state = 'cancelled', finished_at = clock_timestamp(), "
    "updated_at = clock_timestamp(), "
    "lease_until = CASE WHEN j.state = 'running' THEN j.lease_until ELSE clock_timestamp() END"
)
_CANCEL = (
    f"UPDATE loom.jobs j SET {_CANCEL_SET} "
    "WHERE j.org = $1 AND j.id = $2 AND j.state IN ('ready', 'running') RETURNING 1"
)
# Seconds a run may still send once its job is fenced: a running job's lease, a cancelled
# one's, whose run may not have seen the cancel, or a ready job's `fenced_until`, set when
# its last run failed with a retry; none for a ready job no run has held, and less than none
# for a finished one. An upload kind also sends a part under a lease of its own, in any
# state, which it keeps in `fenced_until` (server/code/store/index/pg_scip_jobs.py): the
# later of the two counts.
_LEFT_S = (
    "extract(epoch FROM CASE WHEN j.state = 'ready' THEN j.fenced_until "
    "ELSE GREATEST(j.lease_until, j.fenced_until) END - now())"
)
# The sweeps leave a job to a later pass while a run of it may still send, as an erasure
# would wait it out (`_LEFT_S` plus the insert bound, $2): its row is the only record of
# that run's lease, and a running job's row holds its serial key. A kind's own delete of its
# jobs (`server/memory/store/pg_delete_checks.py`) binds $2 the same way.
QUIET = f"coalesce({_LEFT_S} + $2::float8, 0) <= 0"
# The jobs `sweep` deletes: a kind's ($1) jobs in states $3 finished more than $4 seconds
# ago, from a retention sweep's cursor ($5), once quiet. Its due age reads the same rows.
_FINISHED_DUE = f"""j.kind = $1 AND j.state = ANY($3::text[])
  AND j.finished_at < now() - make_interval(secs => $4) AND {QUIET}
  AND j.finished_at >= coalesce($5::timestamptz, '-infinity')"""
# The sweeps are leader-only (`LEADER_WRITES`): each is fenced by the workers election's
# term, its last two arguments.
_SWEEP_FINISHED = f"""
WITH gone AS (DELETE FROM loom.jobs WHERE ctid IN (
    SELECT ctid FROM loom.jobs j WHERE {_FINISHED_DUE} AND {election_fence.fence(7, 8)}
    ORDER BY j.finished_at LIMIT $6 FOR UPDATE SKIP LOCKED) RETURNING finished_at)
SELECT count(*), max(finished_at) FROM gone
"""
# When the first job `sweep` would delete became deletable: its retention and the insert
# bound past its lease, both passed.
_FINISHED_AGE = f"""
SELECT extract(epoch FROM now() - greatest(j.finished_at + make_interval(secs => $4),
    j.lease_until + make_interval(secs => $2)))
FROM loom.jobs j WHERE {_FINISHED_DUE} ORDER BY j.finished_at LIMIT 1
"""
# A kind whose payload says when the job expires (`expires_at`) keeps it $3 seconds past
# that, whatever its state.
_SWEEP_EXPIRED = f"""
WITH gone AS (DELETE FROM loom.jobs WHERE ctid IN (
    SELECT ctid FROM loom.jobs j WHERE j.kind = $1
      AND (j.payload->>'expires_at')::timestamptz < now() - make_interval(secs => $3)
      AND {QUIET} AND {election_fence.fence(5, 6)}
    ORDER BY j.created_at LIMIT $4 FOR UPDATE SKIP LOCKED) RETURNING 1)
SELECT count(*) FROM gone
"""
_SWEEP_ENQUEUED = f"""
WITH gone AS (DELETE FROM loom.jobs WHERE ctid IN (
    SELECT ctid FROM loom.jobs j WHERE j.kind = $1
      AND j.created_at < now() - make_interval(secs => $3) AND {QUIET}
      AND j.created_at >= coalesce($5::timestamptz, '-infinity')
      AND {election_fence.fence(6, 7)}
    ORDER BY j.created_at LIMIT $4 FOR UPDATE SKIP LOCKED) RETURNING created_at)
SELECT count(*), max(created_at) FROM gone
"""
# `withdraw` locks the listed open jobs in id order first, as the fences and a redaction
# lock, so a withdraw and an erasure never deadlock. Then the ready ones no run has started
# are deleted, since no run's lease needs their row, and the rest cancelled, a running one
# keeping its lease.
_LOCK_WITHDRAWN = (
    "SELECT 1 FROM loom.jobs j WHERE j.org = $1 AND j.kind = $2 AND j.id = ANY($3::uuid[]) "
    f"AND {_OPEN} ORDER BY j.id FOR UPDATE"
)
_WITHDRAW_UNSTARTED = (
    "WITH gone AS (DELETE FROM loom.jobs j WHERE j.org = $1 AND j.kind = $2 "
    "AND j.id = ANY($3::uuid[]) AND j.state = 'ready' AND j.attempts = 0 RETURNING 1) "
    "SELECT count(*) FROM gone"
)
_WITHDRAW_STARTED = (
    f"WITH gone AS (UPDATE loom.jobs j SET {_CANCEL_SET} WHERE j.org = $1 AND j.kind = $2 "
    f"AND j.id = ANY($3::uuid[]) AND {_OPEN} RETURNING 1) SELECT count(*) FROM gone"
)
# A job that names no user other than $3, in its content or its memories: a user's erasure
# deletes it whole.
_NO_OTHER_USER = (
    "NOT EXISTS (SELECT 1 FROM loom.job_users o WHERE o.org = j.org "
    "AND o.job_id = j.id AND o.user_id <> $3) "
    "AND NOT EXISTS (SELECT 1 FROM loom.job_memories o WHERE o.org = j.org "
    "AND o.job_id = j.id AND o.user_id <> $3)"
)
_FINISHED_QUIET = f"j.state IN ('done', 'failed', 'cancelled') AND {QUIET}"
# An erasure's first phase: up to $4 finished jobs it deletes whole that no run can still
# send under, the namespaces' own ($3) or the user's ($3), each batch in a transaction of
# its own. A job another transaction holds is skipped and left to the fence.
_ERASE_FINISHED_NAMESPACES = f"""
WITH gone AS (DELETE FROM loom.jobs WHERE ctid IN (
    SELECT ctid FROM loom.jobs j WHERE j.org = $1 AND j.namespace = ANY($3::text[])
      AND {_FINISHED_QUIET}
    LIMIT $4 FOR UPDATE SKIP LOCKED) RETURNING 1)
SELECT count(*) FROM gone
"""
_ERASE_FINISHED_USER = f"""
WITH gone AS (DELETE FROM loom.jobs WHERE ctid IN (
    SELECT j.ctid FROM loom.jobs j WHERE j.org = $1 AND j.id IN (
        SELECT u.job_id FROM loom.job_users u WHERE u.org = $1 AND u.user_id = $3
        UNION SELECT m.job_id FROM loom.job_memories m WHERE m.org = $1 AND m.user_id = $3)
      AND {_FINISHED_QUIET} AND {_NO_OTHER_USER}
    LIMIT $4 FOR UPDATE OF j SKIP LOCKED) RETURNING 1)
SELECT count(*) FROM gone
"""
# A keyset sweep by enqueue: the jobs of kind $1 enqueued more than $3 seconds ago and
# quiet, from the cursor $4 (`>=`: a batch cut short can leave a job of the cursor's own
# time), with the hash rows of each (`received`), so the caller bounds a statement by rows.
_ENQUEUED_CANDIDATES = f"""
SELECT j.org, j.id, j.created_at, coalesce((j.payload->>'received')::bigint, 0) AS received
FROM loom.jobs j WHERE j.kind = $1 AND j.created_at < now() - make_interval(secs => $3)
  AND j.created_at >= coalesce($4::timestamptz, '-infinity') AND {QUIET}
ORDER BY j.created_at, j.id LIMIT $5
"""
# The candidates still of the kind, past the retention and quiet, with their payloads: an
# upload or a run that began since the read keeps its job for a later pass. Fenced as the
# sweeps are.
_DELETE_QUIET = f"""
WITH gone AS (DELETE FROM loom.jobs WHERE ctid IN (
    SELECT ctid FROM loom.jobs j WHERE j.kind = $1
      AND (j.org, j.id) IN (SELECT o, i FROM unnest($4::text[], $5::uuid[]) AS k(o, i))
      AND j.created_at < now() - make_interval(secs => $3) AND {QUIET}
      AND {election_fence.fence(6, 7)}
    FOR UPDATE SKIP LOCKED)
    RETURNING org, id, created_at, coalesce((payload->>'received')::bigint, 0) AS received,
        payload)
SELECT org, id, created_at, received, payload FROM gone
"""
_ENQUEUED_AGE = (
    "SELECT extract(epoch FROM now() - j.created_at - make_interval(secs => $2)) "
    "FROM loom.jobs j WHERE j.kind = $1 AND j.created_at < now() - make_interval(secs => $2) "
    "AND j.created_at >= coalesce($3::timestamptz, '-infinity') ORDER BY j.created_at LIMIT 1"
)
# The jobs a namespace erasure reaches, locked in id order, with whether it deletes each
# (`dropped`) and its lease left: the namespace's own jobs are dropped, and the jobs of
# other namespaces naming its memories are scrubbed.
_LOCK_NAMESPACES = f"""
SELECT j.id, j.namespace = ANY($2::text[]) AS dropped, {_LEFT_S} AS left_s
FROM loom.jobs j WHERE j.org = $1 AND (j.namespace = ANY($2::text[]) OR j.id IN (
    SELECT m.job_id FROM loom.job_memories m WHERE m.org = $1 AND m.namespace = ANY($2::text[])))
ORDER BY j.id FOR UPDATE OF j
"""
# The jobs a user erasure reaches, those carrying the user's content or memories, as above:
# a job naming no other user is dropped, and the rest are scrubbed.
_LOCK_USER = f"""
SELECT j.id, NOT EXISTS (SELECT 1 FROM loom.job_users o WHERE o.org = j.org
        AND o.job_id = j.id AND o.user_id <> $2)
    AND NOT EXISTS (SELECT 1 FROM loom.job_memories o WHERE o.org = j.org
        AND o.job_id = j.id AND o.user_id <> $2) AS dropped,
    {_LEFT_S} AS left_s
FROM loom.jobs j WHERE j.org = $1 AND j.id IN (
    SELECT u.job_id FROM loom.job_users u WHERE u.org = $1 AND u.user_id = $2
    UNION SELECT m.job_id FROM loom.job_memories m WHERE m.org = $1 AND m.user_id = $2)
ORDER BY j.id FOR UPDATE OF j
"""
_FENCE_DROPPED = (
    f"UPDATE loom.jobs j SET {_CANCEL_SET} WHERE j.org = $1 AND j.id = ANY($2::uuid[]) "
    "AND j.state IN ('ready', 'running')"
)
_SCRUB_NAMESPACES = (
    "UPDATE loom.jobs j SET token = j.token + 1, updated_at = clock_timestamp(), "
    "payload = jsonb_set(j.payload, '{memories}', "
    "coalesce(j.payload->'memories', '{}') - $3::text[]) "
    "WHERE j.org = $1 AND j.id = ANY($2::uuid[])"
)
# The user's content, the user's memories in each namespace, and the job's identity when it
# is the user's.
_SCRUB_USER = """
UPDATE loom.jobs j SET token = j.token + 1, updated_at = clock_timestamp(),
    user_id = CASE WHEN j.user_id = $3 THEN '-' ELSE j.user_id END,
    session_id = CASE WHEN j.user_id = $3 THEN '-' ELSE j.session_id END,
    payload = CASE WHEN j.payload ? 'memories' THEN jsonb_set(
        j.payload #- ARRAY['users', $3::text], '{memories}', (
            SELECT coalesce(jsonb_object_agg(e.key, e.value - $3::text), '{}')
            FROM jsonb_each(j.payload->'memories') AS e))
        ELSE j.payload #- ARRAY['users', $3::text] END
WHERE j.org = $1 AND j.id = ANY($2::uuid[])
"""
# The second transaction locks every job the fence reached in id order, as the fences and a
# redaction do, so two erasures or an erasure and a redaction never deadlock. A scrubbed job
# is claimable while the step waits, and its run may save the scope's content again: the
# step deletes an index row only once the locked payload no longer holds what it names. One
# that does stays, which the residue census counts.
_LOCK_FENCED = (
    "SELECT 1 FROM loom.jobs WHERE org = $1 AND id = ANY($2::uuid[]) ORDER BY id FOR UPDATE"
)
# No claim takes a cancelled job, and no run saves one, so the fence's cancelled jobs are
# deleted as they are.
_DELETE_DROPPED = (
    "WITH gone AS (DELETE FROM loom.jobs WHERE org = $1 AND id = ANY($2::uuid[]) RETURNING 1) "
    "SELECT count(*) FROM gone"
)
_MEMORY_GONE = "j.payload #> ARRAY['memories', m.namespace, m.user_id, m.memory_id::text] IS NULL"
_UNINDEX_NAMESPACES = f"""
WITH gone AS (
    DELETE FROM loom.job_memories m USING loom.jobs j
    WHERE m.org = $1 AND m.job_id = ANY($2::uuid[]) AND m.namespace = ANY($3::text[])
      AND j.org = m.org AND j.id = m.job_id AND {_MEMORY_GONE}
    RETURNING 1)
SELECT count(*) FROM gone
"""
_UNINDEX_USER = f"""
WITH users_gone AS (
    DELETE FROM loom.job_users u USING loom.jobs j
    WHERE u.org = $1 AND u.job_id = ANY($2::uuid[]) AND u.user_id = $3
      AND j.org = u.org AND j.id = u.job_id AND j.payload #> ARRAY['users', $3] IS NULL
    RETURNING 1
), memories_gone AS (
    DELETE FROM loom.job_memories m USING loom.jobs j
    WHERE m.org = $1 AND m.job_id = ANY($2::uuid[]) AND m.user_id = $3
      AND j.org = m.org AND j.id = m.job_id AND {_MEMORY_GONE}
    RETURNING 1
)
SELECT (SELECT count(*) FROM users_gone) + (SELECT count(*) FROM memories_gone)
"""
# The index row stays: a retry of the redaction after a crash before its ClickHouse scrub
# finds the job again and waits out the same run, as its deliveries keep `fenced_until`.
# Every job naming one of the (namespace $2, memory id $3) pairs is locked in id order and
# its `memories` map rebuilt without them, each user's ids taken out in one `-`.
_SCRUB_MEMORIES = f"""
WITH named AS (
    SELECT m.job_id, m.namespace, m.user_id, m.memory_id::text AS mid
    FROM loom.job_memories m
    JOIN unnest($2::text[], $3::uuid[]) AS g(namespace, memory_id) USING (namespace, memory_id)
    WHERE m.org = $1
), locked AS (
    SELECT j.org, j.id, {_LEFT_S} AS left_s FROM loom.jobs j
    WHERE j.org = $1 AND j.id IN (SELECT job_id FROM named)
    ORDER BY j.id FOR UPDATE OF j
), scrubbed AS (
    UPDATE loom.jobs j SET token = j.token + 1, updated_at = clock_timestamp(),
        payload = jsonb_set(j.payload, '{{memories}}', (
            SELECT coalesce(jsonb_object_agg(ns.key, (
                SELECT coalesce(jsonb_object_agg(u.key, u.value - ARRAY(
                    SELECT n.mid FROM named n
                    WHERE n.job_id = j.id AND n.namespace = ns.key AND n.user_id = u.key
                )), '{{}}'::jsonb)
                FROM jsonb_each(ns.value) u
            )), '{{}}'::jsonb)
            FROM jsonb_each(j.payload->'memories') ns
        ))
    FROM locked WHERE j.org = locked.org AND j.id = locked.id
)
SELECT left_s FROM locked
"""
# The jobs of kind $2 an erasure found by id through what they name elsewhere (an instance
# transfer, through ClickHouse's org index), locked in id order and cancelled, with the
# lease each run may still send under, read before the cancel.
_FENCE_IDS = f"""
WITH locked AS (
    SELECT j.id, {_LEFT_S} AS left_s FROM loom.jobs j
    WHERE j.org = $1 AND j.kind = $2 AND j.id = ANY($3::uuid[]) ORDER BY j.id FOR UPDATE OF j
), cancelled AS (
    UPDATE loom.jobs j SET {_CANCEL_SET} FROM locked
    WHERE j.org = $1 AND j.id = locked.id AND j.state IN ('ready', 'running')
)
SELECT left_s FROM locked
"""
# The jobs of kind $2 naming thread $4 of namespace $3 whose runs may still send, by one
# probe of `jobs_by_thread` however many jobs of the kind wait, each with its lease left
# read before the cancel and whether this fence cancels it (`live`): the ready and running
# ones, locked in id order and cancelled, and those that ended with a send in flight (one
# another erasure cancelled, or one that failed after a send that may still land) while
# that run's lease, and the insert bound ($5) past it, last.
_FENCE_THREAD = f"""
WITH locked AS (
    SELECT j.id, j.state IN ('ready', 'running') AS live, {_LEFT_S} AS left_s
    FROM loom.jobs j
    WHERE j.org = $1 AND j.kind = $2 AND j.namespace = $3
      AND (j.payload->>'thread_id') COLLATE "C" = $4
      AND (j.state IN ('ready', 'running')
           OR (j.state IN ('cancelled', 'failed')
               AND j.lease_until > now() - make_interval(secs => $5)))
    ORDER BY j.id FOR UPDATE OF j
), cancelled AS (
    UPDATE loom.jobs j SET {_CANCEL_SET} FROM locked
    WHERE j.org = $1 AND j.id = locked.id AND j.state IN ('ready', 'running')
)
SELECT id, live, left_s FROM locked
"""
_DELETE_IDS = (
    "WITH gone AS (DELETE FROM loom.jobs WHERE org = $1 AND kind = $2 "
    "AND id = ANY($3::uuid[]) RETURNING 1) SELECT count(*) FROM gone"
)
# What an erasure of the namespaces ($2) or the user ($2) still finds.
NAMESPACE_RESIDUE = (
    "SELECT count(*) FROM loom.jobs j WHERE j.org = $1 AND (j.namespace = ANY($2::text[]) "
    "OR EXISTS (SELECT 1 FROM loom.job_memories m WHERE m.org = j.org AND m.job_id = j.id "
    "AND m.namespace = ANY($2::text[])))"
)
USER_RESIDUE = (
    "SELECT (SELECT count(*) FROM loom.job_users WHERE org = $1 AND user_id = $2) "
    "+ (SELECT count(*) FROM loom.job_memories WHERE org = $1 AND user_id = $2)"
)
# The jobs such an erasure reaches that were enqueued after $3.
NAMESPACE_ENQUEUED_AFTER = (
    "SELECT count(*) FROM loom.jobs j WHERE j.org = $1 AND j.created_at > $3 "
    "AND (j.namespace = ANY($2::text[]) OR j.id IN (SELECT m.job_id FROM loom.job_memories m "
    "WHERE m.org = $1 AND m.namespace = ANY($2::text[])))"
)
USER_ENQUEUED_AFTER = (
    "SELECT count(*) FROM loom.jobs j WHERE j.org = $1 AND j.created_at > $3 AND j.id IN ("
    "SELECT u.job_id FROM loom.job_users u WHERE u.org = $1 AND u.user_id = $2 "
    "UNION SELECT m.job_id FROM loom.job_memories m WHERE m.org = $1 AND m.user_id = $2)"
)


class JobLost(Exception):
    """The run no longer holds its job: another claim, a cancel or an erasure raised the
    token, or the job is gone. The run stops and writes nothing more."""


@dataclasses.dataclass(frozen=True)
class Job:
    """A claimed job: what its run reads, and the token its writes name."""

    org: str
    id: UUID
    kind: str
    namespace: str
    payload: dict[str, Any]
    attempts: int
    token: int
    # When it was enqueued, on the database clock.
    created_at: datetime
    # When the run's effects outside Postgres stop, on this process's monotonic clock
    # (`pg_lease.leased`): before the lease ends on the database clock.
    deadline: float
    agent: str = "-"
    user_id: str = "-"
    session_id: str = "-"
    summary: dict[str, Any] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass(frozen=True)
class NewJob:
    """A job of a given id for `enqueue_many`, due `delay_s` from now: `agent`, `user_id`
    and `session_id` are its request's identity, and `summary` what a status read shows of
    it, never content."""

    org: str
    id: UUID
    kind: str
    payload: Mapping[str, Any]
    namespace: str = ""
    agent: str = "-"
    user_id: str = "-"
    session_id: str = "-"
    fair_key: str = ""
    serial_key: str | None = None
    summary: Mapping[str, Any] = dataclasses.field(default_factory=dict)
    delay_s: float = 0


class Carried(NamedTuple):
    """A row a moved queue's one-time step carries (`copy`), at its source's state: `ready`
    due at `due_at`, or `failed` or `done`. No run survives the move, so no row is carried
    running. `created_at` is its source's enqueue time, which `claim_keys` orders by."""

    job: NewJob
    state: str
    due_at: datetime | None = None
    created_at: datetime | None = None
    attempts: int = 0
    last_error: str = ""
    finished_at: datetime | None = None


class Copied(NamedTuple):
    """What `copy` did: the rows it inserted, and the rows it skipped because Postgres
    cannot store their identity, which the step counts in its boot log."""

    inserted: int
    skipped: int


@dataclasses.dataclass(frozen=True)
class Fenced:
    """What an erasure's fence did: the jobs it cancelled, which the erasure deletes
    (`dropped`), the jobs it scrubbed (`kept`), and the leases their runs may still send
    under."""

    dropped: list[UUID]
    kept: list[UUID]
    leases: list[float]


class _Indexed(NamedTuple):
    """A payload as stored, each memory id spelled as `scrub_memory` matches it, and its
    index rows: the user ids of its `users`, then each memory's namespace, user and id."""

    payload: dict[str, Any]
    users: list[str]
    memory_namespaces: list[str]
    memory_users: list[str]
    memory_ids: list[UUID]


def _encoded(value: Any) -> Any:
    if isinstance(value, str):
        if not value.isascii():
            value = as_valid_unicode(value)
        return value.replace("\x00", "?")
    if isinstance(value, Mapping):
        return {_encoded(k): _encoded(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_encoded(v) for v in value]
    return value


def encoded(payload: Mapping[str, Any]) -> dict[str, Any]:
    """A payload or summary as a job stores it: `?` for each NUL and lone surrogate in its
    content, the strings and map keys at any depth, which jsonb refuses. The user ids of
    `users` and the namespaces and users of `memories` are identity, never rewritten: a
    job naming one Postgres cannot store is refused, as the memory write refuses it, so its
    content is never kept under another user's name."""
    out: dict[str, Any] = {}
    for key, value in payload.items():
        if key == "users" and isinstance(value, Mapping):
            out[key] = {user: _encoded(part) for user, part in value.items()}
        elif key == "memories" and isinstance(value, Mapping):
            out[key] = {
                ns: {user: _encoded(ids) for user, ids in by_user.items()}
                if isinstance(by_user, Mapping)
                else by_user
                for ns, by_user in value.items()
            }
        else:
            out[_encoded(key)] = _encoded(value)
    return out


def _indexed(payload: Mapping[str, Any], user_id: str) -> _Indexed:
    """The payload as stored and its index rows. The job's own user (`user_id`, unless
    '-') is named in `users`, as an empty map when the job carries none of its content, so
    the user's erasure finds the job through `job_users`."""
    payload = encoded(payload)
    users = payload.get("users", {})
    memories = payload.get("memories", {})
    shaped = (
        isinstance(users, Mapping)
        and isinstance(memories, Mapping)
        and all(isinstance(by_user, Mapping) for by_user in memories.values())
        and all(
            isinstance(ids, Mapping) for by_user in memories.values() for ids in by_user.values()
        )
    )
    if not shaped:
        raise ValueError(
            "a job's users map user ids to content, and its memories map namespaces to user "
            "ids to memory ids to content"
        )
    if user_id != "-" and user_id not in users:
        users = payload["users"] = {**users, user_id: {}}
    spelled = {
        ns: {
            user: {str(UUID(str(mid))): part for mid, part in ids.items()}
            for user, ids in by_user.items()
        }
        for ns, by_user in memories.items()
    }
    named = [
        (ns, user, UUID(mid))
        for ns, by_user in spelled.items()
        for user, ids in by_user.items()
        for mid in ids
    ]
    # A memory has one user: under two, a redaction would scrub only one copy.
    if len({(ns, mid) for ns, _, mid in named}) < len(named):
        raise ValueError("a job names a memory under two users")
    if "memories" in payload:
        payload["memories"] = spelled
    return _Indexed(
        payload=payload,
        users=sorted(users),
        memory_namespaces=[ns for ns, _, _ in named],
        memory_users=[user for _, user, _ in named],
        memory_ids=[mid for _, _, mid in named],
    )


def _unstorable(job: NewJob, index: _Indexed) -> bool:
    """Whether Postgres cannot store the job's identity, or a user or namespace its payload
    names: written with `?` in its place, a request would run, and stay, outside that
    user's erasure."""
    named = (job.org, job.namespace, job.agent, job.user_id, job.session_id, job.fair_key)
    return pg.unstorable(
        (*named, job.serial_key or "", index.users, index.memory_namespaces, index.memory_users)
    )


def _checked(job: NewJob) -> _Indexed:
    """The job's payload indexed, or ValidationError when `_unstorable`."""
    index = _indexed(job.payload, job.user_id)
    if _unstorable(job, index):
        raise ValidationError(
            f"job {job.id}: its org, namespace, agent, user, session, keys or a user or "
            "namespace its payload names hold a NUL character or a lone surrogate, which "
            "Postgres cannot store"
        )
    return index


async def enqueue(
    org: str,
    kind: str,
    payload: Mapping[str, Any],
    *,
    namespace: str = "",
    agent: str = "-",
    user_id: str = "-",
    session_id: str = "-",
    summary: Mapping[str, Any] | None = None,
    job_id: UUID | None = None,
    dedup_key: str | None = None,
    fair_key: str = "",
    serial_key: str | None = None,
    delay_s: float = 0,
    conn: Any = None,
) -> UUID:
    """A ready job of `kind`, due `delay_s` from now, in `conn`'s transaction when given
    (the commit that causes it), else in one of its own. Returns its id, or with a
    `dedup_key` the id of the kind's job of that key no run has started, if one exists: that
    job does the work, and the caller's commit holds it until it ends. A job of a given
    `job_id` is inserted unless the org holds that id already, and either way the id is
    returned; it takes no `dedup_key`."""
    if job_id is not None and dedup_key is not None:
        raise ValueError("a job of a given id is deduplicated by its id, not a dedup key")
    new = NewJob(
        org,
        job_id or uuid4(),
        kind,
        payload,
        namespace=namespace,
        agent=agent,
        user_id=user_id,
        session_id=session_id,
        fair_key=fair_key,
        serial_key=serial_key,
        summary=summary or {},
        delay_s=delay_s,
    )
    if job_id is not None:
        await enqueue_many([new], conn=conn)
        return job_id
    args = _insert_args(new, _checked(new), dedup_key, delay_s)
    if conn is not None:
        return UUID(str(await conn.fetchval(_INSERT, *args)))
    async with pg.transaction() as own:
        return UUID(str(await own.fetchval(_INSERT, *args)))


def _insert_args(
    new: NewJob, index: _Indexed, dedup_key: str | None, seconds: float
) -> tuple[Any, ...]:
    """`_INSERT`'s or `_INSERT_HELD`'s arguments; `seconds` is the delay or the lease."""
    return (
        new.org,
        new.id,
        new.kind,
        new.namespace,
        new.agent,
        new.user_id,
        new.session_id,
        new.fair_key,
        new.serial_key,
        dedup_key,
        index.payload,
        encoded(new.summary),
        float(seconds),
        index.users,
        index.memory_namespaces,
        index.memory_users,
        index.memory_ids,
    )


async def enqueue_held(
    org: str,
    kind: str,
    payload: Mapping[str, Any],
    *,
    namespace: str = "",
    lease_s: float,
    conn: Any,
) -> Job:
    """A job of `kind` enqueued in `conn`'s transaction already running under a lease of
    `lease_s`, as a claim leaves it, for the writer to run once it commits."""
    new = NewJob(org, uuid4(), kind, payload, namespace=namespace)
    index = _checked(new)
    started = time.monotonic()
    row = await conn.fetchrow(_INSERT_HELD, *_insert_args(new, index, None, lease_s))
    return Job(
        org=org,
        id=new.id,
        kind=kind,
        namespace=namespace,
        payload=index.payload,
        attempts=1,
        token=1,
        created_at=row["created_at"],
        deadline=pg_lease.lease_deadline(lease_s, started),
    )


@dataclasses.dataclass(frozen=True)
class Spec:
    """A job a commit causes, which that commit enqueues (`enqueue_all`): what `enqueue`
    takes. It has no id: `enqueue` draws one, and nothing after the commit needs it."""

    org: str
    kind: str
    payload: Mapping[str, Any]
    namespace: str = ""
    dedup_key: str | None = None
    fair_key: str = ""
    delay_s: float = 0


async def enqueue_all(specs: Sequence[Spec], *, conn: Any) -> None:
    """Each job of `specs`, in `conn`'s transaction: the commit that causes them."""
    for s in specs:
        await enqueue(
            s.org,
            s.kind,
            s.payload,
            namespace=s.namespace,
            dedup_key=s.dedup_key,
            fair_key=s.fair_key,
            delay_s=s.delay_s,
            conn=conn,
        )


_BATCH = 1000  # not a setting: jobs bound into one statement, not a knob


def _bound(rows: Sequence[tuple[Carried, _Indexed]]) -> tuple[Any, ...]:
    """`_INSERT_MANY`'s arguments for `rows`, each with its payload indexed."""
    columns: list[list[Any]] = [[] for _ in range(18)]
    users: list[list[Any]] = [[], [], []]
    memories: list[list[Any]] = [[], [], [], [], []]
    for row, index in rows:
        job = row.job
        values: tuple[Any, ...] = (
            job.org,
            job.id,
            job.kind,
            job.namespace,
            job.agent,
            job.user_id,
            job.session_id,
            job.fair_key,
            job.serial_key,
            index.payload,
            encoded(job.summary),
            row.state,
            row.due_at,
            float(job.delay_s),
            row.attempts,
            _encoded(row.last_error),
            row.created_at,
            row.finished_at,
        )
        for column, value in zip(columns, values, strict=True):
            column.append(value)
        for user in index.users:
            for column, item in zip(users, (job.org, job.id, user), strict=True):
                column.append(item)
        named = zip(index.memory_namespaces, index.memory_users, index.memory_ids, strict=True)
        for ns, user, mid in named:
            for column, item in zip(memories, (job.org, job.id, ns, user, mid), strict=True):
                column.append(item)
    return (*columns, *users, *memories)


async def _insert_many(rows: Sequence[tuple[Carried, _Indexed]], conn: Any) -> int:
    """Insert `rows` in statements of `_BATCH` jobs, the first of each id given, in `conn`'s
    transaction or one of its own; returns how many the org did not hold already."""
    firsts: list[tuple[Carried, _Indexed]] = []
    seen: set[tuple[str, UUID]] = set()
    for row, index in rows:
        if (row.job.org, row.job.id) not in seen:
            seen.add((row.job.org, row.job.id))
            firsts.append((row, index))
    batches = [_bound(firsts[at : at + _BATCH]) for at in range(0, len(firsts), _BATCH)]
    if not batches:
        return 0
    if conn is None:
        async with pg.transaction() as own:
            return sum([int(await own.fetchval(_INSERT_MANY, *args)) for args in batches])
    return sum([int(await conn.fetchval(_INSERT_MANY, *args)) for args in batches])


async def enqueue_many(jobs: Sequence[NewJob], *, conn: Any = None) -> int:
    """Ready jobs of given ids, with their index rows, in one statement for each thousand,
    in `conn`'s transaction when given, else in one of its own. A job whose id the org
    holds already is left as it is. Returns how many were inserted. A job whose identity
    Postgres cannot store is a ValidationError, and nothing is inserted."""
    return await _insert_many([(Carried(job, "ready"), _checked(job)) for job in jobs], conn)


async def copy(conn: Any, rows: Sequence[Carried]) -> Copied:
    """A moved queue's rows at their ids, states, due times and enqueue times, in `conn`'s
    transaction (a one-time step's page). A row's error text, like its content, is stored
    with `?` for each NUL and lone surrogate. A row whose id the org holds already is left
    as it is, never replaced. A row whose identity Postgres cannot store, which a
    ClickHouse-only deployment may hold, is skipped and counted, so the step's page passes.
    A row whose state is not ready, failed or done is a ValueError: no run survives the
    move, and two running rows of one serial key would fail every boot on `jobs_serial`."""
    for row in rows:
        if row.state not in ("ready", "failed", "done"):
            raise ValueError(f"job {row.job.id}: a copied row is ready, failed or done")
    indexed = [(row, _indexed(row.job.payload, row.job.user_id)) for row in rows]
    kept = [(row, index) for row, index in indexed if not _unstorable(row.job, index)]
    return Copied(await _insert_many(kept, conn), len(rows) - len(kept))


def _taken(rows: Sequence[Any], kind: str, deadline: float) -> list[Job]:
    return [
        Job(
            org=r["org"],
            id=r["id"],
            kind=kind,
            namespace=r["namespace"],
            payload=r["payload"],
            attempts=int(r["attempts"]),
            token=int(r["token"]),
            created_at=r["created_at"],
            deadline=deadline,
            agent=r["agent"],
            user_id=r["user_id"],
            session_id=r["session_id"],
            summary=r["summary"],
        )
        for r in rows
    ]


async def _take(
    conn: Any, kind: str, picks: Sequence[Any], lease_s: float, started: float
) -> list[Job]:
    """Take the picked jobs (each pick's org, id and serial key), a serial one only under
    its key's advisory lock, so two claims never take two jobs of one key."""
    if not picks:
        return []
    keys = sorted({(p["org"], p["serial_key"]) for p in picks if p["serial_key"] is not None})
    held: list[Any] = []
    if keys:
        held = await conn.fetch(_TRY_KEYS, kind, [o for o, _ in keys], [k for _, k in keys])
    rows = await conn.fetch(
        _TAKE,
        kind,
        [p["org"] for p in picks],
        [p["id"] for p in picks],
        [h["o"] for h in held],
        [h["k"] for h in held],
        float(lease_s),
    )
    return _taken(rows, kind, pg_lease.lease_deadline(lease_s, started))


async def claim(
    kind: str,
    *,
    limit: int,
    lease_s: float,
    after: str | None = None,
    refused: Sequence[str] = (),
    org_only: str | None = None,
) -> tuple[str | None, list[Job]]:
    """Up to `limit` due jobs of `kind` of one org, each leased for `lease_s`: the first org
    past `after` (the org this caller served last, None at first) holding one, or past the
    last org, the first. Returns that org, which is the caller's next `after`, and the jobs
    it took; no org when none holds a due job. With `org_only`, that org's jobs alone. The
    `refused` orgs (`org_registry.work_refused`) and deleted ones are left out, each
    checked once."""
    started = time.monotonic()
    async with pg.transaction() as conn:
        org = None
        if org_only is not None:
            org = await conn.fetchval(_THIS_ORG, kind, list(refused), org_only)
            if org is None:
                return None, []
        elif after is not None:
            org = await conn.fetchval(_NEXT_ORG, kind, list(refused), after)
        if org is None:
            org = await conn.fetchval(_FIRST_ORG, kind, list(refused))
        if org is None:
            return None, []
        picks = await conn.fetch(_PICK, org, kind, limit * _CANDIDATES_PER_JOB, limit)
        return org, await _take(conn, kind, picks, lease_s, started)


async def claim_keys(
    kind: str,
    keys: Sequence[tuple[str, str]],
    *,
    limit: int,
    lease_s: float,
    refused: Sequence[str] = (),
) -> list[Job]:
    """Up to `limit` due jobs of the fairness keys named, (org, fair_key) pairs, each leased
    for `lease_s`, for a kind whose worker knows which keys it can serve now: a key it does
    not name is neither read nor claimed. One job a key, its first due by (created_at, id),
    and the keys' first jobs oldest first. A key whose serial key runs a job under a live
    lease is left out, and one whose running job's lease passed has that job taken again
    in place. A kind with a serial key gives all jobs of a fairness key the same one (the
    webhook kind: its webhook id). The `refused` orgs and deleted ones are left out. A kind
    `jobs_due_by_key` does not hold is a ValueError."""
    if kind not in _KEYED_KINDS:
        raise ValueError(f"claim_keys serves the kinds {_KEYED_KINDS}, not {kind!r}")
    if not keys:
        return []
    started = time.monotonic()
    orgs, fair_keys = [k[0] for k in keys], [k[1] for k in keys]
    async with pg.transaction() as conn:
        picks = await conn.fetch(_PICK_KEYS, kind, orgs, fair_keys, list(refused), int(limit))
        return await _take(conn, kind, picks, lease_s, started)


async def claim_ids(org: str, kind: str, ids: Sequence[UUID], *, lease_s: float) -> list[Job]:
    """The listed jobs of the org still due, each leased for `lease_s`, so an op and a
    worker never run one job at once: one another claim holds, or a later one of a serial
    key, is left out."""
    started = time.monotonic()
    async with pg.transaction() as conn:
        picks: list[Any] = []
        keys: set[str] = set()
        for pick in await conn.fetch(_PICK_IDS, org, kind, list(ids)):
            if pick["serial_key"] not in keys:
                if pick["serial_key"] is not None:
                    keys.add(pick["serial_key"])
                picks.append(pick)
        return await _take(conn, kind, picks, lease_s, started)


async def withdraw(org: str, kind: str, ids: Sequence[UUID]) -> int:
    """Jobs whose work landed elsewhere, in one transaction that first locks them in id
    order, as an erasure's fence does: the ready ones no run started deleted, and the rest
    cancelled, a running one keeping its lease until `sweep` of `cancelled` deletes it once
    quiet. A finished one is left as it is. Returns how many it deleted or cancelled."""
    async with pg.transaction() as conn:
        await conn.execute(_LOCK_WITHDRAWN, org, kind, list(ids))
        deleted = await conn.fetchval(_WITHDRAW_UNSTARTED, org, kind, list(ids))
        cancelled = await conn.fetchval(_WITHDRAW_STARTED, org, kind, list(ids))
    return int(deleted) + int(cancelled)


async def claim_spread(
    kind: str,
    *,
    limit: int,
    lease_s: float,
    after: str | None = None,
    refused: Sequence[str] = (),
) -> tuple[str | None, list[Job]]:
    """Up to `limit` due jobs of `kind` across many orgs in one statement, each leased for
    `lease_s`: the orgs holding one from the first past `after` (the last org this caller
    walked, None at first), up to `limit` of them, each giving its earliest due jobs up to
    an equal share. When no org past `after` holds one, a second statement starts from the
    first. Returns the last org walked, the caller's next `after`, and the jobs taken; no
    org when none holds a due job. Only jobs with no serial key are taken. The `refused`
    orgs (`org_registry.work_refused`) and deleted ones are left out."""
    started = time.monotonic()
    args = (kind, list(refused), int(limit), float(lease_s))
    rows = await pg.fetch(_SPREAD_NEXT, *args, after) if after is not None else []
    if not rows:
        rows = await pg.fetch(_SPREAD_FIRST, *args)
    if not rows:
        return None, []
    deadline = pg_lease.lease_deadline(lease_s, started)
    taken = _taken([r for r in rows if r["id"] is not None], kind, deadline)
    return rows[0]["last_org"], taken


def _batch(batch: Sequence[Job]) -> tuple[list[str], list[UUID], list[int]]:
    return [j.org for j in batch], [j.id for j in batch], [j.token for j in batch]


async def _fenced(sql: str, args: Sequence[Any], conn: Any) -> None:
    """One write of a held job, in `conn`'s transaction when given; JobLost when the run no
    longer holds the job."""
    if conn is not None:
        row = await conn.fetchrow(sql, *args)
    else:
        async with pg.transaction() as own:
            row = await own.fetchrow(sql, *args)
    if row is None:
        raise JobLost(f"job {args[1]} is no longer held under token {args[2]}")


async def renew(job: Job, lease_s: float, *, conn: Any = None) -> Job:
    """The job leased for `lease_s` from now, with its new deadline."""
    started = time.monotonic()
    await _fenced(_RENEW, (job.org, job.id, job.token, float(lease_s)), conn)
    return dataclasses.replace(job, deadline=pg_lease.lease_deadline(lease_s, started))


@dataclasses.dataclass
class Held:
    """A claimed job its run holds (`renewed`): `job` is the last renewal's, whose deadline
    bounds the run's effects outside Postgres. The writer of the job's end calls `stop`
    first."""

    job: Job
    lost: bool = False
    stopped: bool = False

    def stop(self) -> None:
        """Renew no more. Once the job has ended, a renewal would find it lost and cancel
        what the run still does after its end."""
        self.stopped = True


@asynccontextmanager
async def renewed(job: Job, lease_s: float) -> AsyncIterator[Held]:
    """Run the block with the job leased for `lease_s`, renewed every sixth of it. Once a
    renewal finds the job lost, or none lands within half the lease, the block is cancelled
    and JobLost raised: another claim, a cancel or an erasure has the job."""
    held = Held(job)
    body = asyncio.current_task()
    renewer = asyncio.create_task(_keep(held, lease_s, body), name=f"job {job.id}")
    try:
        yield held
    except asyncio.CancelledError:
        if held.lost and body is not None and body.uncancel() == 0:
            raise JobLost(f"job {job.id} was lost while its run was under way") from None
        raise
    finally:
        renewer.cancel()


def _left(held: Held, lease_s: float) -> float:
    """How long until the run is given up: half a lease after its last renewal, well before
    another claim can take the job."""
    return held.job.deadline - lease_s / 2 - time.monotonic()


async def _keep(held: Held, lease_s: float, body: asyncio.Task[Any] | None) -> None:
    pause = lease_s / 6
    while not held.stopped:
        await asyncio.sleep(max(0.0, min(pause, _left(held, lease_s))))
        left = _left(held, lease_s)  # read again: the run may have renewed the job itself
        if held.stopped or left <= 0:
            break
        try:
            # One try gets a twelfth of the lease, so a hung call leaves time for more.
            held.job = await asyncio.wait_for(renew(held.job, lease_s), min(left, lease_s / 12))
            pause = lease_s / 6
        except JobLost:
            break
        except Exception as e:  # noqa: BLE001 — an outage: try again until the cutoff
            log.warning("job %s: renewal failed: %s", held.job.id, error_summary(e))
            pause = lease_s / 12
    if held.stopped:  # the run ended the job: a renewal that found it ended is no loss
        return
    held.lost = True
    if body is not None:
        body.cancel()


async def save(
    job: Job,
    payload: Mapping[str, Any],
    *,
    summary: Mapping[str, Any] | None = None,
    conn: Any = None,
) -> Job:
    """The run's new payload, its users (the job's own user among them) and memories
    indexed again, and its new summary when given."""
    index = _indexed(payload, job.user_id)
    if pg.unstorable((index.users, index.memory_namespaces, index.memory_users)):
        raise ValidationError(
            f"job {job.id}: a user or namespace its payload names holds a NUL character or a "
            "lone surrogate, which Postgres cannot store"
        )
    stored = None if summary is None else encoded(summary)
    args = (
        job.org,
        job.id,
        job.token,
        index.payload,
        index.users,
        index.memory_namespaces,
        index.memory_users,
        index.memory_ids,
        stored,
    )
    await _fenced(_SAVE, args, conn)
    return dataclasses.replace(
        job, payload=index.payload, summary=job.summary if stored is None else stored
    )


async def complete(job: Job, *, conn: Any = None) -> None:
    """The job done; with `conn`, in the transaction that commits its effect."""
    await _fenced(_COMPLETE, (job.org, job.id, job.token), conn)


async def fail(
    job: Job, error: str, *, retry_after_s: float | None = None, conn: Any = None
) -> None:
    """The run failed with `error`: the job is ready again `retry_after_s` from now, or with
    none, failed for good. The error is stored with `?` for each NUL and lone surrogate,
    which a text column refuses."""
    error = _encoded(error)
    if retry_after_s is None:
        await _fenced(_FAIL, (job.org, job.id, job.token, error), conn)
    else:
        args = (job.org, job.id, job.token, error, float(retry_after_s))
        await _fenced(_RETRY, args, conn)


async def complete_many(batch: Sequence[Job], *, conn: Any = None) -> list[Job]:
    """`complete` for a batch in one statement, in `conn`'s transaction when given: each
    job still held under its token done. A job whose token moved (cancelled by an
    erasure's fence, or claimed again) is left as it is, and the others still end.
    Returns the jobs that ended."""
    if not batch:
        return []
    fetch = pg.fetch if conn is None else conn.fetch
    ended = {(r["org"], r["id"]) for r in await fetch(_COMPLETE_MANY, *_batch(batch))}
    return [job for job in batch if (job.org, job.id) in ended]


async def fail_many(batch: Sequence[Job], error: str, retry_after_s: Sequence[float]) -> int:
    """`fail` with a retry for a batch in one statement, each job ready again after its own
    delay (`retry_after_s`, in the batch's order), and one whose token moved left as it is.
    Returns how many were released."""
    if not batch:
        return 0
    orgs, ids, tokens = _batch(batch)
    delays = [float(d) for d in retry_after_s]
    status = await pg.execute(_RETRY_MANY, orgs, ids, tokens, error, delays)
    return int(status.rsplit(" ", 1)[-1])


async def backlog(kind: str, cap: int) -> tuple[int, float | None]:
    """The ready and running jobs of `kind`, counted up to `cap` + 1 so that more than `cap`
    says the count stopped, and the age in seconds (None for none) of the oldest of the jobs
    each org's claim takes first, over the first `cap` + 1 orgs, from its enqueue. Read
    through `jobs_due` alone, so finished jobs cost nothing."""
    row = await pg.fetchrow(_BACKLOG, kind, int(cap) + 1)
    oldest = row["oldest"]
    return int(row["pending"]), None if oldest is None else float(oldest)


async def cancel(org: str, job_id: UUID) -> bool:
    """Cancel a ready or running job, raising its token so its run writes nothing more;
    False when it had ended or is gone."""
    async with pg.transaction() as conn:
        return await conn.fetchval(_CANCEL, org, job_id) is not None


async def sweep(
    kind: str,
    keep_s: float,
    *,
    limit: int,
    after: datetime | None = None,
    states: Collection[str] = FINISHED,
) -> tuple[int, datetime | None]:
    """Delete up to `limit` jobs of `kind` in `states`, finished states only, that finished
    more than `keep_s` ago, oldest first from `after` (a retention sweep's cursor), except
    one a run may still send under; returns how many, and the latest finish deleted."""
    args = (*_finished_due_args(kind, keep_s, states, after), int(limit))
    row = await pg.fetchrow(_SWEEP_FINISHED, *args, *election_fence.fence_args())
    return int(row[0]), row[1]


async def finished_age(
    kind: str,
    keep_s: float,
    *,
    after: datetime | None = None,
    states: Collection[str] = FINISHED,
) -> float:
    """Seconds since the first job `sweep` would delete from `after` became deletable; 0
    for none (`server.workers.pg_sweep`'s due age)."""
    args = _finished_due_args(kind, keep_s, states, after)
    return float(await pg.fetchval(_FINISHED_AGE, *args) or 0)


def _finished_due_args(
    kind: str, keep_s: float, states: Collection[str], after: datetime | None
) -> tuple[Any, ...]:
    """`_FINISHED_DUE`'s arguments, which name finished states only: a ready or running job
    has no `finished_at`, and `sweep_enqueued` reaches it."""
    if not set(states) <= set(FINISHED):
        raise ValueError(f"only finished jobs are swept by when they finished: {sorted(states)}")
    return kind, pg.insert_bound_s(), list(states), float(keep_s), after


async def sweep_enqueued(
    kind: str, keep_s: float, *, limit: int, after: datetime | None = None
) -> tuple[int, datetime | None]:
    """Delete up to `limit` jobs of `kind` enqueued more than `keep_s` ago, whatever their
    state, oldest first from `after` (a retention sweep's cursor), for a kind kept for a
    time after its enqueue; returns how many, and the latest enqueue deleted. A job a run
    may still send under is left to a later pass."""
    args = (kind, pg.insert_bound_s(), float(keep_s), int(limit), after)
    row = await pg.fetchrow(_SWEEP_ENQUEUED, *args, *election_fence.fence_args())
    return int(row[0]), row[1]


class Candidate(NamedTuple):
    """A job a keyset sweep may delete, with the hash rows it holds (`received`)."""

    org: str
    id: UUID
    created_at: datetime
    received: int


class Swept(NamedTuple):
    """A job a keyset sweep deleted, with the hash rows it held and its payload, for what
    the kind keeps outside the database."""

    org: str
    id: UUID
    created_at: datetime
    received: int
    payload: dict[str, Any]


async def enqueued_candidates(
    kind: str, keep_s: float, *, after: datetime | None, limit: int
) -> list[Candidate]:
    """Up to `limit` jobs of `kind` enqueued more than `keep_s` ago that no run or upload
    may still send under, oldest first from `after` (a sweep's cursor), read with no lock:
    `delete_quiet` deletes those still quiet."""
    args = (kind, pg.insert_bound_s(), float(keep_s), after, int(limit))
    rows = await pg.fetch(_ENQUEUED_CANDIDATES, *args)
    return [Candidate(r["org"], r["id"], r["created_at"], int(r["received"])) for r in rows]


async def delete_quiet(kind: str, keep_s: float, keys: Sequence[Candidate]) -> list[Swept]:
    """Delete the candidates still of `kind`, enqueued more than `keep_s` ago and quiet, in
    one statement; returns those it deleted."""
    if not keys:
        return []
    args = (kind, pg.insert_bound_s(), float(keep_s), [k.org for k in keys], [k.id for k in keys])
    rows = await pg.fetch(_DELETE_QUIET, *args, *election_fence.fence_args())
    return [
        Swept(r["org"], r["id"], r["created_at"], int(r["received"]), dict(r["payload"]))
        for r in rows
    ]


async def enqueued_due_age(kind: str, keep_s: float, after: datetime | None) -> float:
    """Seconds since the first job of `kind` from `after` passed its retention; 0 for
    none."""
    return float(await pg.fetchval(_ENQUEUED_AGE, kind, float(keep_s), after) or 0)


async def sweep_expired(kind: str, keep_s: float, *, limit: int) -> int:
    """Delete up to `limit` jobs of `kind` whose payload's `expires_at` passed more than
    `keep_s` ago, whatever their state, oldest first, except one a run may still send
    under; returns how many."""
    args = (kind, pg.insert_bound_s(), float(keep_s), int(limit))
    return int(await pg.fetchval(_SWEEP_EXPIRED, *args, *election_fence.fence_args()) or 0)


async def erase_finished(
    org: str,
    *,
    namespaces: Sequence[str] | None = None,
    user_id: str | None = None,
    limit: int = 1000,
) -> int:
    """An erasure's first phase: the finished jobs it deletes whole that no run can still
    send under (the namespaces' own, or the user's naming no other user), `limit` at a
    time, each batch in a transaction of its own, until one deletes fewer. The fence then
    locks only what is left: open jobs, jobs finished since or too recently, jobs another
    transaction held, and the jobs it scrubs. Returns how many it deleted."""
    scope: list[str] | str
    if user_id is None:
        sql, scope = _ERASE_FINISHED_NAMESPACES, list(namespaces or [])
    else:
        sql, scope = _ERASE_FINISHED_USER, user_id
    deleted = 0
    while True:
        batch = int(await pg.fetchval(sql, org, pg.insert_bound_s(), scope, int(limit)) or 0)
        deleted += batch
        if batch < limit:
            return deleted


async def _fence(conn: Any, org: str, locked: Sequence[Any], scrub: str, part: Any) -> Fenced:
    """Cancel the locked jobs the erasure deletes, and scrub `part` (`scrub`'s third
    argument) from the rest, each with its token raised."""
    dropped = [r["id"] for r in locked if r["dropped"]]
    kept = [r["id"] for r in locked if not r["dropped"]]
    if dropped:
        await conn.execute(_FENCE_DROPPED, org, dropped)
    if kept:
        await conn.execute(scrub, org, kept, part)
    leases = [float(r["left_s"]) for r in locked if r["left_s"] is not None]
    return Fenced(dropped=dropped, kept=kept, leases=leases)


async def fence_namespaces(conn: Any, org: str, namespaces: Sequence[str]) -> Fenced:
    """An erasure's first transaction over the namespaces: their own jobs cancelled, and
    their memories' content scrubbed from the jobs of other namespaces naming them."""
    locked = await conn.fetch(_LOCK_NAMESPACES, org, list(namespaces))
    return await _fence(conn, org, locked, _SCRUB_NAMESPACES, list(namespaces))


async def fence_user(conn: Any, org: str, user_id: str) -> Fenced:
    """An erasure's first transaction over the user: the jobs naming only the user
    cancelled, and the user's content and memories scrubbed from the jobs naming others
    too."""
    locked = await conn.fetch(_LOCK_USER, org, user_id)
    return await _fence(conn, org, locked, _SCRUB_USER, user_id)


async def erase_fenced(
    conn: Any,
    org: str,
    fenced: Fenced,
    *,
    namespaces: Sequence[str] | None = None,
    user_id: str | None = None,
) -> int:
    """An erasure's second transaction, once the fenced runs can no longer send: the jobs
    the fence cancelled deleted, and the index rows of the namespaces or the user deleted
    from the jobs it scrubbed whose payloads no longer hold what they name. Returns the
    rows deleted."""
    await conn.execute(_LOCK_FENCED, org, fenced.dropped + fenced.kept)
    deleted = await conn.fetchval(_DELETE_DROPPED, org, fenced.dropped)
    if not fenced.kept:
        return int(deleted)
    if user_id is None:
        unindexed = await conn.fetchval(
            _UNINDEX_NAMESPACES, org, fenced.kept, list(namespaces or [])
        )
    else:
        unindexed = await conn.fetchval(_UNINDEX_USER, org, fenced.kept, user_id)
    return int(deleted) + int(unindexed)


async def scrub_memory(conn: Any, org: str, namespace: str, memory_id: UUID) -> list[float]:
    """Redaction: the memory's content scrubbed from every job naming it, in `conn`'s
    transaction, each token raised. Returns the leases their runs may still send the old
    text under."""
    return await scrub_memories(conn, org, [(namespace, memory_id)])


async def scrub_memories(conn: Any, org: str, pairs: Sequence[tuple[str, UUID]]) -> list[float]:
    """`scrub_memory` for many (namespace, memory id) pairs in one statement: each job
    naming any of them locked once and scrubbed of all of them. Returns the leases."""
    if not pairs:
        return []
    rows = await conn.fetch(
        _SCRUB_MEMORIES, org, [ns for ns, _ in pairs], [mid for _, mid in pairs]
    )
    return [float(r["left_s"]) for r in rows if r["left_s"] is not None]


async def fence_ids(org: str, kind: str, ids: Sequence[UUID]) -> list[float]:
    """An erasure's fence over jobs of `kind` it found by id through what they name
    elsewhere: each cancelled, its token raised, so no run starts on it and a run in flight
    writes nothing more. Returns the leases those runs may still send under, which the
    erasure waits out before it deletes their effects and then the jobs (`delete_ids`)."""
    async with pg.transaction() as conn:
        rows = await conn.fetch(_FENCE_IDS, org, kind, list(ids))
    return [float(r["left_s"]) for r in rows if r["left_s"] is not None]


async def fence_thread(conn: Any, org: str, kind: str, namespace: str, thread_id: str) -> Fenced:
    """A thread's erasure fence over the jobs of `kind` naming it, in `conn`'s transaction:
    each ready or running one cancelled, its token raised, so no run starts on it and a run
    in flight writes nothing more (`dropped`, which the erasure deletes once their leases
    passed, `delete_ids`). The leases are theirs and those of the jobs that ended with a
    send in flight, cancelled by another erasure or failed, whose send may still land
    until then; this fence leaves those jobs as they are. A done job is left too: its send
    landed before it ended."""
    rows = await conn.fetch(_FENCE_THREAD, org, kind, namespace, thread_id, pg.insert_bound_s())
    return Fenced(
        dropped=[r["id"] for r in rows if r["live"]],
        kept=[],
        leases=[float(r["left_s"]) for r in rows if r["left_s"] is not None],
    )


async def delete_ids(org: str, kind: str, ids: Sequence[UUID]) -> int:
    """Delete the jobs of `kind` by id, once `fence_ids` fenced them and their leases
    passed; returns how many."""
    return int(await pg.fetchval(_DELETE_IDS, org, kind, list(ids)) or 0)
