"""The Postgres statements both deletions of memories share: an erasure's page
(`server/erasure/store/steps_pg.py`) and the purge of mined decisions
(`server/memory/store/pg_memory.py::delete_pg_memory_keys`). A follower table added here
reaches both, and both keep their evidence alike. Pure: statement text only."""

from __future__ import annotations

from typing import Final

# The tables whose rows leave with their memories' revisions: each has the columns a
# deletion's predicate on the revisions reads.
FOLLOWERS: Final = ("memory_journal", "memory_vector_stage", "memory_redactions")


def delete_followers_sql(where_r: str) -> str:
    """The statement deleting the rows of `FOLLOWERS` that `where_r` (aliased `r.`)
    selects: how many it removed."""
    deletes = ", ".join(
        f"gone_{t} AS (DELETE FROM loom.{t} r WHERE {where_r} RETURNING 1)" for t in FOLLOWERS
    )
    counts = " + ".join(f"(SELECT count(*) FROM gone_{t})" for t in FOLLOWERS)
    return f"WITH {deletes} SELECT {counts}"


# The content keys of the deleted memories ($2 namespaces, $3 ids) that no head or revision
# holds any more, a shared head included: a pair's rows of another identity, which a user's
# page leaves, keep theirs, and a live shared head keeps the key its row may be sealed
# under. `NOT EXISTS` is safe for both callers because each keeps every write of its pairs
# out until its commit: the erasure page by its exclusive refusal locks, the decision purge
# by the rule-256 fence and its `FOR UPDATE` head locks. A journal row goes with its
# revision.
DELETE_CONTENT_KEYS_SQL: Final = (
    "DELETE FROM loom.content_keys k USING unnest($2::text[], $3::uuid[]) AS p(namespace, id) "
    "WHERE k.org = $1 AND k.namespace = p.namespace AND k.key_id = p.id "
    "AND NOT EXISTS (SELECT 1 FROM loom.memory_current c WHERE c.org = $1 "
    "AND c.memory_id = p.id AND c.namespace = p.namespace) "
    "AND NOT EXISTS (SELECT 1 FROM loom.memory_revisions r WHERE r.org = $1 "
    "AND r.memory_id = p.id AND r.namespace = p.namespace) "
    "AND NOT EXISTS (SELECT 1 FROM loom.shared_current s WHERE s.org = $1 "
    "AND s.memory_id = p.id AND s.namespace = p.namespace)"
)


# The CTE deleting the unconfirmed markers of the revisions `gone` removed
# (`server.core.unconfirmed`): a marker names its revision's row, which is gone.
UNMARKED_CTE: Final = (
    "unmarked AS (DELETE FROM loom.memory_unconfirmed u USING gone "
    "  WHERE (u.org, u.namespace, u.seq) = (gone.org, gone.namespace, gone.seq))"
)


def evidence_cte(quiet_at: str = "now()") -> str:
    """The CTE keeping each id `gone` removed as deletion evidence, with `quiet_at`: when
    no publisher of what it removed can still land a row. Each column keeps the later of
    what is stored and what this statement stamps, so the heads' statement never moves
    the revisions' back, and an id erased again later restarts its evidence."""
    return (
        "evidence AS (INSERT INTO loom.erased_memories AS e (org, namespace, memory_id, "
        f"quiet_at) SELECT DISTINCT org, namespace, memory_id, {quiet_at} FROM gone "
        "ON CONFLICT (org, namespace, memory_id) DO UPDATE SET "
        "erased_at = GREATEST(e.erased_at, EXCLUDED.erased_at), "
        "quiet_at = GREATEST(e.quiet_at, EXCLUDED.quiet_at) "
        "WHERE e.erased_at < EXCLUDED.erased_at OR e.quiet_at < EXCLUDED.quiet_at)"
    )
