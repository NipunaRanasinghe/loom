"""The conversation message heads and their projection after a restore, run by `loom
reconcile` once the erasures ran again, with every server and worker stopped
(docs/operations/backup-and-recovery.md). A write after the point is one whose version,
or tombstone, is at or after `since`: the point less the reconcile's margin.

After a Postgres restore the projection holds what the restored heads lost. Each key's
latest projection version from `since` goes back into its head when newer, except an
unclaimed tombstone, whose only copy is the projection: the restored head of such a key
goes, unless it holds a release, which takes the tombstone. Then every head the
projection lacks is sent, and the unclaimed tombstone heads go as a landed publication's
do.

After a ClickHouse restore the summaries, the turns and the projection rewound apart from
the heads. In order: a compaction whose summary the restore lost is taken back (its
projection tombstones deleted, its claimed and released heads untombstoned, the others
deleted), so its turns are live again as in ClickHouse-only; in each namespace a publication
landed in from `since`, every summary ClickHouse holds gets its tombstones again on every
turn it names that holds neither a tombstone nor a head; every head is sent again; a head
after the point writes its saved state onto its turn's embedding rows again, which rewound
with ClickHouse; and a release after the point removes the turn's unsaved rows again, up to
the release's `ts`, as the removing unsave did.

A landing deletes a tombstone's head only after it marked the namespace in
`loom.conversation_marks`, which a ClickHouse restore leaves. A send that keeps failing
retries for as long as it takes, so a tombstone can land long after its compaction: the
namespaces marked from `since` bound the summaries read, not when the compaction ran.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

from server.core import pg
from server.core.ch import sequential_reads
from server.core.ch_params import chunks
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.knowledge.app import state_publish
from server.knowledge.store import conversations as conversation_store
from server.knowledge.store import pg_conversation_states as states
from server.settings import settings
from server.workers import pg_publish_jobs

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_EMBEDDINGS = "loom.conversation_embeddings"
_FIELDS = (
    "org, namespace, thread_id, agent, msg_id, user_id, is_saved, saved_at, tombstoned_at, "
    "summary_msg_id, ts, version"
)
_KEY_TYPE = "Tuple(String, String, String, String)"

# The orgs a restore goes through: those with a projection row.
_ORGS = "SELECT org FROM loom.conversation_states GROUP BY org"
# Each of an org's keys' latest projection version from `since`, a page past `after` in
# key order.
_LATEST = f"""
SELECT {_FIELDS} FROM loom.conversation_states
WHERE org = {{org:String}} AND version >= {{since:UInt64}}
  AND (namespace, thread_id, agent, msg_id) > {{after:{_KEY_TYPE}}}
ORDER BY namespace, thread_id, agent, msg_id, version DESC
LIMIT 1 BY namespace, thread_id, agent, msg_id
LIMIT {{limit:UInt32}}
"""
_PROJECTED = """
SELECT org, namespace, thread_id, agent, msg_id, version FROM loom.conversation_states
WHERE (org, namespace, thread_id, agent, msg_id, version)
    IN {sent:Array(Tuple(String, String, String, String, String, UInt64))}
"""
_COMPACTED = """
SELECT DISTINCT namespace, thread_id, agent, msg_id, summary_msg_id
FROM loom.conversation_states
WHERE org = {org:String} AND tombstoned_at >= {since:DateTime} AND summary_msg_id != ''
"""
_SUMMARIES_HELD = """
SELECT DISTINCT thread_id, agent, msg_id FROM loom.conversations
WHERE org = {org:String} AND namespace = {ns:String}
  AND (thread_id, agent, msg_id) IN {keys:Array(Tuple(String, String, String))}
"""
_UNDO = """
DELETE FROM loom.conversation_states
WHERE (org, namespace, thread_id, agent, msg_id, summary_msg_id)
    IN {rows:Array(Tuple(String, String, String, String, String, String))}
  AND tombstoned_at IS NOT NULL
SETTINGS lightweight_deletes_sync = 2
"""
# Each turn the namespace's summaries name, with the least summary msg_id naming it, a page
# past `after` in key order.
_SUMMARIZED = """
SELECT thread_id, agent, turn, msg_id AS summary FROM loom.conversations
ARRAY JOIN JSONExtract(metadata, 'compacted_from', 'Array(String)') AS turn
PREWHERE role = 'system'
WHERE org = {org:String} AND namespace = {ns:String}
  AND (thread_id, agent, turn) > {after:Tuple(String, String, String)}
ORDER BY thread_id, agent, turn, summary
LIMIT 1 BY thread_id, agent, turn
LIMIT {limit:UInt32}
"""
# The turns of `keys` ClickHouse holds unstamped, with their newest ts.
_TURNS = """
SELECT thread_id, agent, msg_id, max(ts) AS ts FROM loom.conversations
WHERE org = {org:String} AND namespace = {ns:String}
  AND (thread_id, agent, msg_id) IN {keys:Array(Tuple(String, String, String))}
GROUP BY thread_id, agent, msg_id HAVING countIf(tombstoned_at IS NOT NULL) = 0
"""
# The keys of `keys` whose latest projection version is a tombstone.
_PROJECTED_TOMBSTONES = """
SELECT thread_id, agent, msg_id FROM loom.conversation_states
WHERE org = {org:String} AND namespace = {ns:String}
  AND (thread_id, agent, msg_id) IN {keys:Array(Tuple(String, String, String))}
GROUP BY thread_id, agent, msg_id HAVING argMax(tombstoned_at IS NOT NULL, version)
"""
_REMOVE_RELEASED = """
DELETE FROM loom.conversations
WHERE org = {org:String} AND namespace = {ns:String} AND agent = {agent:String}
  AND thread_id = {tid:String} AND msg_id = {mid:String}
  AND user_id IN ('-', '', {uid:String}) AND ts <= {ts:DateTime64(3, 'UTC')}
SETTINGS lightweight_deletes_sync = 2
"""


@dataclass
class Reconciled:
    written: int = 0  # heads written back from the projection
    deleted: int = 0  # heads deleted: landed unclaimed tombstones, superseded heads
    sent: int = 0  # heads sent to the projection
    undone: int = 0  # tombstones of compactions whose summary the restore lost
    tombstoned: int = 0  # turns of held summaries tombstoned again
    released: int = 0  # releases after the point run again
    resaved: int = 0  # saved states after the point written onto the embeddings again

    @property
    def rows(self) -> int:
        return (
            self.written + self.deleted + self.sent + self.undone + self.tombstoned + self.released
        )

    def line(self) -> str:
        return (
            f"conversation states: {self.written} written back, {self.sent} sent, "
            f"{self.deleted} deleted, {self.undone} compaction tombstones taken back, "
            f"{self.tombstoned} turns tombstoned again, {self.released} releases run again, "
            f"{self.resaved} saved states written onto embeddings again"
        )


def _aware(at: datetime | None) -> datetime | None:
    if at is None:
        return None
    return at.replace(tzinfo=UTC) if at.tzinfo is None else at


def _projected_head(row: dict[str, Any]) -> states.Head:
    """A projection row as a head; the projection carries no `released_by`."""
    return states.Head(
        org=str(row["org"]),
        namespace=str(row["namespace"]),
        thread_id=str(row["thread_id"]),
        agent=str(row["agent"]),
        msg_id=str(row["msg_id"]),
        user_id=str(row["user_id"]),
        is_saved=bool(row["is_saved"]),
        saved_at=_aware(row["saved_at"]),
        tombstoned_at=_aware(row["tombstoned_at"]),
        summary_msg_id=str(row["summary_msg_id"]),
        released_by="",
        released_ts=None,
        ts=_aware(row["ts"]) or _EPOCH,
        version=int(row["version"]),
    )


def _full(head: states.Head) -> states.FullKey:
    return head.org, head.namespace, *head.key


def _sent(head: states.Head) -> states.Sent:
    return *_full(head), head.version


def _unclaimed_tombstone(head: states.Head) -> bool:
    return head.tombstoned_at is not None and head.user_id == "-"


def _released(head: states.Head | None) -> bool:
    return head is not None and head.released_by != ""


async def reconcile(
    ch: Any, restored: Literal["postgres", "clickhouse"], since: datetime
) -> Reconciled:
    """Bring the heads and the projection together after `restored` was restored."""
    since = since if since.tzinfo else since.replace(tzinfo=UTC)
    since_us = (since - _EPOCH) // timedelta(microseconds=1)
    out = Reconciled()
    if restored == "postgres":
        for org in await _orgs(ch):
            await _write_back(ch, org, since_us, out)
        await _send(ch, out, missing_only=True)
        return out
    compacted: dict[str, list[states.Head]] = defaultdict(list)
    for head in await states.compacted_since(since):
        compacted[head.org].append(head)
    for org in sorted({*await _orgs(ch), *compacted}):
        await _undo_lost_compactions(ch, org, compacted[org], since, out)
    await _tombstone_held_summaries(ch, since, out)
    await _send(ch, out, missing_only=False, since=since_us)
    return out


async def _orgs(ch: Any) -> list[str]:
    with sequential_reads():
        return sorted(str(r["org"]) for r in await ch.query_all(_ORGS))


async def _write_back(ch: Any, org: str, since_us: int, out: Reconciled) -> None:
    """Each of the org's keys' latest projection version from `since_us` into its head."""
    batch = settings.pg_publish_insert_rows
    after = ("", "", "", "")
    while True:
        with sequential_reads():
            rows = await ch.query_all(
                _LATEST,
                params={"org": org, "since": since_us, "after": after, "limit": batch},
            )
        latest = [_projected_head(r) for r in rows]
        if not latest:
            return
        heads = await states.read_by_keys([(h.org, h.namespace, h.key) for h in latest])
        # The projection is an unclaimed tombstone's only copy: its restored head goes,
        # unless it holds a release, which takes the tombstone as a landing leaves it.
        gone, newer = [], []
        for h in latest:
            restored = heads.get((h.org, h.namespace, h.key))
            if _unclaimed_tombstone(h) and not _released(restored):
                if restored is not None:
                    gone.append(_full(h))
            elif not pg.unstorable(_full(h)):
                newer.append(h)
        async with pg.transaction() as conn:
            out.deleted += await states.delete_keys(conn, gone)
            out.written += await states.write_back(conn, newer)
        if len(latest) < batch:
            return
        after = _full(latest[-1])[1:]


async def _projected(ch: Any, heads: Sequence[states.Head]) -> set[states.Sent]:
    """Those of the heads' versions the projection holds."""
    found: set[states.Sent] = set()
    with sequential_reads():
        for part in chunks([_sent(h) for h in heads]):
            for r in await ch.query_all(_PROJECTED, params={"sent": part}):
                found.add(
                    (
                        r["org"],
                        r["namespace"],
                        r["thread_id"],
                        r["agent"],
                        r["msg_id"],
                        int(r["version"]),
                    )
                )
    return found


async def _send(ch: Any, out: Reconciled, *, missing_only: bool, since: int | None = None) -> None:
    """Send every head, or each one at a version the projection lacks, then delete the
    unclaimed tombstone heads that hold no release, which the projection now holds. A
    head written from `since` writes its saved state onto its turn's embedding rows
    again, and a release from `since` removes its turn's unsaved rows again."""
    batch = settings.pg_publish_insert_rows
    after: states.FullKey | None = None
    while heads := await states.page(after, batch):
        send = list(heads)
        if missing_only:
            held = await _projected(ch, heads)
            send = [h for h in heads if _sent(h) not in held]
        await pg_publish_jobs.insert(
            state_publish.PROJECTION, [state_publish.head_row(h) for h in send]
        )
        # As every sender marks: a later ClickHouse restore reads the summaries of the
        # namespaces whose tombstones landed after its point.
        await states.mark({(h.org, h.namespace) for h in send})
        out.sent += len(send)
        async with pg.transaction() as conn:
            landed = [_sent(h) for h in heads if _unclaimed_tombstone(h)]
            out.deleted += await states.delete_landed(conn, landed)
        if since is not None:
            for head in heads:
                if head.version < since:
                    continue
                if head.released_ts is not None:
                    await _remove_released(ch, head)
                    out.released += 1
                elif head.user_id not in ("-", ""):
                    await _resave_embeddings(ch, head)
                    out.resaved += 1
        after = _full(heads[-1])


async def _remove_released(ch: Any, head: states.Head) -> None:
    """Run a head's removing unsave again: the turn's rows nobody else owns, up to the
    release's `ts`, and its vector, retired and unsaved."""
    await ch.execute(
        _REMOVE_RELEASED,
        params={
            "org": head.org,
            "ns": head.namespace,
            "agent": head.agent,
            "tid": head.thread_id,
            "mid": head.msg_id,
            "uid": head.released_by,
            "ts": to_naive_utc(head.released_ts),
        },
    )
    await conversation_store.unsave_message(
        _EMBEDDINGS,
        *_turn(head),
        user_id=head.released_by,
        remove=True,
        when=naive_utc_now(),
        ch=ch,
    )


def _turn(head: states.Head) -> tuple[str, str, str, str, str]:
    """The head's turn as the conversations store names it."""
    return head.org, head.namespace, head.agent, head.thread_id, head.msg_id


async def _resave_embeddings(ch: Any, head: states.Head) -> None:
    """Write a head's saved state onto its turn's embedding rows again, as its saves and
    unsaves after the point wrote it: claimed by the saver, then cleared when the head
    holds the claim a flag-clearing unsave kept."""
    saved_at = to_naive_utc(head.saved_at) if head.saved_at else None
    await conversation_store.mark_message_saved(
        _EMBEDDINGS, *_turn(head), user_id=head.user_id, at=saved_at, ch=ch
    )
    if not head.is_saved:
        await conversation_store.unsave_message(
            _EMBEDDINGS,
            *_turn(head),
            user_id=head.user_id,
            remove=False,
            when=naive_utc_now(),
            ch=ch,
        )


async def _undo_lost_compactions(
    ch: Any, org: str, heads: list[states.Head], since: datetime, out: Reconciled
) -> None:
    """Take back each of the org's compactions from `since`, its tombstone `heads` and its
    projection rows, whose summary loom.conversations lost."""
    # (org, namespace, thread_id, agent, summary_msg_id) -> the keys it tombstoned
    tombstoned: dict[tuple[str, str, str, str, str], set[states.FullKey]] = defaultdict(set)
    for head in heads:
        tombstoned[(*_full(head)[:4], head.summary_msg_id)].add(_full(head))
    with sequential_reads():
        rows = await ch.query_all(_COMPACTED, params={"org": org, "since": to_naive_utc(since)})
    for r in rows:
        key = (org, r["namespace"], r["thread_id"], r["agent"], r["msg_id"])
        tombstoned[(*key[:4], r["summary_msg_id"])].add(key)
    by_namespace: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
    for _, ns, thread_id, agent, summary in tombstoned:
        by_namespace[ns].append((thread_id, agent, summary))
    lost: list[tuple[str, str, str, str, str]] = []
    for ns, summaries in sorted(by_namespace.items()):
        for part in chunks(sorted(summaries)):
            with sequential_reads():
                held = await ch.query_all(
                    _SUMMARIES_HELD, params={"org": org, "ns": ns, "keys": part}
                )
            found = {(r["thread_id"], r["agent"], r["msg_id"]) for r in held}
            lost += [(org, ns, *s) for s in part if s not in found]
    if not lost:
        return
    undone = [(*key, s[4]) for s in lost for key in sorted(tombstoned[s])]
    for rows in chunks(undone):
        await ch.execute(_UNDO, params={"rows": rows})
    async with pg.transaction() as conn:
        for s in lost:
            await states.undo_compaction(conn, tombstoned[s], s[4])
    out.undone += len(undone)


async def _tombstone_held_summaries(ch: Any, since: datetime, out: Reconciled) -> None:
    """Tombstone again, under its summary, each turn that holds no tombstone and no head and
    that a summary names in a namespace marked from `since` (less the second a mark may
    skip), a page of namespaces and of turns at a time."""
    batch = settings.pg_publish_insert_rows
    after = ("", "")
    while marked := await states.marked_since(since - timedelta(seconds=1), after, batch):
        for org, ns in marked:
            out.tombstoned += await _tombstone_namespace(ch, org, ns, batch)
        after = marked[-1]


async def _tombstone_namespace(ch: Any, org: str, ns: str, batch: int) -> int:
    """Tombstone again the turns the namespace's summaries name, `batch` turns a page;
    returns how many heads changed."""
    changed = 0
    after = ("", "", "")
    while True:
        params = {"org": org, "ns": ns, "after": after, "limit": batch}
        with sequential_reads():
            rows = await ch.query_all(_SUMMARIZED, params=params)
        summary_of = {
            (str(r["thread_id"]), str(r["agent"]), str(r["turn"])): str(r["summary"]) for r in rows
        }
        changed += await _tombstone_turns(ch, org, ns, summary_of)
        if len(rows) < batch:
            return changed
        after = (str(rows[-1]["thread_id"]), str(rows[-1]["agent"]), str(rows[-1]["turn"]))


async def _tombstone_turns(
    ch: Any, org: str, ns: str, summary_of: dict[tuple[str, str, str], str]
) -> int:
    """Tombstone the turns of `summary_of` ClickHouse holds that nothing tombstoned yet and
    that hold no head; returns how many heads changed."""
    changed = 0
    for part in chunks(sorted(summary_of)):
        params = {"org": org, "ns": ns, "keys": part}
        with sequential_reads():
            turns = {
                (r["thread_id"], r["agent"], r["msg_id"]): r["ts"]
                for r in await ch.query_all(_TURNS, params=params)
            }
            done = {
                (r["thread_id"], r["agent"], r["msg_id"])
                for r in await ch.query_all(_PROJECTED_TOMBSTONES, params=params)
            }
        # A turn with a head is not one whose landed tombstone the restore lost: only a
        # restore takes a tombstone off a head, and a head whose turn keeps rows is deleted
        # only once its tombstone landed (`delete_landed`, the releaser's erasure). So an
        # untombstoned head means the compaction skipped the turn because it was saved; a
        # tombstoned one is sent again below.
        bare = [k for k in turns if k not in done and not pg.unstorable(k)]
        heads_of = await states.read_by_keys([(org, ns, k) for k in bare])
        by_summary: dict[str, list[tuple[str, str, str, datetime]]] = defaultdict(list)
        for key in bare:
            if (org, ns, key) not in heads_of:
                by_summary[summary_of[key]].append((*key, _aware(turns[key]) or _EPOCH))
        now = naive_utc_now()
        heads: list[states.Head] = []
        async with pg.transaction() as conn:
            for summary, keys in sorted(by_summary.items()):
                heads += await states.upsert_tombstones(
                    conn, org, ns, keys, at=now.replace(tzinfo=UTC), summary_msg_id=summary
                )
        threads: dict[tuple[str, str], list[str]] = defaultdict(list)
        for head in heads:
            threads[(head.thread_id, head.agent)].append(head.msg_id)
        for (thread_id, agent), msg_ids in sorted(threads.items()):
            await conversation_store.tombstone_embeddings(
                org, ns, agent, thread_id, msg_ids=msg_ids, when=now, ch=ch
            )
        changed += len(heads)
    return changed
