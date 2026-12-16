"""Shared heads under the Postgres authority, against Postgres, on a database of the test's
own (LOOM_PG_DSN): an erasure page removes a namespace's heads and a user's, their sources
with them, scrubs every pending version of those heads out of its `shared.publish` job and
lists them for the ClickHouse steps; the user's jobs fence cancels a pending version of a
key that moved on to another user; the residue census counts heads by namespace and by
user; a user page takes a summary its memories fed with the summary's shared copies; a
redaction scrubs the head holding the redacted version's copy, a sealed one too, and queues
a job of every head the key's entry names, and its scrub of the memory empties a pending
copy (server/memory/store/pg_shared.py, server/erasure/store/steps_pg.py)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest

from server.core import jobs, pg
from server.erasure.store import mutations, pg_ledger, steps_pg
from server.memory.domain.content_keys import SEALED, seal_row
from server.memory.domain.redaction_lineage import REDACTED_VALUE
from server.memory.store import pg_shared
from server.memory.store.rows import SHARED_PERSISTED_COLS, version_over
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

PROMOTED = datetime(2026, 1, 1)


def _entry(user: str, key: str = "k", ns: str = "n") -> str:
    return f"o/{ns}/agent/{user}/-/{key}"


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")

        async def no_history(*a: Any, **k: Any) -> None:
            pass  # a shared head has no memory revision to capture

        monkeypatch.setattr(steps_pg, "_capture_history", no_history)
        try:
            yield target
        finally:
            await pg.close_pool()


def _row(ns: str, key: str, version: int, entries: list[str], **over: Any) -> dict[str, Any]:
    row: dict[str, Any] = dict.fromkeys(SHARED_PERSISTED_COLS, "")
    row.update(
        org="o",
        namespace=ns,
        memory_key=key,
        value=f"value of {key}",
        memory_type="fact",
        confidence=0.9,
        promoted_from=entries,
        promoted_from_candidate_id=None,
        promoted_at=PROMOTED,
        reversible_until=None,
        superseded_by=None,
        tombstoned_at=None,
        version=version,
    )
    row.update(over)
    return row


async def _head(
    ns: str,
    key: str,
    version: int,
    sources: Mapping[str, UUID | None],
    *,
    sha: str = "sha",
    content_key: bytes | None = None,
    **over: Any,
) -> UUID:
    """A head and its sources as a promote commits them, its row sealed under
    `content_key` when one is given; its memory id."""
    mid = uuid4()
    row = pg_shared.encode_row(_row(ns, key, version, list(sources), **over))
    if content_key is not None:
        row = seal_row(row, content_key)
        await pg.execute(
            "INSERT INTO loom.content_keys (org, namespace, key_id, key) VALUES ('o', $1, $2, $3)",
            ns,
            mid,
            content_key,
        )
    await pg.execute(
        "INSERT INTO loom.shared_current (org, namespace, memory_key, memory_id, version, "
        "content_sha256, row, actor, source_class, updated_at) "
        "VALUES ('o', $1, $2, $3, $4, $5, $6, 'agent', 'user', now())",
        ns,
        key,
        mid,
        version,
        sha,
        row,
    )
    for entry, source_id in sources.items():
        await pg.execute(
            "INSERT INTO loom.shared_sources (org, user_id, namespace, memory_key, entry, "
            "source_id) VALUES ('o', $1, $2, $3, $4, $5)",
            pg_shared.entry_user(entry),
            ns,
            key,
            entry,
            source_id,
        )
    return mid


async def _job(ns: str, head: UUID, row: dict[str, Any], sources: Mapping[str, UUID]) -> UUID:
    payload = pg_shared.job_payload(ns, head, row, sources=sources)
    return await jobs.enqueue("o", pg_shared.KIND, payload, namespace=ns)


async def _sendable(job_id: UUID) -> pg_shared.Version | None:
    row = await pg.fetchrow(
        "SELECT org, id, kind, namespace, payload FROM loom.jobs WHERE org = 'o' AND id = $1",
        job_id,
    )
    if row is None:
        return None
    job = jobs.Job(
        org=row["org"],
        id=row["id"],
        kind=row["kind"],
        namespace=row["namespace"],
        payload=row["payload"],
        attempts=0,
        token=0,
        created_at=PROMOTED,
        deadline=0,
    )
    return pg_shared.unpack(job)


async def _keys(table: str) -> list[tuple[str, str]]:
    rows = await pg.fetch(f"SELECT DISTINCT namespace, memory_key FROM {table} ORDER BY 1, 2")
    return [(r["namespace"], r["memory_key"]) for r in rows]


async def test_a_namespace_page_deletes_its_heads_and_their_sources(dsn: str) -> None:
    await _head("n", "a", 1, {_entry("alice", ns="n"): uuid4()})
    await _head("n", "b", 2, {_entry("bob", ns="n"): None})
    await _head("m", "a", 3, {_entry("alice", ns="m"): uuid4()})
    residue = await steps_pg.pg_residue("o", "namespace", ["n"])
    assert (residue["pg:loom.shared_current"], residue["pg:loom.shared_sources"]) == (2, 2)
    assert await pg_shared.head_namespaces() == {("o", "n"), ("o", "m")}

    assert await steps_pg.delete_pg_memory_by_namespace("o", ["n"]) == 2
    assert await _keys("loom.shared_current") == [("m", "a")]
    assert await _keys("loom.shared_sources") == [("m", "a")]
    residue = await steps_pg.pg_residue("o", "namespace", ["n"])
    assert (residue["pg:loom.shared_current"], residue["pg:loom.shared_sources"]) == (0, 0)


async def test_a_user_page_takes_the_heads_its_sources_name_and_their_pending_versions(
    dsn: str,
) -> None:
    alice, bob, carol = uuid4(), uuid4(), uuid4()
    mine = await _head("n", "mine", 4, {_entry("alice", "x"): alice})
    await _head("n", "both", 2, {_entry("alice", "y"): alice, _entry("bob", "z"): bob})
    theirs = await _head("n", "theirs", 1, {_entry("bob", "w"): bob})
    # An older version of `mine`, promoted from carol, still waits in its job; and a pending
    # version of bob's own head.
    older = await _job("n", mine, _row("n", "mine", 3, [_entry("carol")]), {_entry("carol"): carol})
    kept = await _job(
        "n", theirs, _row("n", "theirs", 1, [_entry("bob", "w")]), {_entry("bob", "w"): bob}
    )
    assert (await steps_pg.pg_residue("o", "user_id", "alice"))["pg:loom.shared_current"] == 2

    saga = uuid4()
    await pg_ledger.record(
        {
            "org": "o",
            "id": saga,
            "scope_type": "user_id",
            "scope_value": "alice",
            "requested_at": datetime.now(UTC),
        }
    )
    with mutations.saga_scope(str(saga)):
        assert await steps_pg.delete_pg_memory_by_user("o", "alice") == 2

    assert await _keys("loom.shared_current") == [("n", "theirs")]
    # The heads' sources went with them, bob's of `both` too.
    assert await _keys("loom.shared_sources") == [("n", "theirs")]
    assert await _sendable(older) is None
    assert await _sendable(kept) is not None
    heads, entries = await pg_ledger.shared_erased("o", str(saga))
    assert sorted(heads) == [("n", "both", 2), ("n", "mine", 4)] and entries == []
    residue = await steps_pg.pg_residue("o", "user_id", "alice")
    assert (residue["pg:loom.shared_current"], residue["pg:loom.shared_sources"]) == (0, 0)
    # Its abandonment empties the list, and so does its completion.
    await pg_ledger.abandon("o", str(saga), datetime.now(UTC))
    assert await pg_ledger.shared_erased("o", str(saga)) == ([], [])
    await pg_ledger.reopen("o", str(saga))
    await pg.execute(steps_pg._LIST_SHARED_ERASED, "o", saga, [["n", "k", 1]], ["o/n/a/u/-/s"])
    assert await pg_ledger.shared_erased("o", str(saga)) == ([("n", "k", 1)], ["o/n/a/u/-/s"])
    await pg_ledger.complete("o", str(saga), datetime.now(UTC))
    assert await pg_ledger.shared_erased("o", str(saga)) == ([], [])


async def test_a_user_page_counts_each_shared_head_toward_its_limit(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 2)
    for i in range(5):
        await _head("n", f"k{i}", 1, {_entry("alice", f"s{i}"): uuid4()})
    pages: list[int] = []
    erase_page = steps_pg._erase_page

    async def counted(*a: Any) -> tuple[int, list[float], bool]:
        out = await erase_page(*a)
        pages.append(out[0])
        return out

    monkeypatch.setattr(steps_pg, "_erase_page", counted)
    assert await steps_pg.delete_pg_memory_by_user("o", "alice") == 5
    assert pages == [2, 2, 1]
    assert await _keys("loom.shared_current") == []


async def test_the_users_jobs_fence_cancels_a_pending_version_of_a_key_that_moved_on(
    dsn: str,
) -> None:
    """Alice's version failed to send; bob's re-promote moved the head on, so no source of
    alice names it, and only her job's own index reaches her copy."""
    head = await _head("n", "k", 6, {_entry("bob", "b"): uuid4()})
    hers = await _job(
        "n", head, _row("n", "k", 5, [_entry("alice", "a")]), {_entry("alice", "a"): uuid4()}
    )
    assert await steps_pg.delete_pg_memory_by_user("o", "alice") == 0
    assert await _sendable(hers) is not None
    await steps_pg.delete_pg_cell_jobs_by_user("o", "alice")
    assert await _sendable(hers) is None
    assert await _keys("loom.shared_current") == [("n", "k")]


async def _memory(ns: str, user: str, key: str, memory_id: UUID, seq: int, **row: Any) -> str:
    """A memory head of `user`; its `promoted_from` entry."""
    await pg.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "VALUES ('o', $1, 'agent', $2, '-', $3, $4, 1, $5, '', $6)",
        ns,
        user,
        key,
        memory_id,
        seq,
        {"memory_key": key, "tombstoned_at": None, **row},
    )
    return _entry(user, key, ns)


async def test_a_user_page_takes_a_summary_its_memories_fed_with_the_summarys_copies(
    dsn: str,
) -> None:
    """Alice's memory fed a consolidated summary under another identity, and a shared head
    is that summary's copy: the page removes the summary and the copy together, scrubs the
    copy's pending job, and lists the head and the summary's entry for the ClickHouse
    steps. No source of the copy names alice: only the summary reaches it."""
    summary_id = uuid4()
    await _memory("n", "alice", "k", uuid4(), 1)
    summary = await _memory("n", "digest", "summary", summary_id, 2, tags=["consolidated", "src:k"])
    copy = await _head("n", "copy", 2, {summary: summary_id})
    await _head("n", "other", 1, {_entry("bob"): uuid4()})
    pending = await _job("n", copy, _row("n", "copy", 2, [summary]), {summary: summary_id})
    saga = uuid4()
    await pg_ledger.record(
        {
            "org": "o",
            "id": saga,
            "scope_type": "user_id",
            "scope_value": "alice",
            "requested_at": datetime.now(UTC),
        }
    )
    with mutations.saga_scope(str(saga)):
        # Alice's head, the summary and its copy.
        assert await steps_pg.delete_pg_memory_by_user("o", "alice") == 3

    assert await _keys("loom.shared_current") == [("n", "other")]
    assert await _keys("loom.memory_current") == []
    assert await _sendable(pending) is None
    assert await pg_ledger.shared_erased("o", str(saga)) == ([("n", "copy", 2)], [summary])


async def test_the_copies_of_a_summary_are_found_by_its_entry(dsn: str) -> None:
    summary = (_entry("digest", "summary"), uuid4())
    copy = await _head("n", "copy", 1, {summary[0]: summary[1]})
    await _head("n", "other", 1, {_entry("bob"): uuid4()})
    async with pg.dedicated() as conn:
        found = await steps_pg._summary_copies(conn, "o", {("n", summary[1]): [summary[0]]})
    assert found == {("n", summary[1]): [("n", copy)]}


async def test_a_redaction_scrubs_the_copy_of_the_version_and_republishes_every_copy(
    dsn: str,
) -> None:
    entry, source = _entry("alice"), uuid4()
    copy = await _head("n", "copy", 3, {entry: source}, sha="redacted-sha")
    later = await _head("n", "later", 4, {entry: source}, sha="other-sha")
    # A pending copy of the memory under a head that now holds bob's copy.
    moved = await _head("n", "moved", 7, {_entry("bob"): uuid4()})
    pending = await _job("n", moved, _row("n", "moved", 6, [entry]), {entry: source})

    async with pg.transaction() as conn:
        await jobs.scrub_memory(conn, "o", "n", source)
        assert await pg_shared.redact(conn, "o", entry, "redacted-sha", REDACTED_VALUE) == 2
    assert await _sendable(pending) is None
    stored = {
        r["memory_key"]: r["row"]["value"]
        for r in await pg.fetch("SELECT memory_key, row FROM loom.shared_current")
    }
    assert stored == {"copy": REDACTED_VALUE, "later": "value of later", "moved": "value of moved"}
    queued = await pg.fetch(
        "SELECT id FROM loom.jobs WHERE org = 'o' AND kind = $1 AND state = 'ready'",
        pg_shared.KIND,
    )
    sent = {v.memory_id: v for r in queued if (v := await _sendable(r["id"])) is not None}
    assert set(sent) == {str(copy), str(later)}
    # The scrubbed copy goes with no search row; the other with its stub.
    assert sent[str(copy)].row["value"] == REDACTED_VALUE and sent[str(copy)].vector is None
    assert sent[str(later)].vector is not None and sent[str(later)].vector["embedding"] == []


async def test_a_redaction_scrubs_a_sealed_copy_and_republishes_it_scrubbed(dsn: str) -> None:
    entry, source = _entry("alice"), uuid4()
    copy = await _head("n", "copy", 3, {entry: source}, sha="redacted-sha", content_key=b"k" * 32)
    async with pg.transaction() as conn:
        assert await pg_shared.redact(conn, "o", entry, "redacted-sha", REDACTED_VALUE) == 1
    stored = await pg.fetchval("SELECT row FROM loom.shared_current WHERE memory_id = $1", copy)
    assert SEALED not in stored and "value_len" not in stored
    assert stored["value"] == REDACTED_VALUE
    (queued,) = await pg.fetch(
        "SELECT id FROM loom.jobs WHERE org = 'o' AND kind = $1", pg_shared.KIND
    )
    sent = await _sendable(queued["id"])
    assert sent is not None and sent.row["value"] == REDACTED_VALUE


async def test_the_restore_walk_reads_heads_in_key_order_with_their_versions(dsn: str) -> None:
    for key, version in (("b", 2), ("a", 1), ("B", 5), ("c", 3)):
        await _head("n", key, version, {_entry("alice", key): None})
    # A no-publish demote's head: a tombstone that names no source.
    await _head("n", "d", 4, {}, tombstoned_at=PROMOTED, value="")
    assert await pg_shared.head_page("o", "n", "", 3) == [
        ("B", 5, False),
        ("a", 1, False),
        ("b", 2, False),
    ]
    assert await pg_shared.head_page("o", "n", "b", 3) == [("c", 3, False), ("d", 4, True)]
    versions = await pg_shared.head_versions([("o", "n", "a"), ("o", "n", "missing")])
    assert versions == {("o", "n", "a"): 1}


# -- a writer's head and its held job --------------------------------------------------------


async def _promote(
    user: str, gate: asyncio.Event | None = None
) -> tuple[pg_shared.WriterHead, Any]:
    """One promotion of key `k` from `user`'s memory, as `promote._commit_head` makes it;
    with `gate`, the head held locked until the gate opens."""
    async with pg.transaction() as conn:
        head = await pg_shared.lock_head(conn, "o", "n", "k", actor="agent", source_class="user")
        if gate is not None:
            await gate.wait()
        row = _row("n", "k", version_over(head.version), [_entry(user)])
        job = await pg_shared.commit(
            conn,
            head,
            row,
            content_sha256=f"sha of {user}",
            actor="agent",
            source_class="user",
            sources={_entry(user): None},
            lease_s=60,
        )
    return head, job


async def test_two_first_promotions_of_a_key_commit_one_head_and_a_job_each(dsn: str) -> None:
    gate = asyncio.Event()
    first = asyncio.create_task(_promote("alice", gate))
    await asyncio.sleep(0.2)
    second = asyncio.create_task(_promote("bob"))
    await asyncio.sleep(0.5)
    assert not second.done(), "the second waits on the first's placeholder"
    gate.set()
    (head_a, job_a), (head_b, job_b) = await first, await second
    assert head_a.version == 0 and head_a.row == {}  # the first one's placeholder
    # The second built on the first's committed head: same memory id, a higher version.
    assert head_b.memory_id == head_a.memory_id and head_b.row
    assert head_b.version == head_b.row["version"] > 0
    stored = await pg_shared.read_head("o", "n", "k")
    assert stored is not None and stored.memory_id == head_a.memory_id
    assert stored.row["promoted_from"] == [_entry("bob")] and stored.content_sha256 == "sha of bob"
    assert stored.version > head_b.version
    assert await _keys("loom.shared_sources") == [("n", "k")]
    jobs_rows = await pg.fetch(
        "SELECT id, state, token, attempts, lease_until > now() AS leased, payload->>'head' AS h "
        "FROM loom.jobs WHERE org = 'o' AND kind = $1",
        pg_shared.KIND,
    )
    assert {r["id"] for r in jobs_rows} == {job_a.id, job_b.id}
    for r in jobs_rows:
        assert (r["state"], r["token"], r["attempts"], r["leased"]) == ("running", 1, 1, True)
        assert r["h"] == str(head_a.memory_id)


async def test_a_held_job_is_not_claimed_and_completes_under_its_token(dsn: str) -> None:
    _, job = await _promote("alice")
    _, taken = await jobs.claim(pg_shared.KIND, limit=10, lease_s=60)
    assert taken == []
    await jobs.complete(job)
    row = await pg.fetchrow("SELECT state FROM loom.jobs WHERE org = 'o' AND id = $1", job.id)
    assert row is not None and row["state"] == "done"


async def test_a_held_job_released_after_a_failed_send_is_claimed_again(dsn: str) -> None:
    _, job = await _promote("alice")
    await jobs.fail(job, "ClickHouse is down", retry_after_s=0)
    _, taken = await jobs.claim(pg_shared.KIND, limit=10, lease_s=60)
    assert [t.id for t in taken] == [job.id] and taken[0].token > job.token


async def test_a_no_publish_demote_of_a_finished_jobs_head_holds_its_job_a_full_lease(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A finished job's lease ended at its completion, so past its quiet time a demote that
    scrubs it waits for nothing and holds its own job for the request's lease."""
    from server.memory.api.models_lifecycle import MemoryDemoteInput
    from server.memory.app import promote

    # Well above the checks' 5 s slack, so a shorter lease fails them.
    monkeypatch.setattr(settings, "pg_request_lease_seconds", 30)

    unprovable = "other/n/agent/alice/-/k"  # names another org: no source user is proved
    async with pg.transaction() as conn:
        head = await pg_shared.lock_head(conn, "o", "n", "k", actor="agent", source_class="user")
        done = await pg_shared.commit(
            conn,
            head,
            _row("n", "k", version_over(0), [unprovable]),
            content_sha256="sha",
            actor="agent",
            source_class="user",
            sources={unprovable: None},
            lease_s=60,
        )
    await jobs.complete(done)
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = lease_until - interval '120 seconds' "
        "WHERE org = 'o' AND id = $1",
        done.id,
    )
    demote = MemoryDemoteInput(org="o", namespace="n", memory_key="k")
    retired = await promote._retire_head(demote, definition=False, bound_s=pg.insert_bound_s())
    assert retired is not None and retired.wait_s == 0
    assert retired.job.deadline > time.monotonic() + settings.pg_request_lease_seconds - 5
    left = await pg.fetchval(
        "SELECT extract(epoch FROM lease_until - now()) FROM loom.jobs WHERE org = 'o' AND id = $1",
        retired.job.id,
    )
    assert float(left) > settings.pg_request_lease_seconds - 5
    stored = await pg_shared.read_head("o", "n", "k")
    assert stored is not None and pg_shared.version_only(stored.row)


async def test_an_aborted_first_promotion_leaves_no_head(dsn: str) -> None:
    class Aborted(Exception):
        pass

    with pytest.raises(Aborted):
        async with pg.transaction() as conn:
            await pg_shared.lock_head(conn, "o", "n", "k", actor="agent", source_class="user")
            raise Aborted
    assert await pg_shared.read_head("o", "n", "k") is None
    assert await pg.fetch("SELECT 1 FROM loom.shared_current") == []


async def test_a_definition_check_reads_the_live_definition_heads(dsn: str) -> None:
    from server.memory.domain.definitions import DEFINITION_KEY_PREFIX

    term = DEFINITION_KEY_PREFIX + "term"
    retired = DEFINITION_KEY_PREFIX + "retired"
    sealed = DEFINITION_KEY_PREFIX + "sealed"
    nan = DEFINITION_KEY_PREFIX + "nan"
    body = "x" * 10_000
    await _head(
        "n",
        term,
        3,
        {},
        memory_type="definition",
        value=f'{{"term": "T", "aliases": ["t", 1], "body": "{body}"}}',
    )
    await _head("n", retired, 3, {}, memory_type="definition", tombstoned_at=PROMOTED)
    await _head("n", "plain", 3, {}, value='{"term": "T"}')
    await _head(
        "n",
        sealed,
        3,
        {},
        content_key=b"k" * 32,
        memory_type="definition",
        value='{"term": "S"}',
        promoted_at=PROMOTED - timedelta(days=1),
    )
    # JSON that Postgres refuses and `json.loads` reads.
    await _head(
        "n",
        nan,
        3,
        {},
        memory_type="definition",
        value='{"term": "N", "aliases": ["\\u0000"], "x": NaN}',
        promoted_at=PROMOTED - timedelta(days=2),
    )
    found = await pg_shared.definitions("o", "n", 10)
    assert [(d["memory_key"], d["term"], d["aliases"]) for d in found] == [
        (term, "T", ["t", "1"]),
        (sealed, "S", []),
        (nan, "N", ["\x00"]),
    ]
    assert found[0]["promoted_at"] == PROMOTED
    assert len(await pg_shared.definitions("o", "n", 1)) == 1
    # A plain value's names alone leave the store; the sealed row and the one Postgres
    # cannot read come whole.
    rows = await pg.fetch(pg_shared._DEFINITION_NAMES, *pg_shared._definition_args("o", "n"))
    whole = {r["memory_key"] for r in rows if r["row"] is not None}
    assert whole == {sealed, nan}
    assert body not in str([r["names"] for r in rows])


# -- the readers ------------------------------------------------------------------------------


async def test_the_readers_by_key_read_one_orgs_heads_a_sealed_one_opened(dsn: str) -> None:
    from server.cli import instance_export

    await _head("n", "live", 3, {_entry("alice", "live"): None})
    await _head("m", "sealed", 4, {_entry("bob", "sealed", "m"): None}, content_key=b"k" * 32)
    await _head("n", "demoted", 5, {_entry("alice", "demoted"): None}, tombstoned_at=PROMOTED)
    keys = [("n", "live"), ("m", "sealed"), ("n", "demoted"), ("n", "never"), ("n", "k\x00")]
    got = await pg_shared.head_rows("o", keys)
    assert sorted(got) == [("m", "sealed"), ("n", "demoted"), ("n", "live")]
    assert got[("m", "sealed")]["value"] == "value of sealed"
    assert SEALED not in got[("m", "sealed")] and got[("m", "sealed")]["version"] == 4
    assert got[("n", "demoted")]["tombstoned_at"] == PROMOTED
    assert await pg_shared.head_rows("other", keys) == {}
    assert await pg_shared.live_keys("o", "n", ["live", "demoted", "never", "k\x00"]) == {"live"}
    # The export counts the live heads it leaves behind.
    counted = await instance_export._pg_counts(
        instance_export._PG_LEFT_BEHIND["shared"], ["o"], None
    )
    assert sorted((r["namespace"], r["n"]) for r in counted) == [("m", 1), ("n", 1)]


async def test_the_definition_list_counts_every_live_definition_past_its_ceiling(
    dsn: str,
) -> None:
    from server.memory.domain.definitions import DEFINITION_KEY_PREFIX

    for days, key in enumerate(("a", "b", "c")):
        await _head(
            "n",
            DEFINITION_KEY_PREFIX + key,
            3,
            {},
            memory_type="definition",
            value=f'{{"term": "{key}"}}',
            promoted_at=PROMOTED - timedelta(days=days),
        )
    await _head(
        "n", DEFINITION_KEY_PREFIX + "gone", 3, {}, memory_type="definition", tombstoned_at=PROMOTED
    )
    rows = await pg_shared.definition_rows("o", "n", 2)
    assert [(r["memory_key"], r["value"], r["total"]) for r in rows] == [
        (DEFINITION_KEY_PREFIX + "a", '{"term": "a"}', 3),
        (DEFINITION_KEY_PREFIX + "b", '{"term": "b"}', 3),
        (DEFINITION_KEY_PREFIX + "c", "", 3),
    ]


# -- the first boot's copy -------------------------------------------------------------------


async def test_the_boot_copy_writes_each_head_once_with_its_sources_memory_ids(dsn: str) -> None:
    source = uuid4()
    await pg.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "VALUES ('o', 'n', 'agent', 'alice', '-', 'k', $1, 1, 1, '', '{}'::jsonb)",
        source,
    )
    live = _row("n", "live", 7, [_entry("alice"), _entry("bob", "gone")])
    tomb = _row("n", "tomb", 9, [_entry("alice")], value="", tombstoned_at=PROMOTED)
    heads = [
        {
            "org": "o",
            "namespace": "n",
            "memory_key": "live",
            "version": 7,
            "content_sha256": "sha",
            "row": live,
        },
        {
            "org": "o",
            "namespace": "n",
            "memory_key": "tomb",
            "version": 9,
            "content_sha256": "",
            "row": tomb,
        },
    ]
    async with pg.transaction() as conn:
        assert await pg_shared.copy(conn, heads) == 2
    async with pg.transaction() as conn:
        assert await pg_shared.copy(conn, heads) == 0  # a page copied again adds nothing
    stored = await pg.fetch(
        "SELECT memory_key, version, content_sha256, actor, source_class "
        "FROM loom.shared_current ORDER BY memory_key"
    )
    assert [tuple(r) for r in stored] == [
        ("live", 7, "sha", pg_shared.BOOT_ACTOR, "imported"),
        ("tomb", 9, "", pg_shared.BOOT_ACTOR, "imported"),
    ]
    head = await pg_shared.read_head("o", "n", "tomb")
    assert head is not None and head.row["promoted_from"] == [_entry("alice")]
    sources = await pg.fetch(
        "SELECT memory_key, user_id, entry, source_id FROM loom.shared_sources "
        "ORDER BY memory_key, entry"
    )
    assert [tuple(r) for r in sources] == [
        ("live", "alice", _entry("alice"), source),
        ("live", "bob", _entry("bob", "gone"), None),
        ("tomb", "alice", _entry("alice"), source),
    ]
