"""The staging store of a shipped index (`loom.code_paths_batches`,
`loom.code_paths_parts`), run on clickhouse-local against the tables of schema.sql: a
batch row reads back as written, a later version keeps what part 0 fixed, a namespace's
oldest pending batch is read once every part of it arrived or once its apply has begun,
the namespaces that hold one are read a page at a time, and parts are read in order."""

from __future__ import annotations

import hashlib
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from server.code.domain.index.blame_range import sha_text
from server.code.store.index import CodeRepo, paths_staging
from server.core.datetimes import naive_utc_now
from tests.unit import clickhouse_local

pytestmark = pytest.mark.skipif(
    clickhouse_local.CLICKHOUSE is None, reason="needs the clickhouse binary"
)

ORG, NS = "acme", "code-x"
# Now, to the second: both tables expire their rows by `created_at`, so a fixed date in the
# past is a row ClickHouse drops as it is written.
T0 = naive_utc_now().replace(microsecond=0)


def _id(n: int) -> str:
    return str(uuid.UUID(int=n))


@pytest.fixture
def repo(tmp_path: Path) -> CodeRepo:
    store = tmp_path / "store"
    store.mkdir()
    ch = clickhouse_local.KeptCH(
        store, clickhouse_local.ddl("code_paths_batches"), clickhouse_local.ddl("code_paths_parts")
    )
    return CodeRepo(ch)  # type: ignore[arg-type]


async def _batch(repo: CodeRepo, n: int, *, ns: str = NS, parts: int = 1, at: int = 0) -> str:
    """A pending batch of `parts` parts created `at` seconds after T0, with no part yet."""
    await repo.insert_paths_batch(
        ORG,
        ns,
        _id(n),
        header=f'{{"n":{n}}}',
        commit_sha="c" * 40,
        base_sha="",
        complete=True,
        total_parts=parts,
        created_at=T0 + timedelta(seconds=at),
    )
    return _id(n)


async def _part(repo: CodeRepo, batch_id: str, seq: int, *, ns: str = NS) -> str:
    payload = f"payload-{seq}"
    digest = hashlib.sha256(payload.encode()).hexdigest()
    await repo.insert_paths_part(ORG, ns, batch_id, seq, payload, digest)
    return digest


async def test_a_batch_row_reads_back_as_written(repo: CodeRepo) -> None:
    assert await repo.get_paths_batch(ORG, NS, _id(1)) is None
    assert await repo.newest_paths_batch_at(ORG, NS) is None
    await repo.insert_paths_batch(
        ORG,
        NS,
        _id(1),
        header='{"commit_sha":"c"}',
        commit_sha="c" * 40,
        base_sha="b" * 40,
        complete=False,
        total_parts=3,
        created_at=T0,
    )
    row: Any = await repo.get_paths_batch(ORG, NS, _id(1))
    assert set(row) == set(paths_staging.BATCH_COLS)
    assert (str(row["org"]), str(row["namespace"]), str(row["batch_id"])) == (ORG, NS, _id(1))
    assert (sha_text(row["commit_sha"]), sha_text(row["base_sha"])) == ("c" * 40, "b" * 40)
    assert (row["complete"], row["total_parts"], row["header"]) == (False, 3, '{"commit_sha":"c"}')
    assert (row["status"], row["error"], row["cursor"]) == ("pending", "", "")
    assert (row["paths_applied"], row["applied_at"], row["created_at"]) == (0, None, T0)
    assert int(row["version"]) > 0
    assert await repo.newest_paths_batch_at(ORG, NS) == T0
    # another namespace, and another org, do not find it
    assert await repo.get_paths_batch(ORG, "code-y", _id(1)) is None
    assert await repo.get_paths_batch("other", NS, _id(1)) is None
    assert await repo.newest_paths_batch_at("other", NS) is None


async def test_a_later_version_keeps_what_part_zero_fixed(
    repo: CodeRepo, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _batch(repo, 1, parts=2)
    first: Any = await repo.get_paths_batch(ORG, NS, _id(1))
    # a host whose clock is behind the one that wrote part 0 still replaces the row
    monkeypatch.setattr(paths_staging, "version_now", lambda: 1)
    written = await repo.write_paths_batch(first, cursor="1:20", paths_applied=7)
    second: Any = await repo.get_paths_batch(ORG, NS, _id(1))
    assert int(second["version"]) == int(written["version"]) == int(first["version"]) + 1
    assert (second["cursor"], second["paths_applied"], second["status"]) == ("1:20", 7, "pending")
    fixed = set(paths_staging.BATCH_COLS) - {"cursor", "paths_applied", "version"}
    assert {c: second[c] for c in fixed} == {c: first[c] for c in fixed}

    done = T0 + timedelta(minutes=5)
    await repo.write_paths_batch(second, status="applied", applied_at=done)
    third: Any = await repo.get_paths_batch(ORG, NS, _id(1))
    assert (third["status"], third["applied_at"], third["created_at"]) == ("applied", done, T0)
    assert (third["cursor"], third["paths_applied"]) == ("1:20", 7)
    await repo.write_paths_batch(third, status="failed", error="VALIDATION_FAILED: why")
    assert (await repo.get_paths_batch(ORG, NS, _id(1)) or {})["error"] == "VALIDATION_FAILED: why"

    for column in ("header", "commit_sha", "base_sha", "complete", "total_parts", "created_at"):
        with pytest.raises(ValueError, match="do not change after part 0"):
            await repo.write_paths_batch(third, **{column: "x"})
    for column in ("org", "namespace", "batch_id", "version"):
        with pytest.raises(ValueError, match="do not change after part 0"):
            await repo.write_paths_batch(third, **{column: "x"})


def _ids(rows: list[Any]) -> list[str]:
    return [str(r["batch_id"]) for r in rows]


async def test_the_pending_read_gives_each_namespaces_oldest_ready_batch(
    repo: CodeRepo,
) -> None:
    """One statement, two reads: every namespace's oldest ready batch (the namespaces
    the apply worker visits), and one namespace's (the batch it takes under that
    namespace's lease). A pending batch is ready when its parts all arrived, or when its
    apply has begun."""
    waiting = await _batch(repo, 1, parts=2, at=0)  # the oldest, one part short
    await _part(repo, waiting, 0)
    older = await _batch(repo, 2, at=10)
    newer = await _batch(repo, 3, parts=2, at=20)
    applied = await _batch(repo, 4, at=5)
    other = await _batch(repo, 5, ns="code-y", at=1)
    for batch_id, seq, ns in (
        (newer, 1, NS),
        (newer, 0, NS),
        (newer, 0, NS),  # a part stored twice counts once
        (older, 0, NS),
        (applied, 0, NS),
        (other, 0, "code-y"),
    ):
        await _part(repo, batch_id, seq, ns=ns)
    row: Any = await repo.get_paths_batch(ORG, NS, applied)
    await repo.write_paths_batch(row, status="applied")

    # every namespace: one batch each, the namespace whose batch is oldest first
    listed = await repo.pending_paths_batches()
    assert _ids(listed) == [other, older]
    assert set(listed[0]) == set(paths_staging.BATCH_COLS)
    assert _ids(await repo.pending_paths_batches(namespaces=1)) == [other]
    # a suspended org's batches are left out, in both forms; another org's are not
    assert await repo.pending_paths_batches(refused=[ORG]) == []
    assert await repo.pending_paths_batches(ORG, NS, refused=["globex", ORG]) == []
    assert _ids(await repo.pending_paths_batches(refused=["globex"])) == [other, older]
    # one namespace: its oldest; the batch a part short and the applied one are passed over
    mine = await repo.pending_paths_batches(ORG, NS)
    assert _ids(mine) == [older] and set(mine[0]) == set(paths_staging.BATCH_COLS)
    assert _ids(await repo.pending_paths_batches(ORG, "code-y")) == [other]
    # a namespace that holds none, and the same namespace name under another org
    assert await repo.pending_paths_batches(ORG, "code-z") == []
    assert await repo.pending_paths_batches("other", NS) == []
    # the oldest is settled: the next complete one is the oldest
    row = await repo.get_paths_batch(ORG, NS, older)
    await repo.write_paths_batch(row, status="failed", error="VALIDATION_FAILED: why")
    assert _ids(await repo.pending_paths_batches(ORG, NS)) == [newer]
    # the missing part arrives: the batch created first leads its namespace, and the list
    await _part(repo, waiting, 1)
    assert _ids(await repo.pending_paths_batches(ORG, NS)) == [waiting]
    assert _ids(await repo.pending_paths_batches()) == [waiting, other]

    # a batch with no part stored is not ready until its apply has begun: its row has a
    # cursor then, and it is ready whatever parts are stored
    begun = await _batch(repo, 6, ns="code-w", parts=3, at=2)
    assert await repo.pending_paths_batches(ORG, "code-w") == []
    row = await repo.get_paths_batch(ORG, "code-w", begun)
    await repo.write_paths_batch(row, cursor="0:0:" + "0" * 64)
    assert _ids(await repo.pending_paths_batches(ORG, "code-w")) == [begun]
    assert _ids(await repo.pending_paths_batches()) == [waiting, other, begun]
    # settled, it is not
    row = await repo.get_paths_batch(ORG, "code-w", begun)
    await repo.write_paths_batch(row, status="failed", error="VALIDATION_FAILED: why")
    assert await repo.pending_paths_batches(ORG, "code-w") == []


def _named(rows: list[Any]) -> list[tuple[str, str]]:
    return [(str(r["namespace"]), str(r["batch_id"])) for r in rows]


async def test_the_pending_read_pages_through_the_namespaces_in_order(repo: CodeRepo) -> None:
    """The list is read a page at a time. A page holds the namespaces whose oldest ready
    batch comes after the last batch of the page before it: by creation time and batch
    id, and then by org and namespace, since an uploader names its batches and two
    namespaces can hold one id. Batches of one second are neither passed over nor read
    twice. The bound is on a namespace's oldest ready batch, so a namespace is not
    named again by a younger batch while the older one is still ready."""
    # four namespaces whose oldest batches share a second: two hold one batch id, and
    # the ids of the others are ones that the store does not order as their text
    same_second = {"code-b": 2 << 64, "code-c": 3, "code-d": (1 << 64) + 1, "code-f": 3}
    ready = {"code-a": await _batch(repo, 1, ns="code-a", at=0)}
    for ns, n in same_second.items():
        ready[ns] = await _batch(repo, n, ns=ns, at=10)
    ready["code-e"] = await _batch(repo, 4, ns="code-e", at=20)
    younger = await _batch(repo, 5, ns="code-a", at=30)
    for ns, batch_id in [*ready.items(), ("code-a", younger)]:
        await _part(repo, batch_id, 0, ns=ns)

    whole = await repo.pending_paths_batches()
    listed = [str(row["namespace"]) for row in whole]
    assert (listed[0], set(listed[1:5]), listed[5]) == ("code-a", set(same_second), "code-e")
    assert listed.index("code-f") == listed.index("code-c") + 1  # one id: by namespace
    assert _named(whole) == [(ns, ready[ns]) for ns in listed]
    for size, lengths in ((1, [1] * 6), (2, [2, 2, 2])):
        pages: list[Any] = [await repo.pending_paths_batches(namespaces=size)]
        while pages[-1] and len(pages) <= len(whole):
            pages.append(await repo.pending_paths_batches(namespaces=size, after=pages[-1][-1]))
        assert [len(page) for page in pages] == [*lengths, 0]
        assert _named([row for page in pages for row in page]) == _named(whole)
        assert set(pages[1][0]) == set(paths_staging.BATCH_COLS)

    # the first namespace's younger batch is after the last page, and names it only once
    # the older one is settled: it is the namespace's oldest ready batch then
    assert await repo.pending_paths_batches(after=whole[-1]) == []
    row: Any = await repo.get_paths_batch(ORG, "code-a", ready["code-a"])
    await repo.write_paths_batch(row, status="applied")
    assert _named(await repo.pending_paths_batches(after=whole[-1])) == [("code-a", younger)]
    rest = await repo.pending_paths_batches(after=whole[1])
    assert _named(rest) == [*_named(whole[2:]), ("code-a", younger)]


async def test_a_later_batch_whose_apply_has_begun_is_found(repo: CodeRepo) -> None:
    """What the apply asks before it applies a batch: has a batch the namespace created
    after it been applied, or begun to be?"""
    first = await _batch(repo, 1, at=0)
    second = await _batch(repo, 2, at=10)
    third = await _batch(repo, 3, at=20)
    at = [T0, T0 + timedelta(seconds=10), T0 + timedelta(seconds=20)]
    assert [await repo.later_paths_batch_begun(ORG, NS, t) for t in at] == [False] * 3

    # the second is half applied: its cursor has left the start
    row: Any = await repo.get_paths_batch(ORG, NS, second)
    await repo.write_paths_batch(row, cursor="0:120:" + "0" * 64, paths_applied=2)
    assert [await repo.later_paths_batch_begun(ORG, NS, t) for t in at] == [True, False, False]

    # the third is applied; a batch is never later than itself
    row = await repo.get_paths_batch(ORG, NS, third)
    await repo.write_paths_batch(row, status="applied")
    assert [await repo.later_paths_batch_begun(ORG, NS, t) for t in at] == [True, True, False]

    # a later batch that failed before it began does not count
    row = await repo.get_paths_batch(ORG, NS, third)
    await repo.write_paths_batch(row, status="failed", error="VALIDATION_FAILED: why")
    row = await repo.get_paths_batch(ORG, NS, second)
    await repo.write_paths_batch(row, status="failed", cursor="")
    assert [await repo.later_paths_batch_begun(ORG, NS, t) for t in at] == [False] * 3
    # another namespace, and another org, hold none
    row = await repo.get_paths_batch(ORG, NS, first)
    await repo.write_paths_batch(row, status="applied")
    before = T0 - timedelta(seconds=1)
    assert await repo.later_paths_batch_begun(ORG, NS, before) is True
    assert await repo.later_paths_batch_begun(ORG, "code-y", before) is False
    assert await repo.later_paths_batch_begun("other", NS, before) is False


async def test_a_purge_reads_which_namespaces_hold_a_state_row_or_a_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What a code namespace's purge asks before it deletes (`erasing._written`): of the
    namespaces of an erasure, the ones that hold an index-state row and the ones that
    hold a staged batch, whatever the batch's status, in one statement."""
    from server.code.app.index import erasing
    from server.core import ch as core_ch

    store = tmp_path / "store"
    store.mkdir()
    tables = ("code_paths_batches", "code_paths_parts", "code_index_state")
    kept = clickhouse_local.KeptCH(store, *(clickhouse_local.ddl(t) for t in tables))
    monkeypatch.setattr(core_ch, "get_client", lambda: kept)
    repo = CodeRepo(kept)  # type: ignore[arg-type]
    await _batch(repo, 1, ns="code-shipped")
    applied = await _batch(repo, 2, ns="code-both")
    row: Any = await repo.get_paths_batch(ORG, "code-both", applied)
    await repo.write_paths_batch(row, status="applied")
    await _batch(repo, 3, ns="code-elsewhere")
    for ns in ("code-both", "code-indexed", "code-elsewhere"):
        await repo.set_state(ORG, ns, "git_head", "c" * 40)
    await repo.set_state(ORG, "code-indexed", "clone_head", "c" * 40)

    asked = ["code-shipped", "code-both", "code-indexed", "code-none"]
    assert await erasing._written(ORG, asked) == (
        {"code-both", "code-indexed"},
        {"code-shipped", "code-both"},
    )
    assert await erasing._written("other", asked) == (set(), set())
    assert await erasing._written(ORG, ["code-none"]) == (set(), set())


async def test_parts_are_read_by_number_in_order_with_their_hashes(repo: CodeRepo) -> None:
    batch = await _batch(repo, 1, parts=3)
    assert await repo.paths_parts_received(ORG, NS, batch) == []
    assert await repo.paths_part_hash(ORG, NS, batch, 0) == ""
    assert await repo.paths_parts(ORG, NS, batch, 0, 4) == []
    digests = {seq: await _part(repo, batch, seq) for seq in (2, 0, 1)}
    await _part(repo, _id(9), 5)  # another batch of the namespace
    await _part(repo, batch, 7, ns="code-y")  # the same id under another namespace
    assert await repo.paths_parts_received(ORG, NS, batch) == [0, 1, 2]
    assert await repo.paths_part_hash(ORG, NS, batch, 1) == digests[1]
    assert await repo.paths_part_hash(ORG, NS, batch, 3) == ""
    assert await repo.paths_part_hash(ORG, "code-y", batch, 1) == ""

    parts = await repo.paths_parts(ORG, NS, batch, 0, 2)
    assert [(p["seq"], p["payload"], sha_text(p["payload_hash"])) for p in parts] == [
        (0, "payload-0", digests[0]),
        (1, "payload-1", digests[1]),
    ]
    rest = await repo.paths_parts(ORG, NS, batch, 2, 4)
    assert [(p["seq"], p["payload"]) for p in rest] == [(2, "payload-2")]
    assert await repo.paths_parts(ORG, NS, batch, 3, 4) == []
