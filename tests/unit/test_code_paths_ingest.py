"""code.paths_ingest and code.paths_status: one part of an index another Loom instance
ships. A part is taken only for an entry that instance indexes, on a deployment that
applies shipments and whose every replica knows the staging tables; part 0 carries the
header and starts the batch, one batch of a namespace at a time; a stored header and a
stored part never change; and every row is stored under the org and namespace of the
call, never one a header names."""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError as InputValidationError

from server.code.api.models_paths import CodePathsIngestInput, CodePathsStatusInput
from server.code.app import paths_ingest as h
from server.code.app.index import erasing
from server.code.domain.index import path_snapshot as fmt
from server.code.domain.index import repos, tier_health
from server.core import instances, rmt_carry
from server.core.errors import ErasureRunningError, NotFoundError, OverloadedError, ValidationError
from server.erasure.app import ledger_reads
from server.settings import settings
from tests.unit import code_paths_kit as kit
from tests.unit.claims_fake import FakeLockTable

ORG, NS = kit.ORG, kit.NS
BATCH = str(uuid.UUID(int=7))
# The real one: the unit conftest and this file's `repo` stub it for every other test.
BEING_ERASED = erasing.being_erased
Key = tuple[str, str, str]
# What the handler's clock reads in the tests that pin it.
NOW = datetime(2001, 1, 1, 12, 0, 0, 250_000)


class _Repo:
    """The staging tables and the state rows in memory, keyed as the tables are."""

    def __init__(self) -> None:
        self.batches: dict[Key, dict[str, Any]] = {}
        self.parts: dict[Key, dict[int, tuple[str, str]]] = {}
        self.batch_inserts = 0
        self.part_inserts = 0
        self.state: dict[tuple[str, str, str], tuple[str, str]] = {}

    async def get_paths_batch(self, org: str, ns: str, batch_id: str) -> dict[str, Any] | None:
        return self.batches.get((org, ns, batch_id))

    async def newest_paths_batch_at(self, org: str, ns: str) -> datetime | None:
        made = [b["created_at"] for (o, n, _), b in self.batches.items() if (o, n) == (org, ns)]
        return max(made, default=None)

    async def insert_paths_batch(self, org: str, ns: str, batch_id: str, **kw: Any) -> None:
        self.batch_inserts += 1
        row = {"status": "pending", "error": "", "cursor": "", "paths_applied": 0}
        self.batches[(org, ns, batch_id)] = {**row, "applied_at": None, **kw}

    async def paths_part_hash(self, org: str, ns: str, batch_id: str, seq: int) -> str:
        return self.parts.get((org, ns, batch_id), {}).get(seq, ("", ""))[1]

    async def insert_paths_part(
        self, org: str, ns: str, batch_id: str, seq: int, payload: str, payload_hash: str
    ) -> None:
        self.part_inserts += 1
        self.parts.setdefault((org, ns, batch_id), {})[seq] = (payload, payload_hash)

    async def paths_parts_received(self, org: str, ns: str, batch_id: str) -> list[int]:
        return sorted(self.parts.get((org, ns, batch_id), {}))

    async def get_state(self, org: str, ns: str, key: str) -> str:
        return self.state.get((org, ns, key), ("", ""))[0]

    async def set_state(self, org: str, ns: str, key: str, value: str, detail: str = "") -> None:
        self.state[(org, ns, key)] = (value, detail)

    def stored(self) -> bool:
        return bool(self.batches or self.parts)


_ENTRIES = [
    {"org": ORG, "namespace": NS, "repo": "acme/x", "indexer": "external"},
    {"org": ORG, "namespace": "code-here", "repo": "acme/here"},
    {"org": ORG, "namespace": "code-y", "repo": "acme/y", "indexer": "external"},
]


@pytest.fixture
def fleet(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """The schema version of each live replica; the test may replace the list's items,
    or put an exception first to make the read fail."""
    versions: list[Any] = [h.PATHS_MIGRATION, h.PATHS_MIGRATION + 3]

    async def read_live(ch: Any, **kw: Any) -> list[dict[str, Any]]:
        assert kw == {"all_deployments": True}
        if versions and isinstance(versions[0], Exception):
            raise versions[0]
        return [{"schema_version": v} for v in versions]

    monkeypatch.setattr(instances, "read_live", read_live)
    monkeypatch.setattr(h, "get_client", lambda: object())
    return versions


@pytest.fixture
def locks(monkeypatch: pytest.MonkeyPatch) -> FakeLockTable:
    """The lease table, where a batch's start is claimed: free unless a test seeds a key."""
    table = FakeLockTable()
    monkeypatch.setattr("server.core.ch.get_client", lambda: table)
    return table


@pytest.fixture
def repo(monkeypatch: pytest.MonkeyPatch, fleet: list[Any], locks: FakeLockTable) -> _Repo:
    for name, value in {
        "code_intel_enabled": True,
        "code_self_service_enabled": False,  # the operator's entries alone
        "code_repos_json": json.dumps(_ENTRIES),
        "code_repo": "",
        "code_paths_apply_enabled": True,
    }.items():
        monkeypatch.setattr(settings, name, value)

    async def not_erased(org: str, ns: str, since: int | None = None) -> bool:
        return False

    monkeypatch.setattr(erasing, "being_erased", not_erased)
    fake = _Repo()
    monkeypatch.setattr(h, "CodeRepo", lambda: fake)
    return fake


def _cfg(org: str = ORG, ns: str = NS) -> Any:
    cfg = repos.repo_for_namespace(org, ns)
    assert cfg is not None
    return cfg


def _payloads(n: int = 2) -> list[str]:
    """`n` parts of one small body."""
    records = [
        kit.snapshot(f"src/f{i}.py", (f"f{i}", f"def f{i}():\n    return {i}\n")) for i in range(40)
    ]
    body = b"".join(fmt.encode_lines(records))
    size = len(body) // n + 1
    payloads = [fmt._encoded(body[i : i + size]) for i in range(0, len(body), size)]
    assert len(payloads) == n
    return payloads


def _part(seq: int = 0, payload: str | None = None, **kw: Any) -> CodePathsIngestInput:
    """One part of BATCH for acme/code-x: part 0 with a header that fits, of a two-part
    batch, unless the arguments say otherwise."""
    args: dict[str, Any] = {
        "org": ORG,
        "namespace": NS,
        "batch_id": BATCH,
        "seq": seq,
        "payload": payload if payload is not None else _payloads()[min(seq, 1)],
        **kw,
    }
    if seq == 0 and "header" not in args:
        args["header"] = kit.header(_cfg(args["org"], args["namespace"]), total_parts=2)
    return CodePathsIngestInput(**args)


def _ingest(seq: int = 0, payload: str | None = None, **kw: Any) -> Any:
    """Upload that part."""
    return asyncio.run(h.handle_code_paths_ingest(_part(seq, payload, **kw)))


def _status(**kw: Any) -> Any:
    args = {"org": ORG, "namespace": NS, "batch_id": BATCH, **kw}
    return asyncio.run(h.handle_code_paths_status(CodePathsStatusInput(**args)))


def _refused(code: str, **kw: Any) -> ValidationError:
    with pytest.raises(ValidationError) as refused:
        _ingest(**kw)
    assert refused.value.to_detail()["code"] == code, refused.value.message
    assert refused.value.status_code == 422
    return refused.value


def test_parts_land_with_their_hash_and_the_batch_completes_on_the_last(repo: _Repo) -> None:
    first, last = _payloads()
    head = kit.header(_cfg(), total_parts=2, paths=40)
    out = _ingest(0, first, header=head)
    assert (out.batch_id, out.parts_received, out.total_parts, out.complete) == (BATCH, 1, 2, False)
    batch = repo.batches[(ORG, NS, BATCH)]
    assert batch["header"] == head.canonical() and batch["status"] == "pending"
    assert (batch["commit_sha"], batch["base_sha"]) == (kit.COMMIT, "")
    assert (batch["complete"], batch["total_parts"]) == (True, 2)
    assert repo.parts[(ORG, NS, BATCH)][0] == (first, hashlib.sha256(first.encode()).hexdigest())
    out = _ingest(1, last)
    assert (out.parts_received, out.complete) == (2, True)
    assert sorted(repo.parts[(ORG, NS, BATCH)]) == [0, 1]


def test_a_part_needs_an_externally_indexed_entry(repo: _Repo) -> None:
    with pytest.raises(NotFoundError, match="acme/code-none has no repository entry") as missing:
        _ingest(namespace="code-none", header=kit.header())
    assert missing.value.status_code == 404 and "code.repos lists" in missing.value.message
    here = _refused("INDEXED_HERE", namespace="code-here", header=kit.header())
    assert here.message == "acme/code-here is indexed by this deployment; it takes no shipped index"
    assert not repo.stored()


def test_a_part_is_refused_while_the_apply_is_off_or_a_replica_is_behind(
    repo: _Repo, fleet: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "code_paths_apply_enabled", False)
    off = _refused("SHIPMENTS_OFF")
    assert "LOOM_CODE_PATHS_APPLY_ENABLED" in off.message
    monkeypatch.setattr(settings, "code_paths_apply_enabled", True)

    # a live replica below the migration, no live replica, a fleet that cannot be read
    for live in ([h.PATHS_MIGRATION, h.PATHS_MIGRATION - 1], [], [RuntimeError("no heartbeat")]):
        fleet[:] = live
        with pytest.raises(OverloadedError) as behind:
            _ingest()
        assert behind.value.status_code == 503 and behind.value.extra == {"retry_after_s": 30}
        assert behind.value.message == (
            "not every replica can take a shipped index yet; retry after the rollout"
        )
    assert not repo.stored() and not repo.state

    fleet[:] = [h.PATHS_MIGRATION]
    assert _ingest().parts_received == 1


def test_the_gate_is_the_migration_that_creates_the_staging_tables() -> None:
    migrations = Path(__file__).resolve().parents[2] / "schemas" / "migrations"
    (made,) = [
        p.name
        for p in migrations.glob("*.sql")
        if "CREATE TABLE IF NOT EXISTS loom.code_paths_batches" in p.read_text()
    ]
    assert made == f"{h.PATHS_MIGRATION}_code_paths_staging.sql"
    assert "CREATE TABLE IF NOT EXISTS loom.code_paths_parts" in (migrations / made).read_text()


def test_a_part_is_refused_while_the_namespace_is_erased(
    repo: _Repo, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[tuple[str, str]] = []

    async def erased(org: str, ns: str, since: int | None = None) -> bool:
        asked.append((org, ns))
        return True

    monkeypatch.setattr(erasing, "being_erased", erased)
    with pytest.raises(ErasureRunningError, match="acme/code-x is being erased"):
        _ingest()
    assert asked == [(ORG, NS)] and not repo.stored() and not repo.state


def _erased_after_the_first_check(
    monkeypatch: pytest.MonkeyPatch, erasure: str
) -> tuple[Any, list[int]]:
    """The real erasure check, over a ledger that holds nothing at an upload's first
    read. After that read an erasure of the namespace is recorded, running or complete
    100 seconds later, and 300 seconds pass before the upload goes on. (The pinned
    clock, the `since` of each read.)"""
    clock = SimpleNamespace(now=1_700_000_000)
    monkeypatch.setattr(h, "time", SimpleNamespace(time=lambda: clock.now))
    monkeypatch.setattr(erasing, "time", SimpleNamespace(time=lambda: clock.now))
    erasures: list[int | None] = []  # the second each completed, None while it runs
    asked: list[int] = []

    async def unfinished_reaching(
        org: str, ns: str, user: Any, since_s: int, margin_s: int, **_: Any
    ) -> list[dict[str, Any]]:
        open_ = [e for e in erasures if e is None or e >= since_s - margin_s]
        if not asked:  # after the upload's first check: the erasure, then five minutes
            erasures.append(None if erasure == "running" else clock.now + 100)
            clock.now += 300
        asked.append(since_s)
        return [{"scope_type": "namespace", "scope_value": ns, "purge": 1} for _ in open_]

    monkeypatch.setattr(ledger_reads, "unfinished_reaching", unfinished_reaching)
    monkeypatch.setattr(erasing, "being_erased", BEING_ERASED)
    return clock, asked


@pytest.mark.parametrize("seq", [0, 1], ids=["part 0", "a later part"])
@pytest.mark.parametrize("erasure", ["running", "complete"])
def test_an_upload_held_up_past_an_erasure_stores_nothing(
    repo: _Repo, monkeypatch: pytest.MonkeyPatch, seq: int, erasure: str
) -> None:
    """The upload passes its first erasure check and is then held up. An erasure of the
    namespace is recorded meanwhile; in one case it has completed and is minutes old by
    the time the upload reaches its lease. Under the lease, before it inserts, the
    upload asks the ledger since the second it began: it finds the erasure either way,
    stores nothing, and answers the erasure refusal."""
    if seq:
        _ingest(0)  # the batch was started before the erasure
    clock, asked = _erased_after_the_first_check(monkeypatch, erasure)
    began, stored = clock.now, (repo.batch_inserts, repo.part_inserts)
    with pytest.raises(ErasureRunningError) as refused:
        _ingest(seq)
    assert refused.value.message == (
        "acme/code-x is being erased, or was erased since this upload began; ship to it after that"
    )
    assert (repo.batch_inserts, repo.part_inserts) == stored
    # both reads ask since the second the upload began, however long it was held up
    assert asked == [began, began] and clock.now == began + 300


@pytest.mark.parametrize("erasure", ["running", "complete"])
def test_a_refused_header_held_up_past_an_erasure_records_nothing(
    repo: _Repo, monkeypatch: pytest.MonkeyPatch, erasure: str
) -> None:
    """The refusal of a header that does not fit writes a state row of the namespace. An
    upload held up after its first erasure check, with an erasure recorded meanwhile,
    asks the ledger again under the start lease, before that row: it is answered the
    erasure refusal and writes nothing."""
    clock, asked = _erased_after_the_first_check(monkeypatch, erasure)
    began = clock.now
    theirs = kit.header(_cfg(), total_parts=2).model_copy(update={"build": "0.0.1"})
    with pytest.raises(ErasureRunningError, match="is being erased, or was erased since"):
        _ingest(header=theirs)
    assert not repo.state and not repo.stored() and asked == [began, began]


def test_a_refused_header_is_recorded_under_the_start_lease_or_not_at_all(
    repo: _Repo, locks: FakeLockTable, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The record of a refused header is written under the namespace's start lease,
    which bounds the insert and which the namespace's purge waits for. The refusal does
    not wait for the lease: while another upload holds it, and while the lease table
    does not answer, the upload is refused the same and the record is left to the next
    upload of the shipment."""
    theirs = kit.header(_cfg(), total_parts=2).model_copy(update={"build": "0.0.1"})
    name = h.start_lease_name(ORG, NS)
    locks.seed(name, "other-host:7:zz")
    assert "the indexer's build is 0.0.1" in _refused("INDEXER_MISMATCH", header=theirs).message
    assert not repo.state and locks.holder(name) == "other-host:7:zz"
    locks.keys.clear()
    locks.down = True
    assert "the indexer's build is 0.0.1" in _refused("INDEXER_MISMATCH", header=theirs).message
    assert not repo.state
    locks.down = False

    held: list[bool] = []
    set_state = repo.set_state

    async def written_under_the_lease(
        org: str, ns: str, key: str, value: str, detail: str = ""
    ) -> None:
        held.append(locks.holder(name) is not None)
        await set_state(org, ns, key, value, detail)

    monkeypatch.setattr(repo, "set_state", written_under_the_lease)
    _refused("INDEXER_MISMATCH", header=theirs)
    assert held == [True] and locks.holder(name) is None
    assert list(repo.state) == [(ORG, NS, "tier_health:ingest")] and not repo.stored()


def test_a_mismatched_header_is_refused_whole_and_recorded(repo: _Repo) -> None:
    theirs = kit.header(_cfg(), total_parts=2).model_copy(update={"build": "0.0.1"})
    refused = _refused("INDEXER_MISMATCH", header=theirs)
    assert refused.message == (
        "index shipment refused: the indexer's build is 0.0.1 and this deployment's is "
        f"{kit.header().build}; run the indexer instance at this deployment's build with "
        "the same entry settings, then ship a complete snapshot"
    )
    assert not repo.stored()
    # the one refusal that writes a row: the entry's ingest tier says why the index stopped
    (key,) = repo.state
    assert key == (ORG, NS, "tier_health:ingest")
    value, detail = repo.state[key]
    health = tier_health.parse("ingest", value)
    assert health is not None and health.failing and health.kind == detail == "shipment"
    assert "the indexer's build is 0.0.1" in health.error
    assert health.fix.startswith("A shipped index was refused or did not apply")

    # the entry's own settings count too: a header built for another scope
    other = kit.header(kit.entry(path_prefixes=("src/",)), total_parts=2)
    scope = _refused("INDEXER_MISMATCH", header=other)
    assert "the indexer's shape.path_prefixes is [\"src/\"] and this deployment's is []" in (
        scope.message
    )
    assert not repo.stored()


def test_a_shipment_built_from_another_repository_is_refused(repo: _Repo) -> None:
    """Two entries with one namespace, branch and scope have the same rows to build from
    different code. The header names the repository by its host and path, and an upload
    for another one is refused as any other difference is: another owner or name, and
    the same owner and name on another host. The same repository in another spelling
    is taken, and so is an indexer's whose remote is a local mirror, for a serving
    entry that names the bare owner and name. A remote's credential is in no header."""
    import dataclasses

    ours = _cfg()  # the bare owner and name: GitHub's
    for theirs, key in (
        ({"repo": "acme/other", "git_remote": "https://github.com/acme/other.git"}, "github.com"),
        ({"git_remote": "https://git.example.test/acme/x.git"}, "git.example.test"),
        ({"git_remote": "git@git.example.test:acme/x.git"}, "git.example.test"),
    ):
        header = kit.header(dataclasses.replace(ours, **theirs), total_parts=2)
        refused = _refused("INDEXER_MISMATCH", header=header)
        name = theirs.get("repo", "acme/x")
        assert refused.message.startswith(
            f'index shipment refused: the indexer\'s shape.repo is "{key}/{name}" and this '
            'deployment\'s is "github.com/acme/x"; '
        )
    assert not repo.stored()
    for same in (
        {"repo": "Acme/X"},
        {"git_remote": "/srv/mirrors/x.git"},
        {"git_remote": "file:///srv/mirrors/x.git"},
        {"git_remote": "https://loom:s3cret@GitHub.com/Acme/X.git"},
    ):
        header = kit.header(dataclasses.replace(ours, **same), total_parts=2)
        assert "s3cret" not in header.canonical() and "/srv/" not in header.canonical()
        assert _ingest(header=header).parts_received == 1
    assert "s3cret" not in json.dumps([row["header"] for row in repo.batches.values()])


def test_part_zero_starts_the_batch_and_later_parts_need_it(repo: _Repo) -> None:
    early = _refused("BATCH_NOT_STARTED", seq=1)
    assert early.message == (
        f"upload part 0 of batch {BATCH}, which carries its header, before part 1"
    )
    with pytest.raises(ValidationError, match="part 0 of a batch carries its header"):
        _ingest(0, header=None)
    assert not repo.stored()

    _ingest(0)
    with pytest.raises(ValidationError, match="only part 0 of a batch carries its header"):
        _ingest(1, header=kit.header(_cfg(), total_parts=2))
    with pytest.raises(ValidationError, match=r"seq 2 outside \[0, 2\)"):
        _ingest(2)
    assert sorted(repo.parts[(ORG, NS, BATCH)]) == [0]


def test_a_replayed_part_changes_nothing_and_other_content_is_refused(repo: _Repo) -> None:
    first, last = _payloads()
    _ingest(0, first)
    again = _ingest(0, first)  # the same part, with the same header
    assert (again.parts_received, again.complete) == (1, False) and repo.part_inserts == 1
    row = dict(repo.batches[(ORG, NS, BATCH)])

    other = _refused("BATCH_CONFLICT", seq=0, payload=last)
    assert other.message == (
        f"part 0 of batch {BATCH} was uploaded with other content; start a new batch"
    )
    moved = kit.header(_cfg(), total_parts=2, remote_head=kit.TIP)
    started = _refused("BATCH_CONFLICT", seq=0, payload=first, header=moved)
    assert started.message == f"batch {BATCH} was started with another header; start a new batch"
    assert repo.batches[(ORG, NS, BATCH)] == row and repo.part_inserts == 1

    # a batch the apply has settled takes no part it lacks, and still takes a replay
    for status in ("applied", "failed"):
        repo.batches[(ORG, NS, BATCH)]["status"] = status
        late = _refused("BATCH_CONFLICT", seq=1, payload=last)
        assert late.message == f"batch {BATCH} is already {status}"
        assert _ingest(0, first).parts_received == 1
    assert repo.part_inserts == 1 and repo.batches[(ORG, NS, BATCH)]["status"] == "failed"


def test_a_batch_whose_apply_has_begun_takes_no_part(repo: _Repo) -> None:
    """A stored part expires before its batch row and the row's cursor do. A begun batch
    whose part is gone has no hash left to hold an upload of that number to, and its
    cursor was counted in the bytes that are gone: it takes no part, with the content
    it had or with other. A batch that has not begun still takes a part it lacks."""
    first, last = _payloads()
    key = (ORG, NS, BATCH)
    _ingest(0, first)
    assert _ingest(1, last).complete
    del repo.parts[key][1]  # the part expired
    assert _ingest(1, last).complete  # not begun: the missing part is taken again
    assert repo.part_inserts == 3

    repo.batches[key]["cursor"] = "0:0:" + "0" * 64  # the apply began
    del repo.parts[key][1]
    for payload in (last, fmt._encoded(b"other bytes\n")):
        refused = _refused("BATCH_CONFLICT", seq=1, payload=payload)
        assert refused.message == (
            f"batch {BATCH} is being applied and part 1 of it is no longer stored; "
            "start a new batch"
        )
    assert repo.part_inserts == 3 and sorted(repo.parts[key]) == [0]
    # a part that is still stored is a replay, as for any batch
    assert _ingest(0, first).parts_received == 1 and repo.part_inserts == 3


def test_a_batch_failed_before_the_part_s_lease_takes_no_part(
    repo: _Repo, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The part's first check finds the batch pending. Before its lease is held the
    apply fails the batch with no cursor (its entry was removed): under the lease the
    row is read again, and the part is refused as the first check would refuse it."""
    first, last = _payloads()
    key = (ORG, NS, BATCH)
    _ingest(0, first)
    leased = h._leased

    def failed_meanwhile(*args: Any, **kw: Any) -> Any:
        if repo.batches[key]["status"] == "pending":
            repo.batches[key]["status"] = "failed"  # the apply, between the two checks
        return leased(*args, **kw)

    monkeypatch.setattr(h, "_leased", failed_meanwhile)
    refused = _refused("BATCH_CONFLICT", seq=1, payload=last)
    assert refused.message == f"batch {BATCH} is already failed"
    assert sorted(repo.parts[key]) == [0] and repo.part_inserts == 1
    assert repo.batches[key]["cursor"] == ""


def test_a_batch_takes_parts_only_in_its_first_six_days(
    repo: _Repo, locks: FakeLockTable, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A batch takes a part it lacks for six days after it was started: less than the
    seven days a stored part lasts, so no batch is completed over parts that have
    expired, and far inside the thirty days of its row, so the row is there when the
    part lands and a namespace's purge finds it. Past that the part is refused, and so
    is one whose batch row is gone by the time the part is stored."""
    first, last = _payloads()
    key = (ORG, NS, BATCH)
    _ingest(0, first)
    started = repo.batches[key]["created_at"]
    window = timedelta(days=h.PARTS_WINDOW_DAYS)
    assert window == timedelta(days=6)

    monkeypatch.setattr(h, "naive_utc_now", lambda: started + window)  # its last moment
    assert _ingest(1, last).complete and repo.part_inserts == 2
    del repo.parts[key][1]  # the part's row is gone
    monkeypatch.setattr(h, "naive_utc_now", lambda: started + window + timedelta(seconds=1))
    refused = _refused("BATCH_CONFLICT", seq=1, payload=last)
    assert refused.message == (
        f"batch {BATCH} was started more than 6 days ago and takes no further part; "
        "start a new batch"
    )
    assert repo.part_inserts == 2 and sorted(repo.parts[key]) == [0]
    # a part that is still stored is a replay, as for any batch
    assert _ingest(0, first).parts_received == 1 and repo.part_inserts == 2

    # the batch row is gone when the part is stored: no part is stored beside no row
    monkeypatch.setattr(h, "naive_utc_now", lambda: started)
    read_hash = repo.paths_part_hash

    async def gone_under_the_lease(org: str, ns: str, batch_id: str, seq: int) -> str:
        if locks.keys:  # the read under the part's lease
            repo.batches.pop(key, None)
        return await read_hash(org, ns, batch_id, seq)

    monkeypatch.setattr(repo, "paths_part_hash", gone_under_the_lease)
    refused = _refused("BATCH_CONFLICT", seq=1, payload=last)
    assert refused.message == f"batch {BATCH} is no longer stored; start a new batch"
    assert repo.part_inserts == 2


def test_a_part_over_the_cap_or_not_gzip_is_refused(
    repo: _Repo, monkeypatch: pytest.MonkeyPatch
) -> None:
    for payload, why in (
        ("not base64 !", "the part is not base64 text"),
        ("e30=", "the part is not a gzip member"),  # base64 of `{}`
    ):
        with pytest.raises(ValidationError, match=why):
            _ingest(0, payload)
    monkeypatch.setattr(fmt, "MAX_PART_CHARS", 64)
    with pytest.raises(ValidationError, match="a part is at most 64 characters"):
        _ingest(0, _payloads()[0])
    assert not repo.stored() and not repo.state


def test_status_lists_the_missing_parts_and_the_indexed_commit(repo: _Repo) -> None:
    with pytest.raises(NotFoundError, match="paths batch not found"):
        _status()
    with pytest.raises(ValidationError, match="batch_id is not a UUID"):
        _status(batch_id="not-a-uuid")

    payloads = _payloads(5)
    _ingest(0, payloads[0], header=kit.header(_cfg(), total_parts=5, paths=40))
    _ingest(3, payloads[3])
    out = _status()
    assert (out.status, out.parts_received, out.total_parts) == ("pending", 2, 5)
    assert out.missing_parts == [1, 2, 4]
    assert (out.paths, out.paths_applied, out.commit_sha) == (40, 0, kit.COMMIT)
    assert (out.error, out.applied_at, out.git_head) == ("", "", "")

    # the apply's progress and outcome, and the namespace's indexed commit
    batch = repo.batches[(ORG, NS, BATCH)]
    batch.update(status="failed", paths_applied=25, error="VALIDATION_FAILED: a bad line")
    repo.state[(ORG, NS, "git_head")] = (kit.BASE, "snapshot")
    out = _status()
    assert (out.status, out.paths_applied, out.git_head) == ("failed", 25, kit.BASE)
    assert out.error == "VALIDATION_FAILED: a bad line"
    # an error in no shape Loom writes for a caller is not shown
    batch.update(error="Code: 241. DB::Exception: memory limit at 203.0.113.7")
    assert _status().error == "the apply failed; the error is in the server log"

    # more missing parts than the answer lists: the first thousand
    repo.batches[(ORG, NS, BATCH)]["total_parts"] = 1500
    out = _status()
    assert out.missing_parts[:3] == [1, 2, 4] and len(out.missing_parts) == h.MISSING_PARTS_SHOWN


def test_the_stored_rows_carry_the_calls_org_and_namespace(repo: _Repo) -> None:
    """A header names no org, and the namespace in its shape is compared with the
    entry's, never used to place a row: the batch and its parts are stored under the org
    and namespace the call was authorized on."""
    first, last = _payloads()
    head = kit.header(_cfg(ORG, "code-y"), total_parts=2)
    assert "org" not in head.model_dump() and head.shape["namespace"] == '"code-y"'
    _ingest(0, first, namespace="code-y", header=head)
    assert set(repo.batches) == set(repo.parts) == {(ORG, "code-y", BATCH)}

    # the same batch id under another namespace is another batch: not found, not started
    with pytest.raises(NotFoundError):
        _status()
    _refused("BATCH_NOT_STARTED", seq=1, payload=last)
    assert _status(namespace="code-y").parts_received == 1
    # a header built for another namespace is refused there, not stored where it names
    refused = _refused("INDEXER_MISMATCH", seq=0, payload=first, header=head)
    assert 'shape.namespace is "code-y" and this deployment\'s is "code-x"' in refused.message
    assert set(repo.batches) == {(ORG, "code-y", BATCH)}
    # an org the deployment holds no such entry under takes nothing
    with pytest.raises(NotFoundError, match="other-org/code-y has no repository entry"):
        _ingest(0, first, org="other-org", namespace="code-y", header=head)
    _ingest(0, first)
    assert set(repo.batches) == {(ORG, "code-y", BATCH), (ORG, NS, BATCH)}
    assert repo.parts[(ORG, NS, BATCH)].keys() == {0}

    # an org or a namespace is no field of a header
    for field in ("org", "namespace"):
        with pytest.raises(InputValidationError) as extra:
            CodePathsIngestInput(
                batch_id=BATCH, seq=0, payload=first, header={**head.model_dump(), field: "x"}
            )
        assert [e["loc"] for e in extra.value.errors()] == [("header", field)]


@pytest.mark.parametrize("batch_id", ["not-a-uuid-at-all", "g" * 32, "12345678"])
def test_a_batch_id_that_is_not_a_uuid_is_refused_at_the_input(batch_id: str) -> None:
    with pytest.raises(InputValidationError, match="must be a UUID"):
        CodePathsIngestInput(batch_id=batch_id, seq=0, payload="H4sI")
    assert CodePathsIngestInput.model_json_schema()["properties"]["batch_id"]["format"] == "uuid"


@pytest.mark.parametrize("spelling", ["hex", "dashed"])
def test_both_uuid_spellings_are_accepted_as_sent(repo: _Repo, spelling: str) -> None:
    batch_id = uuid.UUID(int=9).hex if spelling == "hex" else str(uuid.UUID(int=9))
    out = _ingest(0, batch_id=batch_id, header=kit.header(_cfg(), total_parts=1))
    assert out.complete is True and out.batch_id == batch_id


def test_a_batch_is_created_after_every_batch_its_namespace_holds(repo: _Repo) -> None:
    """A namespace's batches apply oldest first: one started on a replica whose clock is
    behind is still created after the batches the namespace holds."""
    ahead = datetime(2999, 1, 1)
    repo.batches[(ORG, NS, "earlier")] = {"created_at": ahead}
    repo.batches[(ORG, "code-y", "elsewhere")] = {"created_at": datetime(3999, 1, 1)}
    _ingest(0)
    assert repo.batches[(ORG, NS, BATCH)]["created_at"] == datetime(2999, 1, 1, 0, 0, 1)


async def test_two_starts_that_overlap_are_created_a_second_apart_in_lease_order(
    repo: _Repo, locks: FakeLockTable, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The apply takes a namespace's batches by creation time, to the second. A part 0
    that arrives between another start's read of the newest time and its insert would
    read the same time: the namespace's start lease refuses it until that batch is
    stored, and its retry is created a second later."""
    monkeypatch.setattr(h, "naive_utc_now", lambda: NOW)
    first, second = str(uuid.UUID(int=1)), str(uuid.UUID(int=2))
    lease = h.start_lease_name(ORG, NS)
    newest = repo.newest_paths_batch_at
    overlapped: list[OverloadedError] = []

    async def newest_while_another_part_zero_arrives(org: str, ns: str) -> datetime | None:
        at = await newest(org, ns)
        if not overlapped:  # the first start: under its lease, before its insert
            assert locks.holder(lease) is not None
            with pytest.raises(OverloadedError) as busy:
                await h.handle_code_paths_ingest(_part(0, batch_id=second))
            overlapped.append(busy.value)
        return at

    monkeypatch.setattr(repo, "newest_paths_batch_at", newest_while_another_part_zero_arrives)
    assert (await h.handle_code_paths_ingest(_part(0, batch_id=first))).parts_received == 1
    (busy,) = overlapped
    assert busy.status_code == 503 and busy.extra == {"retry_after_s": 1}
    assert set(repo.batches) == {(ORG, NS, first)} and locks.holder(lease) is None

    assert (await h.handle_code_paths_ingest(_part(0, batch_id=second))).parts_received == 1
    start = NOW.replace(microsecond=0)
    created = [repo.batches[(ORG, NS, batch_id)]["created_at"] for batch_id in (first, second)]
    assert created == [start, start + timedelta(seconds=1)]
    assert locks.holder(lease) is None


def test_a_start_lease_another_upload_holds_answers_a_retry(
    repo: _Repo, locks: FakeLockTable
) -> None:
    lease = h.start_lease_name(ORG, NS)
    assert lease == "code_paths_start:acme/code-x"
    assert h.start_lease_name("a/b", "c d") == "code_paths_start:a%2Fb/c%20d"
    locks.seed(lease, "other-replica:7:zz")
    with pytest.raises(OverloadedError) as busy:
        _ingest(0)
    assert busy.value.status_code == 503 and busy.value.extra == {"retry_after_s": 1}
    assert busy.value.message == "another shipment of this namespace is being started; retry"
    assert not repo.stored() and locks.holder(lease) == "other-replica:7:zz"
    # the lease is the namespace's: another namespace's batch starts meanwhile
    elsewhere = kit.header(_cfg(ORG, "code-y"), total_parts=2)
    assert _ingest(0, namespace="code-y", header=elsewhere).parts_received == 1

    # the other upload is done: the batch starts, and its lease is released after
    del locks.keys[lease]
    assert _ingest(0).parts_received == 1 and locks.holder(lease) is None
    # only a start takes the lease: a later part and a replay of part 0 do not wait for it
    locks.seed(lease, "other-replica:7:zz")
    assert _ingest(1).complete is True and _ingest(0).parts_received == 2
    assert repo.batch_inserts == 2 and repo.part_inserts == 3


def test_a_lease_store_that_cannot_be_asked_starts_no_batch(
    repo: _Repo, locks: FakeLockTable
) -> None:
    """Without the lease two starts could read one newest time, so none starts."""
    locks.down = True
    with pytest.raises(OverloadedError) as unasked:
        _ingest(0)
    assert unasked.value.status_code == 503 and unasked.value.extra == {"retry_after_s": 1}
    assert unasked.value.message == (
        "the lease a shipment of this namespace starts under is not available; retry"
    )
    assert not repo.stored() and repo.batch_inserts == 0 and not repo.state

    locks.down = False
    assert _ingest(0).parts_received == 1
    # a started batch and a stored part need no lease: a replay is taken all the same
    locks.down = True
    assert _ingest(0).parts_received == 1 and repo.batch_inserts == 1


@pytest.mark.parametrize("header", ["the same header", "another header"])
async def test_two_uploads_of_part_zero_of_one_batch_end_as_one_row(
    repo: _Repo, monkeypatch: pytest.MonkeyPatch, header: str
) -> None:
    """Both uploads looked the batch up before either started it. The one that takes the
    start lease second looks again under it: it finds the row, writes none, and its
    header is held to the stored one."""
    first, _ = _payloads()
    read = repo.get_paths_batch
    stored: list[dict[str, Any]] = []

    async def read_before_the_other_upload_starts_it(
        org: str, ns: str, batch_id: str
    ) -> dict[str, Any] | None:
        row = await read(org, ns, batch_id)
        if not stored:  # the other upload runs whole after this one's first look
            stored.append({})
            assert (await h.handle_code_paths_ingest(_part(0, first))).parts_received == 1
            stored[0] = dict(repo.batches[(ORG, NS, BATCH)])
        return row

    monkeypatch.setattr(repo, "get_paths_batch", read_before_the_other_upload_starts_it)
    if header == "the same header":
        assert (await h.handle_code_paths_ingest(_part(0, first))).parts_received == 1
    else:
        moved = kit.header(_cfg(), total_parts=2, remote_head=kit.TIP)
        with pytest.raises(ValidationError) as conflict:
            await h.handle_code_paths_ingest(_part(0, first, header=moved))
        assert conflict.value.to_detail()["code"] == "BATCH_CONFLICT"
        assert conflict.value.message == (
            f"batch {BATCH} was started with another header; start a new batch"
        )
    assert (repo.batch_inserts, repo.part_inserts) == (1, 1)
    assert repo.batches == {(ORG, NS, BATCH): stored[0]}


@pytest.mark.parametrize("content", ["other content", "the same content"])
async def test_two_uploads_of_one_part_end_as_one_stored_part(
    repo: _Repo, monkeypatch: pytest.MonkeyPatch, content: str
) -> None:
    """Both uploads found the part missing before either stored it. The one that takes
    the part's lease second reads its hash again under it: the same content is a replay
    and other content is refused, so the apply never finds two rows of one part."""
    first, last = _payloads()
    await h.handle_code_paths_ingest(_part(0, first))
    read = repo.paths_part_hash
    found: list[str] = []

    async def read_before_the_other_upload_stores_it(
        org: str, ns: str, batch_id: str, seq: int
    ) -> str:
        stored = await read(org, ns, batch_id, seq)
        if seq == 1 and not found:  # the other upload runs whole after this one's first look
            found.append(stored)
            assert (await h.handle_code_paths_ingest(_part(1, last))).complete is True
        return stored

    monkeypatch.setattr(repo, "paths_part_hash", read_before_the_other_upload_stores_it)
    if content == "the same content":
        assert (await h.handle_code_paths_ingest(_part(1, last))).complete is True
    else:
        with pytest.raises(ValidationError) as conflict:
            await h.handle_code_paths_ingest(_part(1, first))
        assert conflict.value.to_detail()["code"] == "BATCH_CONFLICT"
        assert conflict.value.message == (
            f"part 1 of batch {BATCH} was uploaded with other content; start a new batch"
        )
    assert found == [""] and repo.part_inserts == 2  # part 0, and part 1 once
    assert repo.parts[(ORG, NS, BATCH)][1] == (last, hashlib.sha256(last.encode()).hexdigest())


def test_a_part_is_stored_under_its_own_lease(repo: _Repo, locks: FakeLockTable) -> None:
    payloads = _payloads(3)
    _ingest(0, payloads[0], header=kit.header(_cfg(), total_parts=3))
    lease = h.part_lease_name(ORG, NS, BATCH, 1)
    assert lease == f"code_paths_part:acme/code-x/{BATCH}/1"
    # both spellings of a batch id name one part
    assert h.part_lease_name(ORG, NS, uuid.UUID(BATCH).hex, 1) == lease
    assert h.part_lease_name("a/b", "c d", BATCH, 0) == f"code_paths_part:a%2Fb/c%20d/{BATCH}/0"

    locks.seed(lease, "other-replica:7:zz")
    with pytest.raises(OverloadedError) as busy:
        _ingest(1, payloads[1])
    assert busy.value.status_code == 503 and busy.value.extra == {"retry_after_s": 1}
    assert busy.value.message == "another upload of this part is being stored; retry"
    assert repo.part_inserts == 1 and locks.holder(lease) == "other-replica:7:zz"
    # the lease is the part's: another part of the batch is stored meanwhile
    assert _ingest(2, payloads[2]).parts_received == 2

    # a lease store that does not answer stores nothing either
    del locks.keys[lease]
    locks.down = True
    with pytest.raises(OverloadedError) as unasked:
        _ingest(1, payloads[1])
    assert unasked.value.status_code == 503 and unasked.value.extra == {"retry_after_s": 1}
    assert unasked.value.message == "the lease this part is stored under is not available; retry"
    assert repo.part_inserts == 2

    locks.down = False
    assert _ingest(1, payloads[1]).complete is True
    assert repo.part_inserts == 3 and locks.keys == {}


async def _cancelled_before_the_store_answers(
    repo: _Repo, monkeypatch: pytest.MonkeyPatch, insert: str, part: CodePathsIngestInput
) -> Callable[[], Awaitable[None]]:
    """Send `part` and cancel its request once the repository's `insert` statement is
    sent and not answered. Returns the call that lands that statement: one sent before
    the cancellation still reaches the store."""
    stored = getattr(repo, insert)
    sent = asyncio.Event()
    in_flight: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    async def sent_and_not_answered(*args: Any, **kw: Any) -> None:
        rmt_carry.note_send(f"{insert} of a cancelled request")  # as the client notes it
        in_flight.append((args, kw))
        sent.set()
        await asyncio.Event().wait()

    with monkeypatch.context() as patched:
        patched.setattr(repo, insert, sent_and_not_answered)
        request = asyncio.create_task(h.handle_code_paths_ingest(part))
        async with asyncio.timeout(30):
            await sent.wait()
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
    ((args, kw),) = in_flight

    async def land() -> None:
        await stored(*args, **kw)

    return land


async def test_a_start_cancelled_before_its_insert_answers_holds_the_next_start_back(
    repo: _Repo, locks: FakeLockTable, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The request of a part 0 is cancelled after its batch row was sent and before the
    store answered: the row may still land. A lease released then would let the next
    start read the newest time without that row and take the same second. The lease
    stands until it expires, by when the row has landed or can no longer land."""
    monkeypatch.setattr(h, "naive_utc_now", lambda: NOW)
    first, second = str(uuid.UUID(int=1)), str(uuid.UUID(int=2))
    lease = h.start_lease_name(ORG, NS)
    land = await _cancelled_before_the_store_answers(
        repo, monkeypatch, "insert_paths_batch", _part(0, batch_id=first)
    )
    assert locks.holder(lease) is not None and not repo.stored()

    with pytest.raises(OverloadedError) as busy:
        await h.handle_code_paths_ingest(_part(0, batch_id=second))
    assert busy.value.status_code == 503 and busy.value.extra == {"retry_after_s": 1}
    assert busy.value.message == "another shipment of this namespace is being started; retry"
    assert not repo.stored()

    await land()  # the first batch's row lands after all
    locks.advance(h._START_LEASE_TTL_S + 1)  # and its lease expires on the store's clock
    assert (await h.handle_code_paths_ingest(_part(0, batch_id=second))).parts_received == 1
    start = NOW.replace(microsecond=0)
    created = [repo.batches[(ORG, NS, batch_id)]["created_at"] for batch_id in (first, second)]
    assert created == [start, start + timedelta(seconds=1)]
    assert locks.holder(lease) is None


async def test_a_part_upload_cancelled_before_its_insert_answers_keeps_the_parts_lease(
    repo: _Repo, locks: FakeLockTable, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The same for a part: other content for it is not stored beside an insert that
    may still land. Once that insert has landed, the part is found stored before any
    lease is asked for."""
    first, last = _payloads()
    await h.handle_code_paths_ingest(_part(0, first))
    lease = h.part_lease_name(ORG, NS, BATCH, 1)
    land = await _cancelled_before_the_store_answers(
        repo, monkeypatch, "insert_paths_part", _part(1, last)
    )
    assert locks.holder(lease) is not None and repo.part_inserts == 1

    with pytest.raises(OverloadedError) as busy:
        await h.handle_code_paths_ingest(_part(1, first))  # other content for part 1
    assert busy.value.extra == {"retry_after_s": 1} and repo.part_inserts == 1
    assert busy.value.message == "another upload of this part is being stored; retry"

    await land()
    assert locks.holder(lease) is not None  # the lease still stands
    assert (await h.handle_code_paths_ingest(_part(1, last))).complete is True  # a replay
    with pytest.raises(ValidationError) as conflict:
        await h.handle_code_paths_ingest(_part(1, first))
    assert conflict.value.to_detail()["code"] == "BATCH_CONFLICT"
    assert repo.part_inserts == 2
    assert repo.parts[(ORG, NS, BATCH)][1] == (last, hashlib.sha256(last.encode()).hexdigest())
