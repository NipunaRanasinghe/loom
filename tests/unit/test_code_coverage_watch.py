"""code.coverage.watch / code.coverage.unwatch and the code_coverage_notify
worker: one `code.coverage.ready` event per watched commit once every index
tier covers it, over a real git history and stub ClickHouse repositories."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.code.api import models_coverage_watch as ops
from server.code.app import coverage_watch as h
from server.code.app import watches as svc
from server.code.app.index import commit_coverage as cc
from server.code.domain.coverage_watch import CoverageWatch
from server.code.store import coverage_watches as wrepo
from server.code.store import pg_coverage_watches as pg_watches
from server.code.workers import coverage_notify as code_coverage_notify
from server.core.errors import AuthInsufficientError, NotFoundError, ValidationError
from server.operations.registry import OPERATIONS_BY_NAME
from tests.unit.claims_fake import memory_claims

ORG, NS, INBOX = "acme", "code-app", "reviewer-bot"
# The server clock task events are stamped from, far from any host clock.
SERVER_NOW_US = 1_800_000_000_000_000


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
        env={
            "GIT_AUTHOR_NAME": "t",
            "GIT_AUTHOR_EMAIL": "t@t",
            "GIT_COMMITTER_NAME": "t",
            "GIT_COMMITTER_EMAIL": "t@t",
            "HOME": str(cwd),
            "PATH": "/usr/bin:/bin",
        },
    ).stdout.strip()


class Fake:
    """The watch table (replacing by key like FINAL would), task_events, the
    index state and the inbox registry."""

    def __init__(self, git_dir: str) -> None:
        self.git_dir = git_dir
        self.watches: dict[tuple[str, str, str, str], CoverageWatch] = {}
        self.events: list[dict[str, Any]] = []
        self.state: dict[str, dict[str, Any]] = {}
        self.inboxes = {(ORG, INBOX): {"org": ORG, "inbox": INBOX, "owner_namespace": "bots"}}
        self.fail_watch_writes = 0

    def set_heads(self, fast: str, clang: str) -> None:
        self.state = {"git_head": {"value": fast}, "scip_commit": {"value": clang}}

    async def fetch_watch(self, org, ns, sha, inbox):
        row = self.watches.get((org, ns, sha, inbox))
        return None if row is None or row.is_deleted else row

    async def pending_watches(self, *, limit=5000, refused=()):
        rows = [r for r in self.watches.values() if not r.is_deleted]
        return [r for r in rows if r.delivered_at is None][:limit]

    async def insert_watch_version(self, row):
        if self.fail_watch_writes:
            self.fail_watch_writes -= 1
            raise RuntimeError("process died")
        key = (row.org, row.namespace, row.commit_sha, row.inbox)
        old = self.watches.get(key)
        if old is None or row.version > old.version:
            self.watches[key] = row

    async def ready_event_exists(self, org, inbox, task_id):
        await asyncio.sleep(0.01)  # a racing delivery runs meanwhile
        return any(
            e["org"] == org and e["inbox"] == inbox and e["task_id"] == task_id for e in self.events
        )

    async def insert_ready_event(self, row):
        self.events.append(dict(row))
        return True

    async def fetch_inbox(self, org, inbox):
        return self.inboxes.get((org, inbox))


@pytest.fixture()
def history(tmp_path: Path) -> tuple[str, list[str]]:
    _git(tmp_path, "init", "-q", "-b", "master")
    shas = []
    for name in "ABC":
        (tmp_path / "f").write_text(name)
        _git(tmp_path, "add", "f")
        _git(tmp_path, "commit", "-q", "-m", name)
        shas.append(_git(tmp_path, "rev-parse", "HEAD"))
    cc.reset()
    return str(tmp_path / ".git"), shas


@pytest.fixture()
def fake(history: tuple[str, list[str]], monkeypatch: pytest.MonkeyPatch) -> Fake:
    from server.code.domain.index import repos
    from server.code.store import index as code_repo
    from server.tasks.store import repo as tasks_repo

    f = Fake(history[0])
    for name in (
        "fetch_watch",
        "pending_watches",
        "insert_watch_version",
        "ready_event_exists",
        "insert_ready_event",
    ):
        monkeypatch.setattr(wrepo, name, getattr(f, name))
    monkeypatch.setattr(tasks_repo, "fetch_inbox", f.fetch_inbox)

    async def server_version(floor: int = 0) -> int:
        return SERVER_NOW_US

    monkeypatch.setattr(tasks_repo, "server_version", server_version)
    memory_claims(monkeypatch)

    class _State:
        async def all_state(self, org, ns):
            return f.state

        async def get_state(self, org, ns, key):
            return str((f.state.get(key) or {}).get("value") or "")

        async def all_state_many(self, pairs):
            return {p: f.state for p in pairs}

    monkeypatch.setattr(code_repo, "CodeRepo", _State)
    cfg = SimpleNamespace(org=ORG, namespace=NS, git_dir=f.git_dir, scip_producer="clang")
    monkeypatch.setattr(
        repos, "repo_for_namespace", lambda o, n: cfg if (o, n) == (ORG, NS) else None
    )
    return f


def _watch(commit: str, **over: Any) -> ops.CodeCoverageWatchInput:
    return ops.CodeCoverageWatchInput(
        **{"org": ORG, "namespace": NS, "commit": commit, "inbox": INBOX, **over}
    )


def test_both_ops_are_registered_viewer_ops() -> None:
    for name in ("code.coverage.watch", "code.coverage.unwatch"):
        assert OPERATIONS_BY_NAME[name].required_role.name == "VIEWER"


@pytest.mark.asyncio
async def test_watch_then_the_pass_once_covered_emits_one_event(
    fake: Fake, history: tuple[str, list[str]]
) -> None:
    _, (a, b, c) = history
    fake.set_heads(fast=c, clang=a)  # the compiler tier has not reached B
    out = await h.handle_code_coverage_watch(_watch(b))
    assert not out.ready and not out.emitted and out.delivered_at is None
    assert out.commit_coverage is not None and out.commit_coverage.waiting_on == ["C++"]
    assert out.event_id == wrepo.event_id(ORG, NS, b, INBOX)

    got = await code_coverage_notify.run_pass()
    assert (got.pending, got.delivered, got.emitted) == (1, 0, 0) and not fake.events

    fake.set_heads(fast=c, clang=b)
    got = await code_coverage_notify.run_pass()
    assert (got.delivered, got.emitted) == (1, 1)
    [event] = fake.events
    assert event["event"] == "code.coverage.ready" and event["inbox"] == INBOX
    assert event["task_id"] == out.event_id
    # seq / ts from the server clock, so the task cursors order it across replicas
    assert event["seq"] == event["version"] == SERVER_NOW_US
    assert event["ts"] == datetime.fromtimestamp(SERVER_NOW_US / 1e6, UTC).replace(tzinfo=None)
    payload = json.loads(event["patch"])
    assert payload["namespace"] == NS and payload["commit"] == b
    assert payload["tiers"] == [{"producer": "clang", "label": "C++", "watermark": b}]
    assert fake.watches[(ORG, NS, b, INBOX)].delivered_at is not None

    # a second pass has nothing pending and emits nothing
    got = await code_coverage_notify.run_pass()
    assert (got.pending, got.emitted) == (0, 0) and len(fake.events) == 1


@pytest.mark.asyncio
async def test_a_crash_between_the_event_and_the_watch_update_does_not_duplicate(
    fake: Fake, history: tuple[str, list[str]]
) -> None:
    _, (a, b, c) = history
    fake.set_heads(fast=c, clang=a)
    await h.handle_code_coverage_watch(_watch(b))
    fake.set_heads(fast=c, clang=c)
    fake.fail_watch_writes = 1  # the event lands, the delivered version does not
    got = await code_coverage_notify.run_pass()
    assert got.delivered == 0 and len(fake.events) == 1
    assert fake.watches[(ORG, NS, b, INBOX)].delivered_at is None

    got = await code_coverage_notify.run_pass()
    assert (got.delivered, got.emitted) == (1, 0) and len(fake.events) == 1
    assert fake.watches[(ORG, NS, b, INBOX)].delivered_at is not None


@pytest.mark.asyncio
async def test_two_racing_deliveries_report_one_emitted_event(
    fake: Fake, history: tuple[str, list[str]]
) -> None:
    from server.code.domain.index import repos

    _, (a, b, c) = history
    fake.set_heads(fast=c, clang=a)
    await h.handle_code_coverage_watch(_watch(b))
    fake.set_heads(fast=c, clang=c)
    watch = fake.watches[(ORG, NS, b, INBOX)]
    coverage = await svc.coverage_for(repos.repo_for_namespace(ORG, NS), b, fake.state)

    # The event check yields, so without the delivery's lease both deliverers
    # would check before either posted.
    (first, _), (second, _) = await asyncio.gather(
        svc.deliver(watch, coverage), svc.deliver(watch, coverage)
    )
    assert (first, second) == (True, False) and len(fake.events) == 1


@pytest.mark.asyncio
async def test_a_delivery_whose_lease_is_held_or_unavailable_posts_nothing(
    fake: Fake, history: tuple[str, list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core import leases
    from server.core.errors import PreconditionFailedError

    _, (a, b, c) = history
    fake.set_heads(fast=c, clang=a)
    await h.handle_code_coverage_watch(_watch(b))
    watch = fake.watches[(ORG, NS, b, INBOX)]

    async def still_held(name: str, **_: Any) -> None:
        return None  # another delivery kept the event past the wait

    monkeypatch.setattr(leases, "take", still_held)
    with pytest.raises(PreconditionFailedError) as held:
        await svc.deliver(watch, {"tiers": []})
    assert held.value.status_code == 409

    async def keeper_down(name: str, **_: Any) -> None:
        raise leases.LeaseUnavailable("the lease store did not answer", operation=name)

    monkeypatch.setattr(leases, "take", keeper_down)
    with pytest.raises(leases.LeaseUnavailable) as down:
        await svc.deliver(watch, {"tiers": []})
    assert down.value.status_code == 503
    assert not fake.events
    assert fake.watches[(ORG, NS, b, INBOX)].delivered_at is None


@pytest.mark.asyncio
async def test_two_racing_first_watches_post_one_event(
    fake: Fake, history: tuple[str, list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    # A client retry after a timeout: both calls missed the watch and the
    # event, so each built its own watch (with its own version) and delivered.
    _, (a, b, c) = history
    fake.set_heads(fast=c, clang=c)

    async def nothing_yet(*args: Any) -> None:
        return None

    monkeypatch.setattr(wrepo, "fetch_watch", nothing_yet)
    first, second = await asyncio.gather(
        h.handle_code_coverage_watch(_watch(b)), h.handle_code_coverage_watch(_watch(b))
    )
    # Either may take the lease first; exactly one emits.
    assert sorted([first.emitted, second.emitted]) == [False, True]
    assert len(fake.events) == 1


@pytest.mark.asyncio
async def test_watching_a_covered_commit_emits_at_once_and_a_rewatch_does_not(
    fake: Fake, history: tuple[str, list[str]]
) -> None:
    _, (a, b, c) = history
    fake.set_heads(fast=c, clang=c)
    out = await h.handle_code_coverage_watch(_watch(a[:10]))  # an abbreviation resolves
    assert out.commit == a and out.ready and out.emitted and out.delivered_at is not None
    assert len(fake.events) == 1
    again = await h.handle_code_coverage_watch(_watch(a))
    assert again.ready and not again.emitted and len(fake.events) == 1
    assert (await code_coverage_notify.run_pass()).pending == 0


@pytest.mark.asyncio
async def test_a_commit_the_index_has_not_reached_is_watched_by_its_full_sha(
    fake: Fake, history: tuple[str, list[str]]
) -> None:
    """The mirror runs ahead of the index. Until the index reaches a commit the answer
    is the one for a commit the mirror lacks: an abbreviation does not resolve, the
    coverage names no tier, and a compiler tier already past the commit says nothing."""
    _, (a, _b, c) = history
    fake.set_heads(fast=a, clang=c)
    with pytest.raises(ValidationError, match="not in the mirror yet"):
        await h.handle_code_coverage_watch(_watch(c[:10]))
    args = {"org": ORG, "namespace": NS, "commit": c[:10], "inbox": INBOX}
    with pytest.raises(ValidationError, match="not in the mirror yet"):
        await h.handle_code_coverage_unwatch(ops.CodeCoverageUnwatchInput(**args))
    out = await h.handle_code_coverage_watch(_watch(c))
    assert out.commit == c and not out.ready and not out.emitted
    coverage = out.commit_coverage
    assert coverage is not None and not coverage.in_mirror and coverage.fast is None
    assert [t.covered for t in coverage.tiers] == [None]
    assert coverage.waiting_on == ["commit not in the index's mirror yet"]
    unknown = await svc.coverage_for(
        SimpleNamespace(git_dir=fake.git_dir, scip_producer="clang"), "f" * 40, fake.state
    )
    assert coverage.model_dump() == {**unknown, "commit": c}

    fake.set_heads(fast=c, clang=c)
    got = await code_coverage_notify.run_pass()
    assert (got.delivered, got.emitted) == (1, 1) and len(fake.events) == 1


@pytest.mark.asyncio
async def test_unwatch_drops_the_watch(fake: Fake, history: tuple[str, list[str]]) -> None:
    _, (a, b, c) = history
    fake.set_heads(fast=a, clang=a)
    await h.handle_code_coverage_watch(_watch(c))
    args = {"org": ORG, "namespace": NS, "commit": c, "inbox": INBOX}
    out = await h.handle_code_coverage_unwatch(ops.CodeCoverageUnwatchInput(**args))
    assert out.removed
    fake.set_heads(fast=c, clang=c)
    got = await code_coverage_notify.run_pass()
    assert got.pending == 0 and not fake.events
    out = await h.handle_code_coverage_unwatch(ops.CodeCoverageUnwatchInput(**args))
    assert not out.removed


@pytest.mark.asyncio
async def test_refusals(
    fake: Fake, history: tuple[str, list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import authz

    _, (a, _b, _c) = history
    fake.set_heads(fast=a, clang=a)
    with pytest.raises(NotFoundError):
        await h.handle_code_coverage_watch(_watch(a, inbox="nobody"))
    with pytest.raises(NotFoundError):
        await h.handle_code_coverage_watch(_watch(a, namespace="code-unknown"))
    with pytest.raises(ValidationError):
        await h.handle_code_coverage_watch(_watch("0123456789abcdef"))  # not in the mirror
    with pytest.raises(ValidationError):
        await h.handle_code_coverage_watch(_watch("zzzzzzzz"))

    async def _viewer_only(org, ns, role, *, hides_answer=True):
        return role.name == "VIEWER"

    monkeypatch.setattr(authz, "row_in_scope", _viewer_only)
    with pytest.raises(AuthInsufficientError, match="inbox"):
        await h.handle_code_coverage_watch(_watch(a))

    async def _no_inbox_access(org, ns, role, *, hides_answer=True):
        return ns == NS  # the code namespace only: the inbox's owner is unreadable

    monkeypatch.setattr(authz, "row_in_scope", _no_inbox_access)
    with pytest.raises(NotFoundError, match="not registered"):
        await h.handle_code_coverage_watch(_watch(a))  # never confirms the inbox exists

    async def _no_code_access(org, ns, role, *, hides_answer=True):
        return ns != NS

    monkeypatch.setattr(authz, "row_in_scope", _no_code_access)
    with pytest.raises(AuthInsufficientError, match="code namespace"):
        await h.handle_code_coverage_watch(_watch(a))
    with pytest.raises(AuthInsufficientError):
        await h.handle_code_coverage_unwatch(
            ops.CodeCoverageUnwatchInput(org=ORG, namespace=NS, commit=a, inbox=INBOX)
        )
    assert not fake.watches and not fake.events


def test_the_event_id_is_fixed_per_commit_and_inbox() -> None:
    one = wrepo.event_id(ORG, NS, "a" * 40, INBOX)
    assert one == wrepo.event_id(ORG, NS, "a" * 40, INBOX)
    assert one != wrepo.event_id(ORG, NS, "a" * 40, "other-inbox")
    assert svc.ACTOR.startswith("process:")


def test_a_watch_carries_every_column_of_the_table() -> None:
    assert tuple(f.name for f in dataclasses.fields(CoverageWatch)) == wrepo.WATCH_FIELDS


class PgWatches:
    """Postgres's loom.code_coverage_watches: one row a key, whose undelivered watch starts
    its 30 days again at each watch, deleted by unwatch, marked delivered once."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str, str, str], CoverageWatch] = {}
        self.expired = 0

    async def watch(self, org, ns, sha, inbox, created_by):
        key = (org, ns, sha, inbox)
        now = datetime.now(UTC).replace(tzinfo=None)
        row = self.rows.get(key)
        if row is None:
            row = CoverageWatch(org, ns, sha, inbox, created_by, now, None, 0, 0)
        elif row.delivered_at is None:
            row = dataclasses.replace(row, created_at=now)
        self.rows[key] = row
        return row

    async def unwatch(self, org, ns, sha, inbox):
        return self.rows.pop((org, ns, sha, inbox), None) is not None

    async def mark_delivered(self, watch):
        key = pg_watches.key_of(watch)
        row = self.rows.get(key)
        if row is None or row.delivered_at is not None:
            return None
        at = datetime.now(UTC).replace(tzinfo=None)
        self.rows[key] = dataclasses.replace(row, delivered_at=at)
        return at

    async def pending(self, after, *, limit, refused):
        keys = sorted(
            k
            for k, r in self.rows.items()
            if r.delivered_at is None
            and k[0] not in refused
            and (after is None or k > tuple(after))
        )
        return [self.rows[k] for k in keys[:limit]]

    async def expire(self):
        self.expired += 1
        return 0


@pytest.fixture()
def pg_fake(fake: Fake, monkeypatch: pytest.MonkeyPatch) -> PgWatches:
    """The Postgres authority: the watches are Postgres's, and no statement reaches the
    ClickHouse watch table."""
    from server.core import pg

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(svc, "_walked_to", None)
    p = PgWatches()
    for name in ("watch", "unwatch", "mark_delivered", "pending", "expire"):
        monkeypatch.setattr(pg_watches, name, getattr(p, name))

    async def clickhouse_watch_table(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("the ClickHouse watch table was used under Postgres")

    for name in ("fetch_watch", "pending_watches", "insert_watch_version"):
        monkeypatch.setattr(wrepo, name, clickhouse_watch_table)
    return p


@pytest.mark.asyncio
async def test_under_postgres_a_watch_is_delivered_from_postgres_once(
    fake: Fake, pg_fake: PgWatches, history: tuple[str, list[str]]
) -> None:
    _, (a, b, c) = history
    fake.set_heads(fast=c, clang=a)
    out = await h.handle_code_coverage_watch(_watch(b))
    again = await h.handle_code_coverage_watch(_watch(b))
    assert not out.ready and out.delivered_at is None and again.delivered_at is None
    assert list(pg_fake.rows) == [(ORG, NS, b, INBOX)]

    got = await code_coverage_notify.run_pass()
    assert (got.pending, got.delivered, got.emitted) == (1, 0, 0) and not fake.events

    fake.set_heads(fast=c, clang=b)
    got = await code_coverage_notify.run_pass()
    assert (got.delivered, got.emitted) == (1, 1) and len(fake.events) == 1
    delivered_at = pg_fake.rows[(ORG, NS, b, INBOX)].delivered_at
    assert delivered_at is not None

    # A delivery racing the pass finds the row marked: the mark stays the first.
    watch = pg_fake.rows[(ORG, NS, b, INBOX)]
    posted, _ = await svc.deliver(dataclasses.replace(watch, delivered_at=None), {"tiers": []})
    assert not posted and len(fake.events) == 1
    assert pg_fake.rows[(ORG, NS, b, INBOX)].delivered_at == delivered_at

    got = await code_coverage_notify.run_pass()
    assert got.pending == 0 and pg_fake.expired == 3  # each pass deletes what is past its time


@pytest.mark.asyncio
async def test_under_postgres_the_walk_reaches_watches_behind_a_page_never_covered(
    fake: Fake, pg_fake: PgWatches, history: tuple[str, list[str]]
) -> None:
    """A page of two, both on a namespace no tier will cover: the next pass reads past
    them and delivers a later org's covered watch, then the walk starts again."""
    _, (a, _b, c) = history
    fake.set_heads(fast=c, clang=c)
    for sha in (a, c):
        await pg_fake.watch("a-org", "code-gone", sha, INBOX, "")
    await pg_fake.watch(ORG, NS, a, INBOX, "")

    first = await svc.notify_once(limit=2)
    second = await svc.notify_once(limit=2)
    third = await svc.notify_once(limit=2)

    assert (first.pending, first.unknown_namespace, first.delivered) == (2, 2, 0)
    assert (second.pending, second.delivered, second.emitted) == (1, 1, 1)
    assert (third.pending, third.unknown_namespace) == (2, 2)
    assert [e["task_id"] for e in fake.events] == [wrepo.event_id(ORG, NS, a, INBOX)]


@pytest.mark.asyncio
async def test_under_postgres_a_pass_that_fails_reads_its_page_again(
    fake: Fake,
    pg_fake: PgWatches,
    history: tuple[str, list[str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The walk moves past a page only once a pass handled it: a state read that fails
    leaves the next pass on the same page, not past it."""
    from server.code.store import index as code_repo

    _, (a, _b, c) = history
    fake.set_heads(fast=c, clang=c)
    for sha in (a, c):
        await pg_fake.watch(ORG, NS, sha, INBOX, "")
    await pg_fake.watch("z-org", NS, a, INBOX, "")  # past the first page
    stub = code_repo.CodeRepo
    read = stub.all_state_many
    calls: list[Any] = []

    async def down_once(self: Any, pairs: Any) -> Any:
        calls.append(pairs)
        if len(calls) == 1:
            raise ConnectionError("ClickHouse did not answer")
        return await read(self, pairs)

    monkeypatch.setattr(stub, "all_state_many", down_once)
    with pytest.raises(ConnectionError):
        await svc.notify_once(limit=2)
    got = await svc.notify_once(limit=2)

    assert (got.pending, got.delivered, got.emitted) == (2, 2, 2)


@pytest.mark.asyncio
async def test_under_postgres_a_pass_cut_by_its_deadline_goes_on_past_the_cut(
    fake: Fake,
    pg_fake: PgWatches,
    history: tuple[str, list[str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A watch whose check outlasts every pass's deadline: the pass cut on it moves
    past it, so the next pass reaches the watch after it, and the lap after that checks
    the slow watch again."""
    _, shas = history
    first, slow, last = sorted(shas)
    for sha in shas:
        await pg_fake.watch(ORG, NS, sha, INBOX, "")
    checked: list[str] = []

    async def check(cfg: Any, sha: str, state: Any) -> dict[str, Any]:
        checked.append(sha)
        if sha == slow:
            await asyncio.Event().wait()  # outlasts the pass's deadline
        return {"ready": False}

    monkeypatch.setattr(svc, "coverage_for", check)
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.5):  # how the supervisor cuts a pass
            await svc.notify_once()
    async with asyncio.timeout(5):
        after = await svc.notify_once()
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.5):
            await svc.notify_once()

    assert after.pending == 1
    assert checked == [first, slow, last, first, slow]


@pytest.mark.asyncio
async def test_under_postgres_unwatch_deletes_the_row(
    fake: Fake, pg_fake: PgWatches, history: tuple[str, list[str]]
) -> None:
    _, (a, _b, c) = history
    fake.set_heads(fast=a, clang=a)
    await h.handle_code_coverage_watch(_watch(c))
    args = {"org": ORG, "namespace": NS, "commit": c, "inbox": INBOX}
    out = await h.handle_code_coverage_unwatch(ops.CodeCoverageUnwatchInput(**args))
    assert out.removed and not pg_fake.rows
    out = await h.handle_code_coverage_unwatch(ops.CodeCoverageUnwatchInput(**args))
    assert not out.removed


@pytest.mark.asyncio
async def test_the_clickhouse_authority_sends_no_postgres_statement(
    fake: Fake, history: tuple[str, list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def postgres(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("a Postgres statement under the ClickHouse authority")

    for name in ("watch", "unwatch", "mark_delivered", "pending", "expire"):
        monkeypatch.setattr(pg_watches, name, postgres)
    _, (a, b, c) = history
    fake.set_heads(fast=c, clang=a)
    await h.handle_code_coverage_watch(_watch(b))
    fake.set_heads(fast=c, clang=c)
    got = await code_coverage_notify.run_pass()
    assert (got.delivered, got.emitted, got.expired) == (1, 1, 0)
    args = {"org": ORG, "namespace": NS, "commit": b, "inbox": INBOX}
    assert (await h.handle_code_coverage_unwatch(ops.CodeCoverageUnwatchInput(**args))).removed
