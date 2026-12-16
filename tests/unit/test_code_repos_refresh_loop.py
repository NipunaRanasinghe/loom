"""Every process re-reads loom.code_repos on a timer, so a restriction set on one
replica reaches a replica that serves none of the ops that refresh it. Under the Postgres
authority a process reads the whole head once and then only the orgs whose rows changed
(`loom.code_repos_changes`)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from typing import Any

import pytest

from server.code.app.index import repo_registry
from server.code.domain.index import repos
from server.code.domain.index.repos import registry_repos
from server.core import mode_steps, pg, pg_code_repos
from server.observability import degradations
from server.settings import settings


class _Repo:
    rows: list[dict[str, Any]] = []

    def __init__(self, ch: Any = None) -> None:
        pass

    async def registry_rows(self) -> list[dict[str, Any]]:
        return [dict(r, active=True) for r in self.rows]


def _row(classification: str) -> dict[str, Any]:
    return {
        "org": "acme",
        "namespace": "code-widgets",
        "repo": "acme/widgets",
        "branch": "main",
        "classification": classification,
    }


def test_a_new_restriction_reaches_an_idle_replica(monkeypatch: pytest.MonkeyPatch) -> None:
    import server.code.store.index as store

    monkeypatch.setattr(store, "CodeRepo", _Repo)
    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    monkeypatch.setattr(settings, "code_repos_refresh_seconds", 1)
    repo_registry.reset_for_tests()
    _Repo.rows = [_row("standard")]

    async def _go() -> list[str]:
        task = await repo_registry.start_refresher()
        seen = [c.classification for c in registry_repos()]
        _Repo.rows = [_row("restricted")]  # set_access on another replica
        await asyncio.sleep(1.3)  # no op on this one refreshes it
        seen += [c.classification for c in registry_repos()]
        task.cancel()
        return seen

    try:
        assert asyncio.run(_go()) == ["standard", "restricted"]
    finally:
        repo_registry.reset_for_tests()


def test_the_registry_counts_as_read_only_after_a_read_succeeded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.code.store.index as store

    class _Down(_Repo):
        async def registry_rows(self) -> list[dict[str, Any]]:
            raise ConnectionError("store unreachable")

    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    repo_registry.reset_for_tests()
    try:
        monkeypatch.setattr(store, "CodeRepo", _Down)
        asyncio.run(repo_registry.refresh_db_repos(force=True))
        assert not repo_registry.registry_read()
        monkeypatch.setattr(store, "CodeRepo", _Repo)
        _Repo.rows = [_row("standard")]
        asyncio.run(repo_registry.refresh_db_repos(force=True))
        assert repo_registry.registry_read()
        # Self-service off: there is no registry to read.
        repo_registry.reset_for_tests()
        monkeypatch.setattr(settings, "code_self_service_enabled", False)
        assert repo_registry.registry_read()
    finally:
        repo_registry.reset_for_tests()


def test_a_failed_read_says_so_after_an_earlier_one_succeeded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.code.store.index as store

    class _Down(_Repo):
        async def registry_rows(self) -> list[dict[str, Any]]:
            raise ConnectionError("store unreachable")

    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    repo_registry.reset_for_tests()
    try:
        monkeypatch.setattr(store, "CodeRepo", _Repo)
        _Repo.rows = [_row("standard")]
        assert asyncio.run(repo_registry.read_registry())
        monkeypatch.setattr(store, "CodeRepo", _Down)
        assert not asyncio.run(repo_registry.read_registry())
        assert repo_registry.registry_read()  # the last snapshot is kept
        assert [c.namespace for c in registry_repos()] == ["code-widgets"]
    finally:
        repo_registry.reset_for_tests()


def test_a_refresh_that_keeps_the_last_snapshot_names_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`code.repos` lists the kept snapshot, which may lack an entry added since."""
    import server.code.store.index as store
    from server.observability import degradations

    class _Down(_Repo):
        async def registry_rows(self) -> list[dict[str, Any]]:
            raise ConnectionError("store unreachable")

    async def notes_of_refresh() -> list[str]:
        with degradations.unit():
            await repo_registry.refresh_db_repos(force=True)
            return degradations.current()

    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    repo_registry.reset_for_tests()
    try:
        monkeypatch.setattr(store, "CodeRepo", _Repo)
        _Repo.rows = [_row("standard")]
        assert asyncio.run(notes_of_refresh()) == []
        monkeypatch.setattr(store, "CodeRepo", _Down)
        assert asyncio.run(notes_of_refresh()) == ["code_index: registry_unread (ConnectionError)"]
        assert [c.namespace for c in registry_repos()] == ["code-widgets"]
    finally:
        repo_registry.reset_for_tests()


def test_the_snapshot_keeps_the_namespace_of_a_removed_page_branch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.code.store.index as store
    from server.code.domain.index import repos

    class _Removed(_Repo):
        async def registry_rows(self) -> list[dict[str, Any]]:
            return [_row("standard") | {"active": False, "row_kind": "page"}]

    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    repo_registry.reset_for_tests()
    try:
        monkeypatch.setattr(store, "CodeRepo", _Removed)
        assert asyncio.run(repo_registry.read_registry())
        assert repos.registry_repos() == []
        assert repos.page_namespaces() == {("acme", "code-widgets")}
    finally:
        repo_registry.reset_for_tests()


# -- under the Postgres authority -----------------------------------------------------------


class _Head:
    """The registry's Postgres head and its change table, answering the statements a
    registry read sends; a write marks its org with the next seq, as `pg_code_repos.mark`
    does."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], dict[str, Any]] = {}
        self.changes: dict[str, int] = {}
        self.seq = 0
        self.sent: list[tuple[str, tuple[Any, ...]]] = []

    def write(self, org: str, namespace: str, **fields: Any) -> None:
        self.rows[(org, namespace)] = {
            "org": org,
            "namespace": namespace,
            "repo": f"{org}/{namespace}",
            "classification": "standard",
            "github_token_enc": f"sealed-{org}-{namespace}",
            "row_kind": "",
            "active": True,
            **fields,
        }
        self._mark(org)

    def delete_org(self, org: str) -> None:
        """Org deletion's registry batch."""
        for key in [k for k in self.rows if k[0] == org]:
            del self.rows[key]
        self._mark(org)

    def _mark(self, org: str) -> None:
        self.seq += 1
        self.changes[org] = self.seq

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.sent.append((sql, args))
        assert sql == "SELECT coalesce(max(change_seq), 0) FROM loom.code_repos_changes"
        return max(self.changes.values(), default=0)

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.sent.append((sql, args))
        if "FROM loom.code_repos_changes" in sql:
            assert "WHERE change_seq > $1 ORDER BY change_seq" in sql
            changed = sorted(self.changes.items(), key=lambda c: c[1])
            return [{"org": o, "change_seq": seq} for o, seq in changed if seq > args[0]]
        assert "FROM loom.code_repos\n" in sql and "FINAL" not in sql
        orgs = args[0] if args else None
        return [
            dict(r)
            for key, r in sorted(self.rows.items())
            if (orgs is None or key[0] in orgs) and (r["active"] or r["row_kind"] == "page")
        ]

    def statements(self) -> list[str]:
        out = [sql for sql, _ in self.sent]
        self.sent.clear()
        return out


_CURSOR = "SELECT coalesce(max(change_seq), 0) FROM loom.code_repos_changes"


@pytest.fixture
def head(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Head]:
    found = _Head()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", found.fetch)
    monkeypatch.setattr(pg, "fetchval", found.fetchval)
    monkeypatch.setattr(mode_steps, "_passed", {pg_code_repos.STEP})
    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    repo_registry.reset_for_tests()
    yield found
    repo_registry.reset_for_tests()


def _listed() -> list[tuple[str, str, str]]:
    return [(c.org, c.namespace, c.classification) for c in registry_repos()]


async def test_a_process_reads_the_whole_head_once_then_only_the_orgs_that_changed(
    head: _Head, monkeypatch: pytest.MonkeyPatch
) -> None:
    unsealed: list[str] = []

    def decrypt(enc: str) -> str:
        unsealed.append(enc)
        return ""

    monkeypatch.setattr(repo_registry, "decrypt_token", decrypt)
    head.write("acme", "code-a")
    head.write("acme", "code-b")
    head.write("beta", "code-c")
    assert await repo_registry.read_registry()
    cursor, whole = head.statements()
    assert cursor == _CURSOR  # taken before the whole read, so a write between is read again
    assert "WHERE (active OR row_kind = 'page') ORDER BY org, namespace" in whole
    beta = next(c for c in registry_repos() if c.org == "beta")

    unsealed.clear()
    head.write("acme", "code-d", classification="restricted")
    assert await repo_registry.read_registry()
    (changes, _), (rows, args) = head.sent
    assert "FROM loom.code_repos_changes WHERE change_seq > $1" in changes
    assert "AND org = ANY($1::text[])" in rows and args == (["acme"],)
    # Only the changed org's tokens are unsealed; every other org's entry is kept as built.
    assert sorted(unsealed) == ["sealed-acme-code-a", "sealed-acme-code-b", "sealed-acme-code-d"]
    assert next(c for c in registry_repos() if c.org == "beta") is beta
    assert _listed() == [
        ("acme", "code-a", "standard"),
        ("acme", "code-b", "standard"),
        ("acme", "code-d", "restricted"),
        ("beta", "code-c", "standard"),
    ]
    assert repo_registry._cursor == 4


async def test_a_read_with_nothing_changed_sends_one_change_read_and_resets_the_age(
    head: _Head, monkeypatch: pytest.MonkeyPatch
) -> None:
    head.write("acme", "code-a")
    await repo_registry.refresh_db_repos(force=True)
    head.statements()
    monkeypatch.setattr(repo_registry, "_LOADED_AT", -1e12)
    await repo_registry.refresh_db_repos()
    (changes,) = head.statements()
    assert changes.startswith("SELECT org, change_seq FROM loom.code_repos_changes")
    await repo_registry.refresh_db_repos()  # the age was reset: not due
    assert head.sent == []


async def test_a_failed_read_keeps_the_snapshot_and_the_cursor(
    head: _Head, monkeypatch: pytest.MonkeyPatch
) -> None:
    head.write("acme", "code-a")
    assert await repo_registry.read_registry()
    loaded_at = repo_registry._LOADED_AT
    head.write("acme", "code-b")
    head.statements()

    async def rows_down(sql: str, *args: Any) -> Any:
        # The change read answers; the read of the changed org's rows fails after it.
        if "org = ANY" in sql:
            raise ConnectionError("postgres unreachable")
        return await head.fetch(sql, *args)

    monkeypatch.setattr(pg, "fetch", rows_down)
    with degradations.unit():
        assert not await repo_registry.read_registry()
        assert degradations.current() == ["code_index: registry_unread (ConnectionError)"]
    (changes,) = head.statements()
    assert changes.startswith("SELECT org, change_seq FROM loom.code_repos_changes")
    assert repo_registry._LOADED_AT == loaded_at and repo_registry._cursor == 1
    assert [c.namespace for c in registry_repos()] == ["code-a"]
    # The next read takes the change again.
    monkeypatch.setattr(pg, "fetch", head.fetch)
    assert await repo_registry.read_registry()
    assert [c.namespace for c in registry_repos()] == ["code-a", "code-b"]
    assert repo_registry._cursor == 2


async def test_a_deleted_orgs_entries_and_page_names_leave_at_the_next_read(
    head: _Head,
) -> None:
    head.write("acme", "code-a")
    head.write("acme", "code-p", active=False, row_kind="page")
    head.write("beta", "code-c")
    assert await repo_registry.read_registry()
    assert repos.page_namespaces() == {("acme", "code-p")}
    head.delete_org("acme")
    assert await repo_registry.read_registry()
    assert _listed() == [("beta", "code-c", "standard")]
    assert repos.page_namespaces() == frozenset()
    assert repos.registry_namespaces() == {("beta", "code-c")}


async def test_overlapping_reads_apply_in_the_order_they_started(
    head: _Head, monkeypatch: pytest.MonkeyPatch
) -> None:
    head.write("acme", "code-a")
    assert await repo_registry.read_registry()
    gate = asyncio.Event()
    held: list[list[dict[str, Any]]] = []

    async def slow(sql: str, *args: Any) -> list[dict[str, Any]]:
        rows = await head.fetch(sql, *args)
        if "org = ANY" in sql and not held:
            held.append(rows)  # the first read has read the org at seq 2
            await gate.wait()
        return rows

    monkeypatch.setattr(pg, "fetch", slow)
    head.write("acme", "code-a", classification="restricted")
    first = asyncio.create_task(repo_registry.read_registry())
    for _ in range(100):
        if held:
            break
        await asyncio.sleep(0)
    assert held, "the first read never read the changed org alone"
    head.write("acme", "code-a", classification="standard")
    second = asyncio.create_task(repo_registry.read_registry())
    for _ in range(10):
        await asyncio.sleep(0)
    gate.set()
    assert await first and await second
    assert _listed() == [("acme", "code-a", "standard")]
    assert repo_registry._cursor == 3


async def test_clickhouse_only_reads_the_whole_table_at_every_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[str] = []

    class Ch:
        async def query_all(self, sql: str, params: Any = None) -> list[Any]:
            sent.append(sql)
            return []

    async def refuse(*a: Any, **k: Any) -> Any:
        raise AssertionError("no Postgres statement under ClickHouse-only")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(pg, "fetch", refuse)
    monkeypatch.setattr(pg, "fetchval", refuse)
    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    repo_registry.reset_for_tests()
    try:
        assert await repo_registry.read_registry(Ch())
        assert await repo_registry.read_registry(Ch())
        assert len(sent) == 2
        assert all("FROM loom.code_repos FINAL" in s for s in sent)
        assert all("WHERE active OR row_kind = 'page'" in s for s in sent)
        assert repo_registry._cursor is None
    finally:
        repo_registry.reset_for_tests()
