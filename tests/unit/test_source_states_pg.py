"""A document source's sync state in Postgres mode: a head of loom.cursors with its maps
keyed by document in loom.cursor_entries, naming the registry source id it was written
for (server/knowledge/store/sources.py, server/core/pg_cursors.py). ClickHouse sees no
statement of it, a head another source wrote reads as none, a read without `maps` reads
no entry, and nothing reads, writes or erases it before the boot copy has ended. The
statements themselves are checked on a live Postgres
(tests/integration/test_source_states_postgres.py)."""

from __future__ import annotations

import ast
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.core import pg, pg_cursors
from server.knowledge.app import sources as source_ops
from server.knowledge.domain.sources import (
    SYNC_STATE_CONSUMER,
    SYNC_STATE_COPY,
    KnowledgeSource,
    json_object,
)
from server.knowledge.store import sources as store

ORG = "acme"
NS = "docs"
SID = "11111111-1111-4111-8111-111111111111"
OTHER = "22222222-2222-4222-8222-222222222222"
Key = tuple[str, str, str, str]


class Cursors:
    """loom.cursors and loom.cursor_entries in memory, behind the library's functions:
    every statement the module would send is named in `statements`."""

    def __init__(self) -> None:
        self.heads: dict[Key, pg_cursors.Row] = {}
        self.entries: dict[Key, dict[tuple[str, str], str]] = {}
        self.statements: list[str] = []
        self.done = True
        self.written = 0  # member rows a put inserted, updated or deleted

    async def fetchval(self, sql: str, *args: Any) -> Any:
        assert "FROM loom.cursors" in sql and args == (SYNC_STATE_COPY,)
        self.statements.append("record")
        return pg_cursors.DONE if self.done else None

    async def put(self, org: str, consumer: str, ns: str, scope: str, row: pg_cursors.Row) -> None:
        self.statements.append("put")
        key = (org, consumer, ns, scope)
        self.heads[key] = row
        held = self.entries.setdefault(key, {})
        sent = {(m, e): t for m, entries in row.members.items() for e, t in entries.items()}
        gone = [k for k in held if k not in sent]
        changed = [k for k, t in sent.items() if held.get(k) != t]
        for k in gone:
            del held[k]
        for k in changed:
            held[k] = sent[k]
        self.written += len(gone) + len(changed)

    async def get_many(
        self, consumer: str, keys: list[tuple[str, str, str, str]]
    ) -> list[pg_cursors.Head]:
        self.statements.append("get_many")
        out = []
        for org, ns, scope, source_id in keys:
            row = self.heads.get((org, consumer, ns, scope))
            if row is not None and row.source_id == source_id:
                out.append(pg_cursors.Head(org, ns, scope, row.value, row.detail))
        return out

    async def members(self, consumer: str, org: str, ns: str, scope: str) -> list[tuple[str, str]]:
        self.statements.append("members")
        held = self.entries.get((org, consumer, ns, scope), {})
        return [(m, held[(m, e)]) for m, e in sorted(held)]

    async def entries_of(
        self, consumer: str, wanted: list[tuple[str, str, str, str, str]]
    ) -> list[pg_cursors.Member]:
        self.statements.append("entries")
        out = []
        for org, ns, scope, name, entry in wanted:
            text = self.entries.get((org, consumer, ns, scope), {}).get((name, entry))
            if text is not None:
                out.append(pg_cursors.Member(org, ns, scope, name, text))
        return out


class RefusingCH:
    """A ClickHouse client that fails the test on any statement."""

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        raise AssertionError(f"ClickHouse statement: {sql}")

    async def query_one(self, sql: str, params: Any = None) -> Any:
        raise AssertionError(f"ClickHouse statement: {sql}")

    async def insert(self, table: str, rows: Any, **_: Any) -> None:
        raise AssertionError(f"ClickHouse insert into {table}")


@pytest.fixture
def cursors(monkeypatch: pytest.MonkeyPatch) -> Cursors:
    fake = Cursors()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetchval", fake.fetchval)
    monkeypatch.setattr(pg_cursors, "_done", set())
    for name in ("put", "get_many", "members"):
        monkeypatch.setattr(pg_cursors, name, getattr(fake, name))
    monkeypatch.setattr(pg_cursors, "entries", fake.entries_of)
    monkeypatch.setattr(store, "_default_client", RefusingCH)
    return fake


def _detail(documents: int) -> dict[str, Any]:
    uris = [f"gdrive://file/{i:06d}" for i in range(documents)]
    return {
        "status": "ok",
        "last_synced_at": "2026-11-01T10:00:00+00:00",
        "requested_at": "",
        "checks_held": {"gdrive://file/000000": "suite"},
        "mined": {u: f"rev-{i}" for i, u in enumerate(uris)},
        "file_waits": {u: ["rev", 1, "pending"] for u in uris[:3]},
        "worker_copies": {
            f"digest-{i}": {"copied_at": "2026-11-01T09:00:00+00:00"} for i in range(3)
        },
    }


async def _write(name: str, detail: dict[str, Any], *, source_id: str = SID, ns: str = NS) -> None:
    await store.write_state(ORG, ns, name, source_id=source_id, state_value="2026", detail=detail)


async def test_a_state_is_written_and_read_in_postgres_alone(cursors: Cursors) -> None:
    detail = _detail(10)
    await _write("drive", detail)
    await store.write_state(
        ORG, "loom-mirror-x", SID, source_id=SID, state_value="", detail={"status": "ok"}
    )
    one = await store.read_states(ORG, NS, {"drive": SID}, maps=True)
    assert json.loads(one["drive"]["detail"]) == detail
    assert one["drive"]["state_value"] == "2026"
    of = await store.read_states_of(ORG, {(NS, "drive"): SID}, maps=True)
    assert json.loads(of[(NS, "drive")]["detail"]) == detail
    across = await store.read_states_across(
        {(ORG, NS, "drive"): SID, (ORG, "loom-mirror-x", SID): SID}
    )
    assert set(across) == {(ORG, NS, "drive"), (ORG, "loom-mirror-x", SID)}
    assert (ORG, SYNC_STATE_CONSUMER, "loom-mirror-x", SID) in cursors.heads


async def test_one_statement_reads_many_keys_and_the_pass_pages_by_ten_thousand(
    cursors: Cursors,
) -> None:
    keys = {(NS, f"s{i}"): SID for i in range(5000)}
    await store.read_states_of(ORG, keys)
    assert cursors.statements == ["record", "get_many"]
    cursors.statements.clear()
    across = {(f"org{i % 3}", NS, f"s{i}"): SID for i in range(20_000)}
    await store.read_states_across(across)
    assert cursors.statements == ["get_many", "get_many"]


async def test_a_state_written_for_another_source_reads_as_none(cursors: Cursors) -> None:
    await _write(
        "drive", {**_detail(5), "status": "failed", "verified_gap_s": 9000}, source_id=OTHER
    )
    assert await store.read_states(ORG, NS, {"drive": SID}, maps=True) == {}
    assert await store.read_states_of(ORG, {(NS, "drive"): SID}) == {}
    assert await store.read_states_across({(ORG, NS, "drive"): SID}) == {}
    assert "members" not in cursors.statements
    # The source added again under the name replaces the head and every earlier member.
    await _write("drive", {"status": "ok", "mined": {"gdrive://new": "r1"}})
    state = await store.read_states(ORG, NS, {"drive": SID}, maps=True)
    assert json_object(state["drive"]["detail"])["mined"] == {"gdrive://new": "r1"}
    assert len(cursors.entries[(ORG, SYNC_STATE_CONSUMER, NS, "drive")]) == 1


async def test_the_maps_are_members_and_the_detail_does_not_grow_with_the_source(
    cursors: Cursors,
) -> None:
    small = store.state_row(SID, "", _detail(10))
    large = store.state_row(SID, "", _detail(5000))
    assert len(small.detail) == len(large.detail)
    assert "checks_held" in json.loads(large.detail)
    assert len(large.members["mined"]) == 5000
    assert set(large.members) == {"mined", "file_waits", "worker_copies"}
    # An empty map writes no member and reads back absent, as every reader takes it.
    empty = store.state_row(SID, "", {"status": "ok", "mined": {}})
    assert empty.members == {} and json.loads(empty.detail) == {"status": "ok"}


async def test_a_head_with_no_members_reads_back_as_written(cursors: Cursors) -> None:
    await _write("drive", {"status": "ok", "b": 1, "a": [1, 2]})
    state = await store.read_states(ORG, NS, {"drive": SID}, maps=True)
    assert state["drive"]["detail"] == json.dumps(
        {"status": "ok", "b": 1, "a": [1, 2]}, sort_keys=True
    )


async def test_a_put_changing_one_entry_writes_one_row(cursors: Cursors) -> None:
    detail = _detail(5000)
    await _write("drive", detail)
    cursors.written = 0
    detail["mined"]["gdrive://file/000007"] = "rev-new"
    await _write("drive", detail)
    assert cursors.written == 1
    cursors.written = 0
    del detail["mined"]["gdrive://file/000008"]
    await _write("drive", detail)
    assert cursors.written == 1


async def test_nul_and_lone_surrogates_round_trip(cursors: Cursors) -> None:
    odd = "a\x00b\udc80"
    detail = {
        "status": "ok",
        "channels": [{"name": odd}],
        "error": odd,
        "mined": {f"slack://{odd}": "r"},
        "worker_copies": {odd: {"copied_at": "t"}},
    }
    await _write("chat", detail)
    state = await store.read_states(ORG, NS, {"chat": SID}, maps=True)
    assert json.loads(state["chat"]["detail"]) == detail


async def test_a_read_without_maps_reads_no_member(cursors: Cursors) -> None:
    await _write("drive", _detail(10))
    state = await store.read_states(ORG, NS, {"drive": SID})
    detail = json.loads(state["drive"]["detail"])
    assert "mined" not in detail and detail["checks_held"]
    assert "members" not in cursors.statements and "entries" not in cursors.statements
    # The search path reads the entries of the page's copies alone.
    named = await store.read_states(
        ORG, NS, {"drive": SID}, entries={"drive": {"worker_copies": ["digest-1"]}}
    )
    copies = json.loads(named["drive"]["detail"])["worker_copies"]
    assert list(copies) == ["digest-1"] and "mined" not in json.loads(named["drive"]["detail"])


async def test_a_read_modify_write_keeps_the_maps(cursors: Cursors) -> None:
    src = KnowledgeSource(org=ORG, namespace=NS, name="drive", kind="gdrive", source_id=SID)
    await _write("drive", _detail(10))
    state = await source_ops._read_state(src)
    await source_ops._update_state(src, state, {"requested_at": "now"})
    after = json.loads(
        (await store.read_states(ORG, NS, {"drive": SID}, maps=True))["drive"]["detail"]
    )
    assert after == {**_detail(10), "requested_at": "now"}


async def test_nothing_reads_writes_or_erases_before_the_copy(
    cursors: Cursors, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.erasure.store import steps_pg

    cursors.done = False
    calls = [
        store.read_states(ORG, NS, {"drive": SID}),
        store.read_states_of(ORG, {(NS, "drive"): SID}),
        store.read_states_across({(ORG, NS, "drive"): SID}),
        store.write_state(ORG, NS, "drive", source_id=SID, state_value="", detail={}),
        store.failing_sources(ORG, sample=5, scope="", scope_params={}),
        store.sources_with_gap_above(10, limit=5),
        steps_pg.delete_pg_knowledge_by_namespace(ORG, NS),
    ]
    for call in calls:
        with pytest.raises(pg_cursors.NotCopied, match="loom migrate"):
            await call
    assert set(cursors.statements) == {"record"}
    cursors.done = True
    cursors.statements.clear()
    await store.read_states(ORG, NS, {"drive": SID})
    await store.read_states(ORG, NS, {"drive": SID})
    assert cursors.statements == ["record", "get_many", "get_many"]


def test_typed_columns_come_from_the_detail() -> None:
    row = store.state_row(
        SID,
        "x\x00",
        {"status": 7, "last_synced_at": "nope", "verified_gap_s": -1},
    )
    assert (row.value, row.status, row.last_synced_at, row.verified_gap_s) == ("", "", None, None)
    row = store.state_row(
        SID, "s", {"status": "ok", "last_synced_at": "2026-11-01T10:00:00", "verified_gap_s": 5}
    )
    assert row.last_synced_at == datetime(2026, 11, 1, 10, tzinfo=UTC)
    assert (row.status, row.verified_gap_s) == ("ok", 5)


# Every writer of a sync state, by module (its path under server/knowledge) and function:
# one that writes a detail it built fresh, or one that read the state with its maps
# (`maps=True`) under the same lease.
_FRESH = {
    ("app.assigned_sources", "handle_knowledge_source_worker_assign"),
    ("app.connected_sources", "_add"),
    ("app.crawl_sources", "_commit"),
    ("app.mcp_worker_setup_register", "_write"),
    ("app.sources", "handle_knowledge_source_add"),
    ("app.sources", "retire_owner_inactive"),
}
# Writers that write the state their caller read: each of their callers must read it.
_HANDED = {("app.source_sync", "_write_mirrored_state"), ("app.sources", "_update_state")}
_READ_MODIFY_WRITE = {
    ("app.source_sync", "_write_state"),
    ("app.source_sync", "_write_mined"),
    ("app.sources", "request_full_turn"),
    ("app.source_worker_turns", "handle_knowledge_source_worker_commit"),
    ("app.source_worker_turns", "_record"),
    *_HANDED,
}
# The functions that read a state with its maps for their callers.
_MAPS_HELPERS = {
    ("app.source_sync", "_turn_start"),
    ("app.source_sync", "_prompt_start"),
    ("app.source_sync", "mirror_state"),
    ("app.sources", "_read_state"),
    ("app.source_worker_turns", "current"),
}
# Reads that write nothing but mine by the maps: without them every pass in Postgres mode
# mines each document again and drops the waits.
_MAPS_READERS = {
    ("app.source_sync", "_extract_pending"),
    ("app.source_sync", "_extract_source"),
}
# The state reads; `source_sync._states` passes its caller's `maps` on.
_STATE_READS = {
    ("store.sources", "read_states"),
    ("store.sources", "read_states_of"),
    ("store.sources", "read_states_across"),
    ("app.source_sync", "_states"),
}
Target = tuple[str, str]
_PACKAGE = "server.knowledge."


def _imports(tree: ast.AST) -> tuple[dict[str, str], dict[str, Target]]:
    """The server/knowledge modules `tree` imports, by local name, and the functions it
    imports from them."""
    modules: dict[str, str] = {}
    functions: dict[str, Target] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith(_PACKAGE):
            package = node.module.removeprefix(_PACKAGE)
            for alias in node.names:
                local = alias.asname or alias.name
                if "." in package:
                    functions[local] = (package, alias.name)
                else:
                    modules[local] = f"{package}.{alias.name}"
    return modules, functions


def _calls() -> dict[Target, list[tuple[Target, ast.Call]]]:
    """Every call in each function of server/knowledge with the function it calls, by
    (module, function). A bare name calls its own module's function, or the one it
    imports; `alias.name` calls the function of the module imported as `alias`, and any
    other attribute call names no module. A function's own imports win over its file's."""
    found: dict[Target, list[tuple[Target, ast.Call]]] = {}
    for path in Path("server/knowledge").rglob("*.py"):
        module = ".".join(path.relative_to("server/knowledge").with_suffix("").parts)
        tree = ast.parse(path.read_text())
        in_file = _imports(tree)
        for fn in ast.walk(tree):
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            own = _imports(fn)
            modules, functions = in_file[0] | own[0], in_file[1] | own[1]
            calls = found.setdefault((module, fn.name), [])
            for node in ast.walk(fn):
                if not isinstance(node, ast.Call):
                    continue
                f = node.func
                if isinstance(f, ast.Name):
                    calls.append((functions.get(f.id, (module, f.id)), node))
                elif isinstance(f, ast.Attribute):
                    base = f.value.id if isinstance(f.value, ast.Name) else ""
                    calls.append(((modules.get(base, ""), f.attr), node))
    return found


# The census finds what it checks by name alone, so no alias hides a writer, a caller of a
# handed writer or a read without maps; it credits a read by module and name, so no
# function of another module that shares a helper's name passes for one.
def _calls_named(calls: list[tuple[Target, ast.Call]], names: set[str]) -> bool:
    return any(name in names for (_, name), _ in calls)


def _reads_maps(calls: list[tuple[Target, ast.Call]]) -> bool:
    """Every call named as a state read among `calls` passes `maps=True`, and one of them
    reads the state: such a read, or a call to a helper of `_MAPS_HELPERS`."""
    read_names = {name for _, name in _STATE_READS}
    for (_, name), call in calls:
        if name in read_names:
            maps = [k.value for k in call.keywords if k.arg == "maps"]
            if not (maps and isinstance(maps[0], ast.Constant) and maps[0].value is True):
                return False
    return any(target in _STATE_READS | _MAPS_HELPERS for target, _ in calls)


def test_every_write_of_a_sync_state_is_classed() -> None:
    calls = _calls()
    writers = {where for where, found in calls.items() if _calls_named(found, {"write_state"})}
    assert writers == _FRESH | _READ_MODIFY_WRITE, (
        "class the new writer: a fresh detail, or a read with maps=True under the lease"
    )


def test_every_read_a_write_starts_from_reads_the_maps() -> None:
    """Each read-modify-write, each caller of a writer handed its state, each helper they
    read through and each read that mines by the maps reads the state with its maps."""
    calls = _calls()
    handed = {name for _, name in _HANDED}
    callers = {where for where, found in calls.items() if _calls_named(found, handed)}
    for where in (_READ_MODIFY_WRITE - _HANDED) | callers | _MAPS_HELPERS | _MAPS_READERS:
        assert _reads_maps(calls[where]), where


def test_the_census_matches_a_helper_by_its_module() -> None:
    """`require_current` calls `crawl_authority.current`, which shares a helper's name and
    reads no state."""
    calls = _calls()["app.source_sync", "require_current"]
    assert ("app.crawl_authority", "current") in {target for target, _ in calls}
    assert not _reads_maps(calls)


def test_postgres_mode_writes_no_clickhouse_sync_row() -> None:
    """The ClickHouse insert of `write_state` sits behind the Postgres branch's return."""
    tree = ast.parse(Path("server/knowledge/store/sources.py").read_text())
    [fn] = [
        n for n in ast.walk(tree) if isinstance(n, ast.AsyncFunctionDef) and n.name == "write_state"
    ]
    first = fn.body[1]
    assert isinstance(first, ast.If) and "pg.enabled" in ast.unparse(first.test)
    assert isinstance(first.body[-1], ast.Return)
    assert ".insert(" not in ast.unparse(first)
