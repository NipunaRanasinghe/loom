"""The mirror registry (`loom.knowledge_mirrors`) and its erasure: the store's statements
on clickhouse-local, a namespace erasure's steps over the mirrors, and the
census that keeps a name with a live mirror from being taken
(docs/architecture/document-sources.md)."""

from __future__ import annotations

import asyncio
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from server.core.ch import sequential_reads_active
from server.erasure.app import saga_steps
from server.erasure.store import census as erasure_census
from server.identity.store import namespace_census
from server.knowledge.app import mirrors as app_mirrors
from server.knowledge.store import mirrors
from tests.unit.ch_fake import RecordingCH
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl
from tests.unit.erasure_saga_stub import saga_runner
from tests.unit.schema_ddl import column_names

ORG = "o"
MIRROR = "acl-" + "a" * 24
OLD_MIRROR = "acl-" + "b" * 24

needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse not installed")


@needs_clickhouse
def test_the_registry_keeps_every_mirror_a_namespace_had(tmp_path: Path) -> None:
    ch = KeptCH(tmp_path, *[ddl(t.removeprefix("loom.")) for t in namespace_census.STATE_TABLES])

    async def scenario() -> None:
        await ch.insert(mirrors.TABLE, [{"org": ORG, "namespace": "team", "mirror": OLD_MIRROR}])
        await mirrors.forget_mirrors(ORG, {OLD_MIRROR: "team"}, ch=ch)
        await ch.insert(mirrors.TABLE, [{"org": ORG, "namespace": "team", "mirror": MIRROR}])
        found = await mirrors.mirrors_of(ORG, ["team", "other"], ch=ch)
        # In name order, so the mirror pass binds the same list on every run.
        assert list(found.items()) == [(MIRROR, "team"), (OLD_MIRROR, "team")]
        assert await mirrors.mirrors_of("other-org", ["team"], ch=ch) == {}
        assert await namespace_census.in_use(ORG, "team", [], ch=ch)  # type: ignore[arg-type]
        # Only the new mirror is live: the old one was forgotten.
        assert await mirrors.mirrors_of(ORG, ["team"], live_only=True, ch=ch) == {MIRROR: "team"}
        await mirrors.forget_mirrors(ORG, found, ch=ch)
        # Forgotten, the mirrors still reach a later erasure, and no longer hold the name;
        # a later forget finds none live to write again.
        assert await mirrors.mirrors_of(ORG, ["team"], ch=ch) == found
        assert await mirrors.mirrors_of(ORG, ["team"], live_only=True, ch=ch) == {}
        assert not await namespace_census.in_use(ORG, "team", [], ch=ch)  # type: ignore[arg-type]

    asyncio.run(scenario())


def test_no_namespaces_read_nothing() -> None:
    class _NoReads:
        async def query_all(self, *_: Any, **__: Any) -> Any:
            raise AssertionError("no statement for no namespaces")

    assert asyncio.run(mirrors.mirrors_of(ORG, [], ch=_NoReads())) == {}  # type: ignore[arg-type]


@pytest.fixture
def registry(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """`team` has one mirror; the calls the steps make on the registry."""
    calls: list[Any] = []

    async def _mirrors_of(
        org: str, namespaces: list[str], live_only: bool = False, ch: Any = None
    ) -> dict[str, str]:
        # Read on every replica's writes, or a mirror made on another one is missed.
        assert sequential_reads_active()
        calls.append(("mirrors_of", namespaces, ch, live_only))
        return {MIRROR: "team"} if "team" in namespaces else {}

    async def _forget(org: str, found: dict[str, str]) -> None:
        calls.append(("forget", found))

    monkeypatch.setattr(app_mirrors, "mirrors_of", _mirrors_of)
    monkeypatch.setattr(app_mirrors, "forget_mirrors", _forget)
    return calls


def _recorded() -> tuple[list[Any], Any]:
    seen: list[Any] = []

    async def step(org: str, namespace: Any) -> int:
        seen.append(namespace)
        return 1

    return seen, step


async def test_a_scope_with_a_mirror_is_erased_in_one_pass(registry: list[Any]) -> None:
    seen, step = _recorded()
    async with saga_steps.erased_scope(ORG, "namespace", "team") as scope:
        assert await step(ORG, scope) == 1
    # One pass, so a Postgres step commits one mark and an org-wide step runs once.
    assert seen == [["team", MIRROR]]


async def test_a_scope_without_a_mirror_keeps_its_own_name(registry: list[Any]) -> None:
    seen, step = _recorded()
    async with saga_steps.erased_scope(ORG, "namespace", "other") as scope:
        await step(ORG, scope)
    assert seen == ["other"]


async def test_a_scope_naming_its_own_mirror_lists_it_once(registry: list[Any]) -> None:
    seen, step = _recorded()
    async with saga_steps.erased_scope(ORG, "namespace", ["team", MIRROR]) as scope:
        await step(ORG, scope)
    assert seen == [["team", MIRROR]]


async def test_a_list_scope_covers_every_named_namespace_s_mirrors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _mirrors_of(
        org: str, namespaces: list[str], live_only: bool = False, ch: Any = None
    ) -> dict[str, str]:
        return {m: ns for m, ns in [(MIRROR, "a"), (OLD_MIRROR, "b")] if ns in namespaces}

    monkeypatch.setattr(app_mirrors, "mirrors_of", _mirrors_of)
    seen, step = _recorded()
    async with saga_steps.erased_scope(ORG, "namespace", ["a", "b", "c"]) as scope:
        await step(ORG, scope)
    assert seen == [["a", "b", "c", MIRROR, OLD_MIRROR]]


async def test_a_list_with_one_mirrored_namespace_is_erased_whole(registry: list[Any]) -> None:
    seen, step = _recorded()
    async with saga_steps.erased_scope(ORG, "namespace", ["team", "other"]) as scope:
        await step(ORG, scope)
    # `other` has no mirror and is deleted too: the scope runs as one pass.
    assert seen == [["team", "other", MIRROR]]


async def test_a_mirror_named_in_the_scope_is_erased_and_has_no_mirror_looked_up(
    registry: list[Any],
) -> None:
    seen, step = _recorded()
    async with saga_steps.erased_scope(ORG, "namespace", OLD_MIRROR) as scope:
        await step(ORG, scope)
    assert seen == [[OLD_MIRROR]]
    assert registry == []


def test_the_mirrors_are_forgotten_after_every_step_that_erases_their_rows(
    registry: list[Any],
) -> None:
    # Only the Postgres rows' forget and the copy rules step follow: no rule names a mirror
    # at either end.
    assert [name for name, _ in saga_steps.NAMESPACE_STEPS[-3:]] == [
        "knowledge_mirrors.forget",
        "pg_knowledge_mirrors.forget",
        "copy_rules.delete",
    ]
    assert asyncio.run(saga_steps._step_forget_mirrors_by_ns(ORG, "team")) == 1
    # Only the live mirrors are written again and counted.
    assert registry == [("mirrors_of", ["team"], None, True), ("forget", {MIRROR: "team"})]


def test_an_erasure_of_only_a_mirror_leaves_its_registry_row_live(registry: list[Any]) -> None:
    # The owning name stays in use until its own erasure, or the mirror-erase command.
    assert asyncio.run(saga_steps._step_forget_mirrors_by_ns(ORG, MIRROR)) == 0
    assert not [c for c in registry if c[0] == "forget" and c[1]]


def test_a_namespace_erasure_with_a_mirror_deletes_both_and_counts_both(
    registry: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    run = saga_runner(monkeypatch)
    censused: list[Any] = []

    async def _census(org: str, scope_type: str, scope_value: Any, **_: Any) -> dict[str, int]:
        censused.append(scope_value)
        return {}

    monkeypatch.setattr(erasure_census, "residue_census", _census)
    trace = dict(asyncio.run(run("namespace", "team")))
    assert ("LIGHTWEIGHT", "loom.memory") in trace["memory.tombstone"]
    assert ("UPDATE", "loom.memory") not in trace["memory.tombstone"]
    assert censused == [["team", MIRROR]]
    assert ("forget", {MIRROR: "team"}) in registry


def test_a_replay_runs_each_step_over_the_mirrors_too(
    registry: list[Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.erasure.api.erasure import ErasureRequestInput
    from server.erasure.app import replay

    seen, step = _recorded()
    body = ErasureRequestInput(org=ORG, scope_type="namespace", scope_value="team", requester="r")
    marked: list[bool] = []

    async def promote(row: Any) -> None:
        row["mirror_marked"] = True
        marked.append(True)

    monkeypatch.setattr(replay, "_promote_mark", promote)
    row: Any = {"requested_at": datetime(2026, 3, 4, 5, 6, 7)}
    asyncio.run(replay._run_steps(body, "e1", [("memory.tombstone", step)], row))
    assert marked == [True]
    assert seen == [["team", MIRROR]]


def test_a_registry_write_is_a_full_row(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = RecordingCH()
    ch.install(monkeypatch)
    asyncio.run(mirrors.forget_mirrors(ORG, {MIRROR: "team"}))
    [row] = ch.inserted("knowledge_mirrors")
    # Every column but `version`, which the server's clock sets.
    assert set(row) | {"version"} == set(column_names("knowledge_mirrors"))


def _counted(monkeypatch: pytest.MonkeyPatch, left_in_mirror: int) -> list[Any]:
    """The census answers `left_in_mirror` rows of loom.memory for the scope with its
    mirror."""
    counted: list[Any] = []

    async def _count(org: str, scope_type: str, scope: Any, **_: Any) -> dict[str, int]:
        counted.append(scope)
        return {"loom.memory": left_in_mirror if scope == ["team", MIRROR] else 0}

    async def _pairs(org: str, scope_type: str, scope: Any, **_: Any) -> Any:
        return await _count(org, scope_type, scope), {}

    async def _objects(org: str, scope: Any) -> int:
        return 0

    monkeypatch.setattr(erasure_census, "residue_census", _count)
    monkeypatch.setattr(erasure_census, "evidence_census", _pairs)
    monkeypatch.setattr(erasure_census, "object_residue", _objects)
    return counted


def test_an_erasure_fails_on_any_row_left_in_a_mirror(
    registry: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    counted = _counted(monkeypatch, left_in_mirror=1)
    from server.erasure.app import saga

    async def checkpoint(**kw: Any) -> None:
        assert kw["row"]["mirror_marked"]

    monkeypatch.setattr(saga, "checkpoint", checkpoint)
    monkeypatch.setattr(saga, "authority_steps", lambda _: [])
    holder: dict[str, Any] = {}
    row: Any = {}
    with pytest.raises(saga_steps.ErasureStepError) as failed:
        asyncio.run(
            saga._saga_namespace(
                ORG,
                "team",
                completed=set(),
                row=row,
                verify=holder,
                external=False,
            )
        )
    assert isinstance(failed.value.cause, saga_steps.ErasureResidueError)
    assert row["mirror_marked"]
    assert counted == [["team", MIRROR]]
    assert holder["per_table"]["loom.memory"] == 1


def test_the_erased_scope_reads_the_registry_on_the_caller_s_connection(
    registry: list[Any],
) -> None:
    conn = object()

    async def scenario() -> Any:
        async with saga_steps.erased_scope(ORG, "namespace", "team", ch=conn) as scope:  # type: ignore[arg-type]
            return scope

    assert asyncio.run(scenario()) == ["team", MIRROR]
    assert ("mirrors_of", ["team"], conn, False) in registry


def test_a_failed_saga_s_census_counts_the_mirror(
    registry: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.erasure.app import saga

    _counted(monkeypatch, left_in_mirror=3)
    verify: dict[str, Any] = {}
    marked: list[bool] = []

    async def checkpoint(**kw: Any) -> None:
        marked.append(kw["row"]["mirror_marked"])

    monkeypatch.setattr(saga, "checkpoint", checkpoint)
    asyncio.run(
        saga._census_tail(
            ORG,
            "namespace",
            "team",
            verify,
            row={},
            completed=set(),
        )
    )
    assert marked == [True]
    assert verify["per_table"] == {"loom.memory": 3}


def test_erasure_re_verify_reports_what_a_mirror_still_holds(
    registry: list[Any], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import argparse

    from server.cli import hygiene
    from server.erasure.store import health as erasure_health
    from server.erasure.store import ledger as erasure_ledger

    _counted(monkeypatch, left_in_mirror=4)
    row = {
        "id": "e1", "org": ORG, "scope_type": "namespace", "scope_value": "team",
        "attempts": 1, "steps_completed": [], "failure_reason": "x",
        "requested_at": datetime(2026, 3, 4, 5, 6, 7),
    }  # fmt: skip

    async def _failed(**_: Any) -> list[dict[str, Any]]:
        return [row]

    async def _gauges(**_: Any) -> dict[str, int]:
        return {"orphan_entity_vectors": 0, "orphan_graph_namespaces": 0}

    monkeypatch.setattr(erasure_ledger, "list_failed_requests", _failed)
    monkeypatch.setattr(erasure_health, "integrity_counts", _gauges)
    args = argparse.Namespace(
        purge=False, completed_since=None, skip_external=False, org="", id=None, orphan_graph=False,
        resume=False,
    )  # fmt: skip
    asyncio.run(hygiene._re_verify_run(None, args))
    out = capsys.readouterr().out
    assert 'residue now: 4 {"memory": 4}' in out
    assert "scope=2 name(s)" in out  # the namespace and its mirror


def test_erasure_re_verify_of_a_completed_saga_reads_its_mirrors_links(
    registry: list[Any], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from server.cli import hygiene
    from server.erasure.store import (
        steps_discussion_turns,
        steps_graph,
        steps_ledgers,
        steps_lineage,
        steps_living_documents,
        steps_memory,
    )
    from server.knowledge.app import resting_documents

    scopes: list[Any] = []

    async def _orphans(org: str, scope_type: str, scope: Any, **_: Any) -> dict[str, int]:
        scopes.append(scope)
        return {}

    async def _none_left(org: str, scope_type: str, scope: Any, **_: Any) -> int:
        scopes.append(scope)
        return 0

    async def _no_residue(org: str, namespaces: Any, **_: Any) -> Any:
        scopes.append(namespaces)
        return resting_documents.NO_RESIDUE

    monkeypatch.setattr(steps_graph, "count_orphan_row_links", _orphans)
    monkeypatch.setattr(resting_documents, "erased_residue", _no_residue)
    monkeypatch.setattr(steps_ledgers, "count_late_read_receipts", _none_left)
    monkeypatch.setattr(steps_memory, "count_shared_versions_before", _none_left)
    monkeypatch.setattr(steps_living_documents, "count_before", _none_left)
    monkeypatch.setattr(steps_living_documents, "count_drafts_before", _none_left)
    monkeypatch.setattr(steps_lineage, "count_before", _none_left)
    monkeypatch.setattr(steps_discussion_turns, "count_before", _none_left)
    row = {
        "id": "e1", "org": ORG, "scope_type": "namespace", "scope_value": "team",
        "requested_at": datetime(2026, 3, 4, 5, 6, 7),
        "verified_at": datetime(2026, 3, 4, 5, 9, 0),
    }  # fmt: skip
    assert asyncio.run(hygiene._re_verify_completed(None, row, resume=False)) == 0
    # Each check reads the namespace and its mirror, as the saga erased them, the decision
    # marks naming their addresses too.
    assert scopes == [["team", MIRROR]] * 8


def test_a_listing_row_is_a_full_row(monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import UTC, datetime

    ch = RecordingCH()
    ch.install(monkeypatch)
    asyncio.run(mirrors.record_listing(ORG, MIRROR, "sid", "decks", datetime.now(UTC)))
    [row] = ch.inserted("knowledge_source_listings")
    assert set(row) | {"version"} == set(column_names("knowledge_source_listings"))


def test_a_registered_mirror_is_a_full_row(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = RecordingCH()
    ch.install(monkeypatch)
    asyncio.run(mirrors.add_mirror(ORG, "team", MIRROR))
    [row] = ch.inserted("knowledge_mirrors")
    assert set(row) | {"version"} == set(column_names("knowledge_mirrors"))
    assert row["mirror"] == MIRROR and row["deleted"] is False
