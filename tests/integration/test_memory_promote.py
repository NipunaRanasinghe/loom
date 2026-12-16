"""memory.promote / memory.demote + shared memory plane.

Covers the explicit promotion path:
  - promote inserts a row into loom.shared and a scope='shared' embedding
  - cross-agent visibility: A promotes; B finds the memory under scope='shared'
  - demote tombstones the shared row + embedding (no longer searchable)
  - demote outside the reversal window still works (was_reversible=False)
  - demote of a non-existent shared key is an idempotent no-op
  - source memory's private layer is unaffected by promote/demote
  - audit_log records both events
  - a definition is promoted from its namespace-wide row with the hash memory.get serves
  - a promotion and a demotion move the namespace's memory write mark
  - memory.definitions.list writes no row
"""

from __future__ import annotations

import asyncio
import json
import sys
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
sys.path.insert(0, str(ROOT))

from tests.integration.test_pg_authority import pg_authority as pg_authority  # noqa: E402
from tests.integration.test_pg_authority import pg_conn as pg_conn  # noqa: E402

# ch_client fixture comes from tests/conftest.py (env-aware so Cloud runs work)


@pytest.fixture
async def detector(control_plane_url: str, mint_test_token):
    """agent-pipeline's Detector — writes the original learning.

    memory.promote / memory.demote are ADMIN-role ops (the explicit
    sharing path is privileged); both agents in this module use an
    admin token so they can drive the promote/demote/cross-agent flow.
    """
    from loom import Agent

    ns = f"sh-{uuid.uuid4().hex[:8]}"
    tok = mint_test_token(org="clickhouse", namespaces=["*"], roles=["admin", "writer"])
    async with Agent(
        org="clickhouse",
        namespace=ns,
        agent="detector",
        base_url=control_plane_url,
        api_key=tok,
    ) as a:
        yield a


@pytest.fixture
async def validator(detector, control_plane_url: str, mint_test_token):
    """Different agent in the same namespace — should see the promoted memory."""
    from loom import Agent

    tok = mint_test_token(org="clickhouse", namespaces=["*"], roles=["admin", "writer"])
    async with Agent(
        org="clickhouse",
        namespace=detector.namespace,
        agent="validator",
        base_url=control_plane_url,
        api_key=tok,
    ) as a:
        yield a


# ============================================================
# promote
# ============================================================


@pytest.mark.asyncio
async def test_promote_writes_shared_row(detector, ch_client) -> None:
    """memory.promote inserts into loom.shared with provenance."""
    await detector.memory.set(
        "lesson_x",
        {"pattern": "always guard nullable Maybe<T> with explicit check"},
        memory_type="semantic",
    )
    result = await detector.memory.promote(
        "lesson_x",
        rationale="observed in 3 unrelated PRs",
    )
    assert "shared_memory_key" in result
    assert result["shared_memory_key"] == "lesson_x"
    assert "promotion_event" in result
    assert "reversible_until" in result

    rows = ch_client.query(
        """
        SELECT memory_key, memory_type, promoted_by, rationale
        FROM loom.shared FINAL
        WHERE org = 'clickhouse' AND namespace = {ns:String}
        """,
        parameters={"ns": detector.namespace},
    ).result_rows
    assert len(rows) == 1
    assert rows[0][0] == "lesson_x"
    assert rows[0][1] == "semantic"
    assert "3 unrelated PRs" in rows[0][3]


@pytest.mark.asyncio
async def test_promote_then_cross_agent_search_finds_it(detector, validator) -> None:
    """Agent A promotes; Agent B searches scope='shared' and finds it."""
    await detector.memory.set(
        "shared_finding",
        {"text": "race condition in concurrent MergeTree part removal"},
        memory_type="semantic",
    )
    await detector.memory.promote("shared_finding", rationale="cross-agent learning")

    hits = await validator.memory.search(
        "race condition in concurrent MergeTree part removal",
        memory_type="semantic",
        scope="shared",
        top_k=5,
    )
    keys = {h.memory_key for h in hits}
    assert "shared_finding" in keys


@pytest.mark.asyncio
async def test_promote_does_not_affect_private(detector) -> None:
    """The original private memory still exists after promotion."""
    await detector.memory.set("k1", {"v": 1}, memory_type="semantic")
    await detector.memory.promote("k1", rationale="x")

    private = await detector.memory.get("k1")
    assert private is not None
    assert private["value"] == {"v": 1}


@pytest.mark.asyncio
async def test_promote_copies_an_object_whose_rendering_is_not_its_text(
    detector, ch_client
) -> None:
    """Fails when the promotion compares its source's stored text with the rendering a
    read serves: a whole float, a null member and an empty object member differ between
    the two, and the promotion answers 503 `ADMISSION_CONTENDED` on every call."""
    value = {"whole": 1.0, "none": None, "empty": {}, "kept": "x"}
    await detector.memory.set("odd_object", value, memory_type="semantic")
    result = await detector.memory.promote("odd_object", rationale="x")
    assert result["shared_memory_key"] == "odd_object"
    rows = ch_client.query(
        """
        SELECT memory_key FROM loom.shared FINAL
        WHERE org = 'clickhouse' AND namespace = {ns:String}
        """,
        parameters={"ns": detector.namespace},
    ).result_rows
    assert rows == [("odd_object",)]


@pytest.mark.asyncio
async def test_promote_nonexistent_source_returns_404(detector) -> None:
    """Promoting a memory that doesn't exist raises NotFound."""
    with pytest.raises(Exception) as ei:
        await detector.memory.promote("never-existed")
    assert "RESOURCE_NOT_FOUND" in str(ei.value)


@pytest.mark.asyncio
async def test_promote_with_target_key_rename(detector, ch_client) -> None:
    """target_key overrides the shared memory_key."""
    await detector.memory.set("private_k", "v1", memory_type="semantic")
    await detector.memory.promote("private_k", target_key="public_k")

    rows = ch_client.query(
        """
        SELECT memory_key FROM loom.shared FINAL
        WHERE org = 'clickhouse' AND namespace = {ns:String}
        """,
        parameters={"ns": detector.namespace},
    ).result_rows
    keys = {r[0] for r in rows}
    assert "public_k" in keys
    assert "private_k" not in keys


# ============================================================
# demote
# ============================================================


@pytest.mark.asyncio
async def test_demote_within_window_tombstones(detector, validator, ch_client) -> None:
    """Demote within reversible_until → was_reversible=True, search no longer finds it."""
    await detector.memory.set(
        "tmp_lesson",
        {"text": "memory leak in materialized view background merge"},
        memory_type="semantic",
    )
    await detector.memory.promote("tmp_lesson", reversible_for_days=7)

    # Before demote: Validator can find it via shared search
    pre = await validator.memory.search("memory leak materialized view", scope="shared", top_k=5)
    assert any(h.memory_key == "tmp_lesson" for h in pre)

    # Demote
    result = await detector.memory.demote("tmp_lesson", rationale="false positive")
    assert result["demoted"] is True
    assert result["was_reversible"] is True
    assert result["tombstoned_at"] is not None

    # After demote: shared search no longer finds it
    post = await validator.memory.search("memory leak materialized view", scope="shared", top_k=5)
    assert not any(h.memory_key == "tmp_lesson" for h in post)

    # The shared row is now tombstoned
    rows = ch_client.query(
        """
        SELECT memory_key, tombstoned_at FROM loom.shared FINAL
        WHERE org = 'clickhouse' AND namespace = {ns:String}
          AND memory_key = 'tmp_lesson'
        """,
        parameters={"ns": detector.namespace},
    ).result_rows
    assert len(rows) == 1
    assert rows[0][1] is not None


@pytest.mark.asyncio
async def test_demote_nonexistent_is_noop(detector) -> None:
    """Demoting a memory that was never promoted is a no-op."""
    result = await detector.memory.demote("never-promoted")
    assert result["demoted"] is False
    assert result["was_reversible"] is False


@pytest.mark.asyncio
async def test_demote_then_re_promote_works(detector) -> None:
    """A demoted key can be re-promoted (new version supersedes the tombstone)."""
    await detector.memory.set("renewable", {"v": 1}, memory_type="semantic")
    await detector.memory.promote("renewable")
    await detector.memory.demote("renewable")
    # Re-promote with new content
    await detector.memory.set("renewable", {"v": 2}, memory_type="semantic")
    result = await detector.memory.promote("renewable")
    assert result["shared_memory_key"] == "renewable"


# ============================================================
# audit
# ============================================================


@pytest.mark.asyncio
async def test_promote_and_demote_emit_audit_rows(detector, ch_client) -> None:
    """Both memory.promote and memory.demote are flagged audit=True."""
    from tests.integration._eventually import eventually

    await detector.memory.set("audited", {"v": 1}, memory_type="semantic")
    await detector.memory.promote("audited", rationale="for the audit trail")
    await detector.memory.demote("audited", rationale="rolled back")

    async def both() -> bool:
        rows = ch_client.query(
            """
            SELECT event_type FROM loom.audit_log
            WHERE namespace = {ns:String} AND event_type IN ('memory.promote', 'memory.demote')
            """,
            parameters={"ns": detector.namespace},
        ).result_rows
        return {r[0] for r in rows} == {"memory.promote", "memory.demote"}

    # The transport's row lands after the call answers.
    await eventually(both, description="the promote and demote audit rows")


@pytest.mark.asyncio
async def test_a_definition_is_promoted_with_the_hash_get_serves(
    control_plane_url: str, mint_test_token, ch_client
) -> None:
    """Through the SDK: the namespace-wide row written as agent '-', refused without a
    hash, promoted with the `content_sha256` memory.get serves, by the token's actor."""
    from loom import Agent
    from loom.errors import ValidationError

    from tests.integration._resources import unique_org

    org, ns = unique_org("definition"), f"def-{uuid.uuid4().hex[:8]}"
    tok = mint_test_token(org=org, namespaces=["*"], roles=["admin", "writer"], subject="definer")
    value = {"term": "ARR", "aliases": ["annual recurring revenue"], "body": "Yearly revenue."}
    async with Agent(
        org=org, namespace=ns, agent="detector", base_url=control_plane_url, api_key=tok
    ) as a:
        await a.memory.set("definition/arr", value, "definition", agent_id="-")
        got = await a.memory.get("definition/arr", agent_id="-")
        with pytest.raises(ValidationError) as e:  # no approved hash
            await a.memory.promote("definition/arr", agent_id="-")
        assert e.value.code == "VALIDATION_FAILED"
        shared_rows = "SELECT count() FROM loom.shared WHERE org = {org:String}"
        assert ch_client.query(shared_rows, parameters={"org": org}).result_rows == [(0,)]
        out = await a.memory.share(
            "definition/arr",
            agent_id="-",
            approved_sha256=got["content_sha256"],
            approver="lead",
            rationale="the finance glossary",
        )
    assert out["shared_memory_key"] == "definition/arr" and out["ignored_args"] == ["approver"]
    rows = ch_client.query(
        """
        SELECT memory_type, value, promoted_by, promoted_from, promoted_from_candidate_id,
               promotion_event, rationale, confidence
        FROM loom.shared FINAL
        WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = 'definition/arr'
        """,
        parameters={"org": org, "ns": ns},
    ).result_rows
    (
        (memory_type, stored, promoted_by, promoted_from, candidate, event, rationale, confidence),
    ) = rows
    assert memory_type == "definition" and json.loads(stored) == value
    assert promoted_by == "process:definer"  # the token's actor, not the body's approver
    assert promoted_from == [f"{org}/{ns}/-/-/-/definition/arr"]
    assert candidate is None and str(event) == out["promotion_event"]
    assert rationale == "the finance glossary" and confidence == 1.0


@pytest.mark.asyncio
async def test_a_name_is_held_until_its_definition_is_demoted(
    control_plane_url: str, mint_test_token
) -> None:
    """Through the server: a name another definition holds is refused, the definition's
    own revision is not, and demoting it gives the name back."""
    from loom import Agent
    from loom.errors import LoomError

    from tests.integration._resources import unique_org

    org, ns = unique_org("definition-names"), f"def-{uuid.uuid4().hex[:8]}"
    tok = mint_test_token(org=org, namespaces=["*"], roles=["admin", "writer"], subject="definer")
    async with Agent(
        org=org, namespace=ns, agent="detector", base_url=control_plane_url, api_key=tok
    ) as a:

        async def promote(key: str, value: dict) -> dict:
            await a.memory.set(key, value, "definition", agent_id="-")
            got = await a.memory.get(key, agent_id="-")
            return await a.memory.promote(key, agent_id="-", approved_sha256=got["content_sha256"])

        await promote("definition/arr", {"term": "ARR", "body": "Annual recurring revenue."})
        revenue = {"term": "Revenue", "aliases": ["arr"], "body": "Yearly income."}
        with pytest.raises(LoomError) as e:
            await promote("definition/revenue", revenue)
        assert e.value.code == "DEFINITION_NAME_TAKEN"
        assert e.value.detail["conflicting_keys"] == ["definition/arr"]
        assert e.value.detail["names"] == ["arr"]
        # Its own revision holds the name already.
        await promote("definition/arr", {"term": "ARR", "body": "Yearly recurring revenue."})
        await a.memory.demote("definition/arr")
        out = await promote("definition/revenue", revenue)
    assert out["shared_memory_key"] == "definition/revenue"


@pytest.mark.asyncio
async def test_promotions_racing_for_one_name_leave_one_holder(
    control_plane_url: str, mint_test_token, ch_client
) -> None:
    """Through the server: three definitions sharing a term, promoted at once, leave one
    shared row; the others are refused by name or by the namespace's claim."""
    from loom import Agent
    from loom.errors import LoomError

    from tests.integration._resources import unique_org

    org, ns = unique_org("definition-race"), f"def-{uuid.uuid4().hex[:8]}"
    tok = mint_test_token(org=org, namespaces=["*"], roles=["admin", "writer"], subject="definer")
    keys = [f"definition/arr-{i}" for i in range(3)]
    async with Agent(
        org=org, namespace=ns, agent="detector", base_url=control_plane_url, api_key=tok
    ) as a:
        hashes = {}
        for key in keys:
            await a.memory.set(key, {"term": "ARR", "body": key}, "definition", agent_id="-")
            hashes[key] = (await a.memory.get(key, agent_id="-"))["content_sha256"]
        results = await asyncio.gather(
            *(a.memory.promote(k, agent_id="-", approved_sha256=hashes[k]) for k in keys),
            return_exceptions=True,
        )
    refused = [r.code for r in results if isinstance(r, LoomError)]
    assert len(refused) == 2, results
    assert set(refused) <= {"DEFINITION_NAME_TAKEN", "OVERLOADED"}
    count = ch_client.query(
        "SELECT count() FROM loom.shared FINAL WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": org, "ns": ns},
    ).result_rows[0][0]
    assert count == 1


@pytest.mark.asyncio
async def test_an_mcp_agent_promotes_a_definition_as_its_description_says(
    control_plane_url: str, mint_test_token
) -> None:
    """Through MCP: memory.get of the namespace-wide row serves the hash, and
    memory.promote with agent='-' and that hash shares it."""
    import httpx
    from loom import Agent

    from tests.integration._resources import unique_org

    org, ns = unique_org("definition-mcp"), f"def-{uuid.uuid4().hex[:8]}"
    tok = mint_test_token(org=org, namespaces=["*"], roles=["admin", "writer"], subject="definer")
    async with Agent(
        org=org, namespace=ns, agent="detector", base_url=control_plane_url, api_key=tok
    ) as a:
        await a.memory.set(
            "definition/arr", {"term": "ARR", "body": "x"}, "definition", agent_id="-"
        )

    async def call(tool: str, arguments: dict) -> dict:
        rpc = {"jsonrpc": "2.0", "id": 1, "method": "tools/call"}
        rpc["params"] = {"name": tool, "arguments": {"namespace": ns, **arguments}}
        headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
        async with httpx.AsyncClient(base_url=control_plane_url, timeout=60.0) as c:
            r = await c.post("/mcp", json=rpc, headers=headers)
        assert r.status_code == 200, r.text[:400]
        result = r.json()["result"]
        assert not result.get("isError"), result
        return result["structuredContent"]

    row = {"memory_key": "definition/arr", "agent": "-"}
    got = await call("loom_memory_get", row)
    out = await call("loom_memory_promote", {**row, "approved_sha256": got["content_sha256"]})
    assert out["shared_memory_key"] == "definition/arr"


@pytest.mark.asyncio
async def test_a_promotion_racing_a_demote_leaves_the_row_and_its_vector_agreeing(
    control_plane_url: str, mint_test_token, ch_client
) -> None:
    """Through the server: a definition's revision and its demote sent at once leave its
    shared row and its shared vector both live or both retired."""
    from loom import Agent

    from tests.integration._resources import unique_org

    org, ns = unique_org("definition-demote-race"), f"def-{uuid.uuid4().hex[:8]}"
    tok = mint_test_token(org=org, namespaces=["*"], roles=["admin", "writer"], subject="definer")
    key = "definition/arr"
    async with Agent(
        org=org, namespace=ns, agent="detector", base_url=control_plane_url, api_key=tok
    ) as a:

        async def approved(body: str) -> str:
            await a.memory.set(key, {"term": "ARR", "body": body}, "definition", agent_id="-")
            return (await a.memory.get(key, agent_id="-"))["content_sha256"]

        first = await approved("Annual recurring revenue.")
        await a.memory.promote(key, agent_id="-", approved_sha256=first)
        revision = await approved("Yearly recurring revenue.")
        results = await asyncio.gather(
            a.memory.promote(key, agent_id="-", approved_sha256=revision),
            a.memory.demote(key),
            return_exceptions=True,
        )
    # Each answered, or found the other holding the namespace.
    for r in results:
        assert not isinstance(r, Exception) or getattr(r, "code", "") == "OVERLOADED", r
    params = {"org": org, "ns": ns, "k": key}
    live_row = ch_client.query(
        "SELECT tombstoned_at IS NULL FROM loom.shared FINAL"
        " WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = {k:String}",
        parameters=params,
    ).result_rows[0][0]
    vectors = ch_client.query(
        "SELECT countIf(tombstoned_at IS NULL), count() FROM loom.memory_embeddings FINAL"
        " WHERE org = {org:String} AND namespace = {ns:String} AND scope = 'shared'"
        " AND memory_key = {k:String}",
        parameters=params,
    ).result_rows[0]
    # Retired mirrors may be physically removed when their source is absent.
    assert bool(vectors[0]) == bool(live_row), (live_row, vectors)


@pytest.mark.asyncio
async def test_the_definitions_list_says_which_are_governed(
    control_plane_url: str, mint_test_token
) -> None:
    """Through the server: a promoted definition is governed until its source is edited,
    and governed again when the edit is reverted; a writer may not list."""
    from loom import Agent
    from loom.errors import AuthInsufficient

    from tests.integration._resources import unique_org

    org, ns = unique_org("definition-list"), f"def-{uuid.uuid4().hex[:8]}"
    admin = mint_test_token(org=org, namespaces=["*"], roles=["admin", "writer"], subject="lead")
    writer = mint_test_token(org=org, namespaces=["*"], roles=["writer"], subject="bot")
    key, value = "definition/arr", {"term": "ARR", "body": "Annual recurring revenue."}

    async with Agent(
        org=org, namespace=ns, agent="detector", base_url=control_plane_url, api_key=admin
    ) as a:

        async def verdict() -> tuple[str, str | None]:
            (entry,) = (await a.client.memory.definitions_list())["definitions"]
            return entry["verdict"], entry["lapse_reason"]

        await a.memory.set(key, value, "definition", agent_id="-")
        got = await a.memory.get(key, agent_id="-")
        await a.memory.promote(key, agent_id="-", approved_sha256=got["content_sha256"])
        assert await verdict() == ("governed", None)
        await a.memory.set(key, {**value, "body": "Edited."}, "definition", agent_id="-")
        assert await verdict() == ("lapsed", "changed")
        await a.memory.set(key, value, "definition", agent_id="-")
        assert await verdict() == ("governed", None)
    async with Agent(
        org=org, namespace=ns, agent="detector", base_url=control_plane_url, api_key=writer
    ) as w:
        with pytest.raises(AuthInsufficient):
            await w.client.memory.definitions_list()


@pytest.mark.asyncio
async def test_the_definitions_list_changes_no_row(
    control_plane_url: str, mint_test_token, ch_client
) -> None:
    """Through the server: listing a namespace's shared definitions writes no version of
    a memory row or of a shared row."""
    from loom import Agent

    from tests.integration._eventually import eventually
    from tests.integration._resources import unique_org

    org, ns = unique_org("definition-list-read"), f"def-{uuid.uuid4().hex[:8]}"
    tok = mint_test_token(org=org, namespaces=["*"], roles=["admin", "writer"], subject="lead")
    key, value = "definition/arr", {"term": "ARR", "body": "Annual recurring revenue."}

    def versions() -> list[tuple[int, int]]:
        # No FINAL: a version written and not merged yet counts.
        return [
            ch_client.query(
                f"SELECT count(), max(version) FROM loom.{table}"
                " WHERE org = {org:String} AND namespace = {ns:String}",
                parameters={"org": org, "ns": ns},
            ).result_rows[0]
            for table in ("memory", "shared")
        ]

    async def one_of_each() -> list[tuple[int, int]] | None:
        # The rows the list would have had to write. Under the Postgres authority a first
        # write answers before ClickHouse holds its row.
        found = versions()
        return found if [count for count, _ in found] == [1, 1] else None

    async with Agent(
        org=org, namespace=ns, agent="detector", base_url=control_plane_url, api_key=tok
    ) as a:
        await a.memory.set(key, value, "definition", agent_id="-")
        got = await a.memory.get(key, agent_id="-")
        await a.memory.promote(key, agent_id="-", approved_sha256=got["content_sha256"])
        before = await eventually(one_of_each, description="the definition's rows in ClickHouse")
        listed = await a.client.memory.definitions_list()
        after = versions()
    (entry,) = listed["definitions"]
    assert (entry["memory_key"], entry["verdict"]) == (key, "governed")
    assert after == before


@pytest.mark.asyncio
async def test_a_promotion_and_a_demotion_move_the_memory_write_mark(
    control_plane_url: str, mint_test_token, ch_client
) -> None:
    """Through the server: the namespace's memory mark reaches each shared write's time."""
    from loom import Agent

    from server.core.datetimes import as_aware_utc
    from tests.integration._resources import unique_org

    org, ns = unique_org("shared-write-mark"), f"wm-{uuid.uuid4().hex[:8]}"
    tok = mint_test_token(org=org, namespaces=["*"], roles=["admin", "writer"], subject="lead")
    params = {"org": org, "ns": ns}

    async def mark_reaches(at: datetime) -> None:
        at = as_aware_utc(at)
        at_ns = int(at.timestamp() * 1e9)
        for _ in range(60):
            mark = ch_client.query(
                "SELECT max(last_write) FROM loom.namespace_write_marks"
                " WHERE org = {org:String} AND namespace = {ns:String} AND plane = 'memory'",
                parameters=params,
            ).result_rows[0][0]
            if as_aware_utc(mark) >= at:
                # Nothing else moved it: the namespace's last memory row is older.
                last_row = ch_client.query(
                    "SELECT max(version) FROM loom.memory"
                    " WHERE org = {org:String} AND namespace = {ns:String}",
                    parameters=params,
                ).result_rows[0][0]
                assert last_row < at_ns
                return
            await asyncio.sleep(0.5)
        raise AssertionError(f"the memory mark {mark} never reached {at}")

    def shared(column: str) -> datetime:
        return ch_client.query(
            f"SELECT {column} FROM loom.shared FINAL"
            " WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = 'note'",
            parameters=params,
        ).result_rows[0][0]

    async with Agent(
        org=org, namespace=ns, agent="bot", base_url=control_plane_url, api_key=tok
    ) as a:
        await a.memory.set("note", "the build runs on Tuesdays", "semantic")
        # Past the mark's second, so only the shared write can move it to the row's time.
        await asyncio.sleep(1.5)
        await a.memory.promote("note")
        await mark_reaches(shared("promoted_at"))
        await asyncio.sleep(1.5)
        await a.memory.demote("note")
        await mark_reaches(shared("tombstoned_at"))


@pytest.mark.asyncio
@pytest.mark.parametrize("op", ["memory.set", "memory.bulk_set"])
async def test_a_definition_is_searched_only_while_its_source_exists_and_is_not_sensitive(
    control_plane_url: str, mint_test_token, op: str
) -> None:
    """Through the server: a promoted definition is found under scope='shared' by
    memory.search and memory.search_trace until its source is written again with its text
    under a `medium` label, again once it is `low`, and no longer once it is deleted."""
    from loom import Agent

    from tests.integration._resources import unique_org

    org, ns = unique_org("definition-relabel"), f"def-{uuid.uuid4().hex[:8]}"
    tok = mint_test_token(org=org, namespaces=["*"], roles=["admin", "writer"], subject="lead")
    key, value = "definition/arr", {"term": "ARR", "body": "Annual recurring revenue."}
    async with Agent(
        org=org, namespace=ns, agent="detector", base_url=control_plane_url, api_key=tok
    ) as a:

        async def found() -> tuple[bool, bool]:
            shared = await a.memory.search("annual recurring revenue", scope="shared", top_k=5)
            trace = await a.call(
                "memory.search_trace",
                {"namespace": ns, "query": "annual recurring revenue", "scope": "shared"},
            )
            # A withheld definition is not one the authority stopped serving.
            assert trace["stale_dropped"] == 0
            return (
                key in {h.memory_key for h in shared},
                key in {h["memory_key"] for h in trace["results"]},
            )

        async def relabel(level: str) -> None:
            entry = {"memory_key": key, "value": value, "memory_type": "definition"}
            if op == "memory.set":
                body = {"namespace": ns, "agent": "-", "sensitivity": level, **entry}
            else:
                body = {"namespace": ns, "agent": "-", "entries": [{**entry, "sensitivity": level}]}
            await a.call(op, body)

        await a.memory.set(key, value, "definition", agent_id="-")
        got = await a.memory.get(key, agent_id="-")
        await a.memory.promote(key, agent_id="-", approved_sha256=got["content_sha256"])
        assert await found() == (True, True)
        await relabel("medium")
        assert await found() == (False, False)
        await relabel("low")
        assert await found() == (True, True)
        # Its source deleted, no label says the copy may be served.
        await a.call("memory.delete", {"namespace": ns, "agent": "-", "memory_key": key})
        assert await found() == (False, False)


@pytest.mark.asyncio
async def test_under_postgres_a_promotion_commits_a_head_its_projection_follows(
    detector, ch_client, pg_conn
) -> None:
    """Under the Postgres authority the shared key's head is Postgres's: a promotion commits
    it with its source, its held job completes once loom.shared holds the row at the head's
    version, a second promotion keeps the head's memory id, and a demote leaves a tombstone
    head that loom.shared follows."""
    ns = detector.namespace
    await detector.memory.set("pg_lesson", {"text": "head first"}, memory_type="semantic")
    source = await detector.memory.get("pg_lesson")
    await detector.memory.promote("pg_lesson")

    async def head() -> Any:
        return await pg_conn.fetchrow(
            "SELECT memory_id, version, actor, source_class, row->>'tombstoned_at' AS gone "
            "FROM loom.shared_current WHERE org = 'clickhouse' AND namespace = $1 "
            "AND memory_key = 'pg_lesson'",
            ns,
        )

    def projected() -> list[tuple[Any, ...]]:
        return [
            tuple(r)
            for r in ch_client.query(
                "SELECT version, tombstoned_at IS NOT NULL FROM loom.shared FINAL "
                "WHERE org = 'clickhouse' AND namespace = {ns:String} "
                "AND memory_key = 'pg_lesson'",
                parameters={"ns": ns},
            ).result_rows
        ]

    first = await head()
    assert first is not None and first["gone"] is None
    assert first["source_class"] == source["source_class"]
    assert projected() == [(first["version"], False)]
    sources = await pg_conn.fetch(
        "SELECT user_id, source_id FROM loom.shared_sources "
        "WHERE org = 'clickhouse' AND namespace = $1 AND memory_key = 'pg_lesson'",
        ns,
    )
    assert [str(s["source_id"]) for s in sources] == [source["memory_id"]]
    pending = await pg_conn.fetchval(
        "SELECT count(*) FROM loom.jobs WHERE org = 'clickhouse' AND kind = 'shared.publish' "
        "AND namespace = $1 AND state <> 'done'",
        ns,
    )
    assert pending == 0

    await detector.memory.promote("pg_lesson")
    second = await head()
    assert second["memory_id"] == first["memory_id"] and second["version"] > first["version"]
    assert projected() == [(second["version"], False)]

    assert (await detector.memory.demote("pg_lesson"))["demoted"] is True
    gone = await head()
    assert gone["memory_id"] == first["memory_id"] and gone["gone"] is not None
    assert projected() == [(gone["version"], True)]
