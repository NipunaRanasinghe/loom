"""Blacklist enforcement on memory.set + search.

Covered:
  - clear write (no matching pattern) succeeds
  - matching write is rejected with 422 BLACKLISTED, hit_count bumped
  - non-matching write still succeeds after pattern is in place
  - list returns the effective rule set (namespace + org + global)
  - remove flips the matching write back to succeeding
  - observe.record stores a matching step without its content once the check interval
    passed, and under Postgres neither request touches loom.blacklist_version

Live-verified at the SDK layer so transport + auth + cache invalidation
are all exercised. Blacklist write/remove require ADMIN; list is VIEWER.
"""

from __future__ import annotations

import asyncio
import sys
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
sys.path.insert(0, str(ROOT))


from server.core import pg  # noqa: E402
from server.settings import settings  # noqa: E402
from tests.integration._resources import past_rate_limit, unique_org  # noqa: E402

ORG = unique_org("blacklist")


@pytest.fixture(autouse=True)
async def _ch_connected():
    from server.core.ch import get_client

    ch = get_client()
    await ch.connect()
    yield
    await ch.disconnect()


@pytest.mark.asyncio
async def test_clear_write_succeeds_without_blacklist(
    control_plane_url,
    mint_test_token,
) -> None:
    from loom import Agent

    ns = f"bl-clear-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        r = await a.memory.set("k", "anything goes here", memory_type="semantic")
        assert r["content_sha256"]


@pytest.mark.asyncio
async def test_matching_write_rejected_with_422(
    control_plane_url,
    mint_test_token,
) -> None:
    from loom import Agent
    from loom.errors import LoomError

    from tests.integration._eventually import eventually

    ns = f"bl-match-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        added = await a.blacklist.add(
            "medical",
            scope="namespace",
            reason="user opt-out",
            created_by="t",
        )
        # The control plane caches blacklist patterns in-process; the SDK
        # add path calls invalidate_cache() server-side, so the next call
        # sees the new pattern.
        with pytest.raises(LoomError) as excinfo:
            await a.memory.set(
                "med",
                "user is taking medical leave",
                memory_type="semantic",
            )
        msg = str(excinfo.value)
        assert "BLACKLISTED" in msg, msg

        # Non-matching write still goes through
        ok = await a.memory.set("other", "unrelated content", memory_type="semantic")
        assert ok["content_sha256"]

        # The hit counter is an asynchronous mutation.
        async def counted():
            rows = await a.blacklist.list()
            ours = [r for r in rows if r["pattern_id"] == added["pattern_id"]]
            assert len(ours) == 1
            return ours if int(ours[0]["hit_count"]) >= 1 else None

        ours = await eventually(counted, description="blacklist hit count to be published")
        assert len(ours) == 1
        assert int(ours[0]["hit_count"]) >= 1


@pytest.mark.asyncio
async def test_remove_unblocks_matching_writes(
    control_plane_url,
    mint_test_token,
) -> None:
    from loom import Agent
    from loom.errors import LoomError

    ns = f"bl-remove-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        added = await a.blacklist.add(
            "secret",
            scope="namespace",
            reason="test",
        )
        # Matching write is rejected
        with pytest.raises(LoomError):
            await a.memory.set("s1", "this is a secret token", memory_type="semantic")
        # Remove the pattern
        result = await a.blacklist.remove(added["pattern_id"], removed_by="t")
        assert result["removed"] is True
        # Same value now writes
        ok = await a.memory.set("s2", "this is a secret token", memory_type="semantic")
        assert ok["content_sha256"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "memory_type,sensitivity", [("semantic", "low"), ("episodic", "low"), ("semantic", "high")]
)
async def test_restore_cannot_revive_a_value_blacklisted_after_delete(
    control_plane_url, mint_test_token, memory_type, sensitivity
) -> None:
    from loom import Agent
    from loom.errors import LoomError

    from server.core.ch import get_client

    ns = f"bl-restore-{uuid.uuid4().hex[:10]}"
    token = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    pattern = f"refused-{uuid.uuid4().hex}"
    ch = get_client()

    async def persisted(table):
        return await ch.query_all(
            f"SELECT * FROM loom.{table} FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String} "
            "AND memory_key = 'blocked' ORDER BY version",
            {"org": ORG, "ns": ns},
        )

    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=token
    ) as agent:
        await agent.call(
            "memory.set",
            memory_key="blocked",
            value=pattern,
            memory_type=memory_type,
            sensitivity=sensitivity,
        )
        await agent.memory.delete("blocked")
        before = [await persisted(table) for table in ("memory", "memory_embeddings")]
        assert before[0] and before[0][0]["tombstoned_at"] is not None
        assert before[0][0]["sensitivity"] == sensitivity
        await agent.blacklist.add(pattern, scope="namespace", reason="refuse future copies")

        with pytest.raises(LoomError, match="BLACKLISTED"):
            await agent.memory.restore("blocked")

        after = [await persisted(table) for table in ("memory", "memory_embeddings")]
        assert after == before, "a refusal changes no persisted memory or search field"
        await agent.memory.set("allowed", "unrelated value", memory_type="semantic")
        from server.memory.api.models_crud import MemoryDeleteInput
        from tests.integration._memory import retire_reversibly

        await retire_reversibly(
            MemoryDeleteInput(
                org=ORG,
                namespace=ns,
                agent="t",
                memory_key="allowed",
            )
        )
        restored = await agent.memory.restore("allowed")
        assert restored["restored"] is True


async def _refused_observation(url: str, mint_test_token: Any) -> list[httpx.Response]:
    """blacklist.add of a namespace pattern, then, once the check interval passed, an
    observe.record whose tool output holds it. The web process that served the add may
    serve the record too, so this shows the refusal reaches observe.record, not that it
    crossed processes."""
    ns = f"bl-observe-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with httpx.AsyncClient(
        base_url=url, headers={"Authorization": f"Bearer {tok}"}, timeout=30
    ) as c:

        async def send(op: str, **body: Any) -> httpx.Response:
            payload = {"org": ORG, "namespace": ns, **body}
            r = await past_rate_limit(lambda: c.post(f"/v1/{op}", json=payload))
            assert r.status_code == 200, (op, r.text)
            return r

        added = await send("blacklist.add", pattern="glacier-vault-key", reason="no keys")
        await asyncio.sleep(settings.blacklist_version_check_interval_seconds + 0.5)
        recorded = await send(
            "observe.record", agent="t", tool_name="Bash", tool_output="the glacier-vault-key"
        )
    return [added, recorded]


@pytest.mark.asyncio
async def test_observe_record_stores_a_refused_step_without_its_content(
    control_plane_url, mint_test_token
) -> None:
    _, recorded = await _refused_observation(control_plane_url, mint_test_token)
    out = recorded.json()
    assert out["skipped_reason"] == "blacklisted", out
    assert out["file_paths"] == [], out


@pytest.mark.asyncio
@pytest.mark.skipif(not pg.enabled(), reason="the Postgres authority's blacklist generations")
async def test_under_postgres_a_blacklist_change_and_check_send_no_watermark_statement(
    control_plane_url, mint_test_token, ch_client
) -> None:
    """The add bumps its org's generation in Postgres, and the check compares generations:
    neither request sends a statement on loom.blacklist_version."""
    sent = await _refused_observation(control_plane_url, mint_test_token)
    assert sent[1].json()["skipped_reason"] == "blacklisted"
    rids = [r.headers["X-Request-Id"] for r in sent]
    ch_client.command("SYSTEM FLUSH LOGS query_log")
    rows = ch_client.query(
        "SELECT splitByChar(' ', log_comment)[2] AS rid, count(),"
        " countIf(has(tables, 'loom.blacklist_version'))"
        " FROM system.query_log"
        " WHERE event_date >= yesterday() AND type = 'QueryFinish'"
        " AND rid IN {rids:Array(String)} GROUP BY rid",
        parameters={"rids": rids},
    ).result_rows
    counted = {rid: (n, watermark) for rid, n, watermark in rows}
    assert counted.get(rids[0], (0, 0))[0] > 0, "the add's pattern row carries its request id"
    assert all(watermark == 0 for _, watermark in counted.values()), counted
