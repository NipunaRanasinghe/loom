"""memory.history + memory.redact through the HTTP wire.

This file pins these ops at the SDK level so the transport + auth +
canonicalization stay covered.

Covered:
  - history returns all live versions newest-first, including
    tombstoned and redacted rows (no FINAL collapse)
  - redact on the live head is refused (refused_head=True)
  - redact on a historical row scrubs the value, sets redacted_at,
    preserves the timeline entry
  - history reflects the redact (value scrubbed, redacted_at populated)
  - a redact scrubs the shared copy of its text, unless the live head holds it again
"""

from __future__ import annotations

import json
import sys
import uuid
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
sys.path.insert(0, str(ROOT))

from tests.integration._eventually import eventually  # noqa: E402
from tests.integration._resources import unique_org  # noqa: E402

ORG = unique_org("history-redact")
_SECRET = {"note": "the vault code is 4417"}

# No flaky-rerun marker. CH Cloud's default async_insert can buffer rows for ~1s
# before they're visible to subsequent SELECTs; memory.set fires fast and
# memory.history/get read back via a separate query path. Rather than rerun the
# whole test, every read-after-write below polls via eventually() until the
# expected state (version count, then the redaction mutation) is visible.


@pytest.fixture(autouse=True)
async def _ch_connected():
    from server.core.ch import get_client
    from server.embedding import embedder as _embedder_mod

    _embedder_mod.reset()
    ch = get_client()
    await ch.connect()
    yield
    await ch.disconnect()


@pytest.mark.asyncio
async def test_history_returns_all_versions_newest_first(
    control_plane_url,
    mint_test_token,
    pause_loom_memory_merges,
) -> None:
    # Merges paused: loom.memory is RMT(version) keyed without version, so a
    # background merge can collapse the version rows this test asserts on. Once
    # collapsed they're gone — polling can't recover them — so hold them in place.
    from loom import Agent

    ns = f"history-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        await a.memory.set("k", {"v": 1}, memory_type="semantic")
        await a.memory.set("k", {"v": 2}, memory_type="semantic")
        await a.memory.set("k", {"v": 3}, memory_type="semantic")

        async def _all_three():
            r = await a.memory.history("k")
            return r if len(r) >= 3 else None

        rows = await eventually(_all_three, description="all 3 versions visible")
        assert len(rows) == 3, rows
        # Newest-first ordering
        versions = [int(r["version"]) for r in rows]
        assert versions == sorted(versions, reverse=True)
        # Values match insertion (newest first)
        values = [r["value"] for r in rows]
        assert values == [{"v": 3}, {"v": 2}, {"v": 1}]
        # Each row has a content_sha256
        assert all(r["content_sha256"] for r in rows)


@pytest.mark.asyncio
async def test_redact_refuses_live_head(
    control_plane_url,
    mint_test_token,
) -> None:
    """memory.redact MUST NOT scrub the row that memory.get returns —
    that would silently destroy live data. Caller must memory.delete
    first; the post-delete head (tombstoned) is then redactable."""
    from loom import Agent

    ns = f"redact-head-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        s = await a.memory.set("k", {"secret": "should not survive"}, memory_type="semantic")
        head_id = s["memory_id"]
        # Ensure the row is visible before redact reasons about which row is head.
        await eventually(lambda: a.memory.get("k"), description="row visible")
        result = await a.memory.redact(head_id, s["version"], reason="head test", redacted_by="t")
        assert result["redacted"] is False
        assert result["refused_head"] is True
        # Value should still be readable — redact didn't fire
        got = await a.memory.get("k")
        assert got is not None
        assert got["value"] == {"secret": "should not survive"}


@pytest.mark.xfail(
    strict=False,
    reason=(
        "redact-of-a-historical-row is best-effort: loom.memory is "
        "ReplacingMergeTree(version) keyed by identity+memory_key (version not "
        "in the sort key), so a background merge can collapse the non-head "
        "version away before the scrub, and pausing merges would block the "
        "redact mutation itself. Cannot be made deterministic without a schema "
        "change. See MemoryRedactInput. xpasses when no merge intervenes."
    ),
)
@pytest.mark.asyncio
async def test_redact_scrubs_historical_row(
    control_plane_url,
    mint_test_token,
) -> None:
    """Write three versions, redact the oldest; live head + history intact,
    redacted row shows '[REDACTED]' + redacted_at. Best-effort under RMT —
    see the xfail marker + MemoryRedactInput."""
    from loom import Agent

    ns = f"redact-historical-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        r1 = await a.memory.set("k", {"v": 1, "secret": "leak"}, memory_type="semantic")
        await a.memory.set("k", {"v": 2}, memory_type="semantic")
        r3 = await a.memory.set("k", {"v": 3}, memory_type="semantic")

        # All three versions must be visible before redacting a historical row —
        # redact is an ALTER UPDATE WHERE memory_id=… AND version=…; if r1 hasn't
        # flushed it matches nothing.
        async def _three():
            r = await a.memory.history("k")
            return r if len(r) >= 3 else None

        await eventually(_three, description="3 versions visible before redact")

        # Redact the FIRST (oldest) row. All versions share one memory_id, so the
        # version pins the specific historical row.
        result = await a.memory.redact(
            r1["memory_id"], r1["version"], reason="secret leak", redacted_by="t"
        )
        assert result["redacted"] is True
        assert result["refused_head"] is False
        assert result["redacted_at"]

        # Live head untouched
        head = await a.memory.get("k")
        assert head is not None
        assert head["value"] == {"v": 3}

        # History shows the redacted row with scrubbed value + marker. The redact
        # is a mutation, so poll until its effect is visible (FINAL view lag).
        async def _redaction_visible():
            rows = await a.memory.history("k")
            by_v = {r["version"]: r for r in rows}
            rr = by_v.get(r1["version"])
            return rows if (rr and rr["value"] == "[REDACTED]") else None

        rows = await eventually(_redaction_visible, description="redaction visible in history")
        assert len(rows) == 3
        # History rows share one memory_id, so key by version to tell them apart.
        by_v = {r["version"]: r for r in rows}
        redacted_row = by_v[r1["version"]]
        assert redacted_row["value"] == "[REDACTED]"
        assert redacted_row["redacted_at"] is not None
        assert "secret leak" in redacted_row["redaction_reason"]
        # The other two rows are unaffected
        assert by_v[r3["version"]]["value"] == {"v": 3}
        assert by_v[r3["version"]]["redacted_at"] is None


@pytest.mark.asyncio
async def test_a_restore_after_delete_and_redact_brings_back_no_redacted_text(
    control_plane_url,
    mint_test_token,
) -> None:
    """Touch, delete, then redact the value: the touch and the delete's tombstone carry
    it, so the redaction scrubs them too, and a restore answers that there is nothing to
    bring back."""
    from loom import Agent

    ns = f"redact-deleted-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        written = await a.memory.set("k", {"secret": "leak"}, memory_type="semantic")
        # A copy writer before the delete (a touch, as an entity pass or a lock would)
        # carries the text forward too.
        await a.memory.touch("k", ttl_seconds=86400)
        assert await a.memory.delete("k") is True

        async def _deleted():
            rows = await a.memory.history("k")
            return rows if len(rows) >= 2 else None

        await eventually(_deleted, description="the tombstone visible before redact")
        result = await a.memory.redact(written["memory_id"], written["version"], reason="pii")
        assert result["redacted"] is True

        async def _scrubbed():
            rows = await a.memory.history("k")
            return rows if all(r["value"] == "[REDACTED]" for r in rows) else None

        await eventually(_scrubbed, description="the version and its tombstone scrubbed")
        restored = await a.memory.restore("k")
        assert restored["restored"] is False and restored["redacted"] is True
        assert await a.memory.get("k") is None


async def _shared_value(ns: str, key: str) -> str:
    from server.core.ch import get_client

    row = await get_client().query_one(
        "SELECT value FROM loom.shared FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = {k:String}",
        params={"org": ORG, "ns": ns, "k": key},
    )
    assert row is not None, key
    return str(row["value"])


async def _promote_then_redact(
    control_plane_url: str, mint_test_token: Any, *, reverted: bool
) -> tuple[str, set[str]]:
    """Promote a secret, overwrite it (and write it again when `reverted`), redact the
    first version; the copy's value and the keys a shared search then finds."""
    from loom import Agent

    ns = f"redact-shared-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin", "writer"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        versions_written = 3 if reverted else 2

        async def shared_keys() -> set[str]:
            hits = await a.memory.search("vault code", scope="shared", top_k=5)
            return {h.memory_key for h in hits}

        async def copy_found() -> bool:
            return "k" in await shared_keys()

        async def all_versions() -> list[Any] | None:
            r = await a.memory.history("k")
            return r if len(r) >= versions_written else None

        first = await a.memory.set("k", _SECRET, memory_type="semantic")
        await a.memory.promote("k")

        await a.memory.set("k", {"note": "the code was rotated"}, memory_type="semantic")
        # The edit alone leaves the copy served.
        await eventually(copy_found, description="the shared copy is found")
        if reverted:
            await a.memory.set("k", _SECRET, memory_type="semantic")

        # The redact finds its version in history: wait until every write is there.
        await eventually(all_versions, description="the versions visible before redact")
        result = await a.memory.redact(
            first["memory_id"], first["version"], reason="leak", redacted_by="t"
        )
        assert result["redacted"] is True
        return await _shared_value(ns, "k"), await shared_keys()


@pytest.mark.asyncio
async def test_a_redact_scrubs_the_shared_copy_of_its_text(
    control_plane_url, mint_test_token
) -> None:
    """A version promoted to the shared layer and then redacted leaves it: the copy's text
    is scrubbed and a shared search no longer finds it."""
    from server.memory.domain.redaction_lineage import REDACTED_VALUE

    value, keys = await _promote_then_redact(control_plane_url, mint_test_token, reverted=False)
    assert value == REDACTED_VALUE
    assert "k" not in keys


@pytest.mark.asyncio
async def test_the_shared_copy_stays_while_the_live_head_holds_the_text(
    control_plane_url, mint_test_token
) -> None:
    """An edit reverted byte for byte holds the text again: the copy stays, as the head
    does."""
    value, keys = await _promote_then_redact(control_plane_url, mint_test_token, reverted=True)
    assert json.loads(value) == _SECRET
    assert "k" in keys


async def _suggestions_left(org: str, ns: str, ids: list[str]) -> int:
    """The stored versions of the suggestions `ids` that still hold a reason or a quote,
    each version counted: no FINAL."""
    from server.core.ch import get_client

    row = await get_client().query_one(
        "SELECT count() AS n FROM loom.memory_suggestions "
        "WHERE org = {org:String} AND namespace = {ns:String} AND id IN {ids:Array(String)} "
        "AND (reason != '' OR quote != '')",
        params={"org": org, "ns": ns, "ids": ids},
    )
    return int((row or {}).get("n") or 0)


async def _newest(org: str, ns: str, row: dict[str, Any]) -> dict[str, Any]:
    from server.memory.store import link_suggestions as store

    (got,) = [
        r
        for r in await store.by_ids(org, ns, [row["id"]])
        if r["fingerprint"].decode() == row["fingerprint"]
    ]
    return got


async def _two_versions_and_a_target(a: Any, ns: str) -> tuple[Any, Any, Any, Any]:
    """`k` written twice and `t` once: the first version's answer, `k`'s first and second
    versions as read, and `t` as read."""
    from tests.integration._suggestions import read_back

    first = await a.memory.set("k", _SECRET, memory_type="semantic")
    old = (await read_back(ORG, ns, ["k"]))["k"]
    await a.memory.set("k", {"note": "the code was rotated"}, memory_type="semantic")
    await a.memory.set("t", {"note": "the vault opens at nine"}, memory_type="semantic")

    async def written() -> Any:
        rows = await read_back(ORG, ns, ["k", "t"])
        both = len(rows) == 2 and rows["k"].content_sha256 != old.content_sha256
        return rows if both and len(await a.memory.history("k")) >= 2 else None

    rows = await eventually(written, description="both keys written")
    return first, old, rows["k"], rows["t"]


@pytest.mark.asyncio
async def test_redact_scrubs_pending_suggestions(control_plane_url, mint_test_token) -> None:
    """A redaction drops the pending suggestions bound to the redacted text at either end,
    with their reason and quote blanked, and leaves the ones bound to the current text."""
    from loom import Agent

    from server.core.datetimes import naive_utc_now_ms
    from server.memory.store import link_suggestions as store
    from tests.integration._suggestions import pending

    ns = f"redact-suggest-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        first, old, new, other = await _two_versions_and_a_target(a, ns)
        at = naive_utc_now_ms()
        quoting = [
            pending(old, other, at=at) | {"quote": "the vault code is 4417"},
            pending(other, old, at=at, relation="derived_from"),
            pending(old, at=at, kind="requirement"),
        ]
        # Another pair than the first's: a suggestion is one per pair.
        current = pending(new, other, at=at, relation="derived_from")
        await store.put_suggestions([*quoting, current])
        result = await a.memory.redact(first["memory_id"], first["version"], reason="pii")
        assert result["redacted"] is True
    for s in quoting:
        got = await _newest(ORG, ns, s)
        assert (got["state"], got["decision_code"]) == ("dropped", "redacted"), s["id"]
    assert await _suggestions_left(ORG, ns, [s["id"] for s in quoting]) == 0
    kept = await _newest(ORG, ns, current)
    assert kept["state"] == "pending" and kept["reason"] == current["reason"]


@pytest.mark.asyncio
async def test_redact_keeps_suggestions_while_the_head_holds_the_text(
    control_plane_url, mint_test_token
) -> None:
    """A touch copies the text into the live head; redacting the version it copied leaves
    that text served, so a suggestion bound to its hash stays pending with its reason."""
    from loom import Agent

    from server.core.datetimes import naive_utc_now_ms
    from server.memory.store import link_suggestions as store
    from tests.integration._suggestions import pending, read_back

    ns = f"redact-suggest-head-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        first = await a.memory.set("k", _SECRET, memory_type="semantic")
        old = (await read_back(ORG, ns, ["k"]))["k"]
        await a.memory.touch("k", ttl_seconds=86400)

        async def touched() -> Any:
            head = (await read_back(ORG, ns, ["k"]))["k"]
            return head if head.version != old.version else None

        head = await eventually(touched, description="the touch is the live head")
        assert head.content_sha256 == old.content_sha256
        s = pending(head, at=naive_utc_now_ms(), kind="requirement")
        await store.put_suggestions([s])
        result = await a.memory.redact(first["memory_id"], first["version"], reason="pii")
        assert result["redacted"] is True
    kept = await _newest(ORG, ns, s)
    assert (kept["state"], kept["reason"]) == ("pending", s["reason"])


@pytest.mark.asyncio
async def test_scrub_failure_fails_the_redaction(
    control_plane_url, mint_test_token, monkeypatch
) -> None:
    """A redaction whose suggestion purge fails raises: the text it should have removed
    may still be stored, so the redaction is not done."""
    from loom import Agent

    import server.memory.store as memory_repo
    from server.memory.app.curation import redact_version
    from server.memory.store import link_suggestions as store

    ns = f"redact-suggest-fail-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        first, *_ = await _two_versions_and_a_target(a, ns)

    async def unreachable(*_a: Any, **_k: Any) -> int:
        raise ConnectionError("ClickHouse is unreachable")

    monkeypatch.setattr(store, "purge_redacted_text", unreachable)
    target = await memory_repo.find_history_target(ORG, first["memory_id"], first["version"])
    assert target is not None
    with pytest.raises(ConnectionError):
        await redact_version(
            ORG,
            target,
            first["version"],
            memory_id=first["memory_id"],
            reason="pii",
            redacted_by="t",
            gated=False,
        )


@pytest.mark.asyncio
async def test_redact_deletes_every_version_holding_text() -> None:
    """The suggestion scrub a redaction runs removes every stored version that holds the
    text: a pending suggestion's earlier version a refresh replaced, an accepted
    suggestion's pending version, and the versions of a suggestion first seen in an older
    partition. FINAL then serves each one's blank newest version."""
    from datetime import timedelta

    from server.core.datetimes import naive_utc_now_ms
    from server.memory.app import link_suggestions
    from server.memory.store import link_suggestions as store
    from server.memory.store.rows import MemoryRow
    from tests.integration._suggestions import pending

    ns = f"redact-suggest-versions-{uuid.uuid4().hex[:6]}"
    now = naive_utc_now_ms()

    def row(key: str, sha: str) -> MemoryRow:
        return MemoryRow(
            memory_id=str(uuid.uuid4()),
            org=ORG,
            namespace=ns,
            agent="t",
            user_id="-",
            session_id="-",
            memory_key=key,
            memory_type="semantic",
            value="text",
            confidence=1.0,
            version=1,
            pinned=False,
            created_at=now,
            expires_at=None,
            content_sha256=sha,
        )

    redacted, target = row("k", "a" * 64), row("t", "b" * 64)
    refreshed = pending(redacted, target, at=now - timedelta(minutes=2))
    accepted = pending(target, redacted, at=now - timedelta(minutes=2), relation="derived_from")
    older = pending(redacted, at=now - timedelta(minutes=2), kind="requirement") | {
        # An older month's partition, which a merge never joins with this month's.
        "first_seen_at": now - timedelta(days=40),
    }
    await store.put_suggestions([refreshed, accepted, older])
    await store.put_suggestions(
        [
            store.suggestion_version(refreshed, state="pending", now=now, reason="reworded"),
            store.suggestion_version(accepted, state="accepted", now=now),
            store.suggestion_version(older, state="pending", now=now, reason="again"),
        ]
    )
    ids = [refreshed["id"], accepted["id"], older["id"]]
    assert await _suggestions_left(ORG, ns, ids) == 5
    dropped = await link_suggestions.scrub_redacted(ORG, ns, "k", "a" * 64)
    assert dropped == 2
    assert await _suggestions_left(ORG, ns, ids) == 0
    states = {s["id"]: (await _newest(ORG, ns, s))["state"] for s in (refreshed, accepted, older)}
    assert states == {
        refreshed["id"]: "dropped",
        accepted["id"]: "accepted",
        older["id"]: "dropped",
    }


@pytest.mark.asyncio
async def test_redact_retry_purges_without_a_pending_row() -> None:
    """A retried redaction finds no pending suggestion, since the first run dropped them,
    and still deletes an older version that holds the text."""
    from datetime import timedelta

    from server.core.datetimes import naive_utc_now_ms
    from server.memory.app import link_suggestions
    from server.memory.store import link_suggestions as store
    from server.memory.store.rows import MemoryRow
    from tests.integration._suggestions import pending

    ns = f"redact-suggest-retry-{uuid.uuid4().hex[:6]}"
    now = naive_utc_now_ms()
    redacted = MemoryRow(
        memory_id=str(uuid.uuid4()),
        org=ORG,
        namespace=ns,
        agent="t",
        user_id="-",
        session_id="-",
        memory_key="k",
        memory_type="semantic",
        value="text",
        confidence=1.0,
        version=1,
        pinned=False,
        created_at=now,
        expires_at=None,
        content_sha256="c" * 64,
    )
    s = pending(redacted, at=now - timedelta(minutes=1), kind="requirement")
    await store.put_suggestions([s])
    await store.put_suggestions(
        [store.suggestion_version(s, state="dropped", now=now, decision_code="redacted")]
    )
    assert await _suggestions_left(ORG, ns, [s["id"]]) == 1
    assert await link_suggestions.scrub_redacted(ORG, ns, "k", "c" * 64) == 0
    assert await _suggestions_left(ORG, ns, [s["id"]]) == 0
