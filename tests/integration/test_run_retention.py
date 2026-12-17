"""`run.complete`'s retention on a live server and ClickHouse: the answer counts the
memory rows it revised, and the same change is on their embeddings rows, which
`memory.search` ranks and filters on.

Needs LOOM_BASE_URL and LOOM_CH_HOST (tests/integration/conftest.py); skips without them.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any

import httpx
import pytest
import pytest_asyncio

from tests.integration._eventually import eventually
from tests.integration._resources import unique_org

KEYS = ("run/merge-pool", "run/part-count")


async def _ok(c: httpx.AsyncClient, op: str, body: dict[str, Any]) -> dict[str, Any]:
    r = await c.post(f"/v1/{op}", json=body)
    assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
    out: dict[str, Any] = r.json()
    return out


def _stored(ch_client: Any, table: str, column: str, org: str) -> dict[str, set[Any]]:
    """Each live key's values of `column` in `table`, as a FINAL read sees them."""
    rows = ch_client.query(
        f"SELECT memory_key, {column} FROM loom.{table} FINAL "
        "WHERE org = {org:String} AND tombstoned_at IS NULL",
        parameters={"org": org},
    ).result_rows
    out: dict[str, set[Any]] = {}
    for key, value in rows:
        out.setdefault(str(key), set()).add(value)
    return out


@pytest_asyncio.fixture
async def writer(
    control_plane_url: str, mint_test_token: Any
) -> AsyncIterator[tuple[httpx.AsyncClient, dict[str, str]]]:
    """A client holding a fresh org's writer token, and the identity it writes under."""
    org = unique_org("run-retain")
    headers = {"Authorization": f"Bearer {mint_test_token(org=org)}"}
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60, headers=headers) as c:
        yield c, {"org": org, "namespace": "ns", "agent": "worker"}


async def _close_a_run_of_two_memories(
    c: httpx.AsyncClient, ch_client: Any, ident: dict[str, str], *, retain: str, column: str
) -> tuple[dict[str, set[Any]], dict[str, Any]]:
    """A run writes KEYS and is completed with `retain`: `column` on the keys'
    embeddings rows before the close, and the close's answer."""
    run_id = (await _ok(c, "run.begin", {**ident, "goal": "tune the merge pool"}))["run_id"]
    for key in KEYS:
        await _ok(
            c,
            "memory.set",
            {**ident, "run_id": run_id, "memory_key": key, "value": f"the run noted {key}"},
        )

    async def embedded() -> dict[str, set[Any]] | None:
        rows = _stored(ch_client, "memory_embeddings", column, ident["org"])
        return rows if set(rows) == set(KEYS) else None

    # The mirror copies a key's live embeddings rows, so they are there before the close.
    before = await eventually(embedded, description="both keys' embeddings rows")
    done = await _ok(
        c, "run.complete", {**ident, "run_id": run_id, "status": "completed", "retain": retain}
    )
    return before, done


@pytest.mark.asyncio
async def test_demote_counts_the_rows_and_lowers_the_confidence_search_reads(
    writer: tuple[httpx.AsyncClient, dict[str, str]], ch_client: Any
) -> None:
    """Fails when the embeddings mirror does not run (the embeddings rows keep the
    confidence the run wrote), when the answer reports fewer rows than were revised, or
    when a close after it that names no mode, as a coding plugin's session end sends,
    demotes the rows again."""
    c, ident = writer
    before, done = await _close_a_run_of_two_memories(
        c, ch_client, ident, retain="demote", column="confidence"
    )
    assert before == {key: {1.0} for key in KEYS}
    assert (done["retain"], done["retained"], done["demoted"], done["expiring"]) == (
        "demote",
        0,
        2,
        0,
    )
    memory = _stored(ch_client, "memory", "confidence", ident["org"])
    assert set(memory) == set(KEYS)
    for key, values in memory.items():
        (confidence,) = values
        assert 0.0 < confidence < 1.0, key
    assert _stored(ch_client, "memory_embeddings", "confidence", ident["org"]) == memory

    again = await _ok(c, "run.complete", {**ident, "run_id": done["run_id"], "status": "completed"})
    assert (again["already_closed"], again["retain"], again["demoted"]) == (True, "demote", 0)
    assert _stored(ch_client, "memory", "confidence", ident["org"]) == memory


@pytest.mark.asyncio
async def test_expire_counts_the_rows_and_sets_the_expiry_search_reads(
    writer: tuple[httpx.AsyncClient, dict[str, str]], ch_client: Any
) -> None:
    """Fails when the embeddings mirror does not run (the embeddings rows keep no
    expiry, so search serves them past it) or when the answer reports fewer rows than
    were revised."""
    c, ident = writer
    before, done = await _close_a_run_of_two_memories(
        c, ch_client, ident, retain="expire", column="expires_at"
    )
    assert before == {key: {None} for key in KEYS}
    assert (done["retain"], done["retained"], done["demoted"], done["expiring"]) == (
        "expire",
        0,
        0,
        2,
    )
    memory = _stored(ch_client, "memory", "expires_at", ident["org"])
    assert set(memory) == set(KEYS)
    for key, values in memory.items():
        (expires_at,) = values
        assert isinstance(expires_at, datetime), key
    assert _stored(ch_client, "memory_embeddings", "expires_at", ident["org"]) == memory
