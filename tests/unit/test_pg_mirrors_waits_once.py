"""`pg_mirrors.waits_once`: a code op's writes record the deliveries they owe, and the op
waits for them all once, after its last step; an op that raises waits on nothing, and
ClickHouse-only opens no scope."""

from __future__ import annotations

from typing import Any

import pytest

from server.core import pg, pg_lease, pg_mirrors


@pytest.fixture
def owed(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The deliveries still owed by (org, seq), and each poll of them."""
    state: dict[str, Any] = {"owed": set(), "polls": []}

    async def fetchval(sql: str, org: str, seqs: list[int]) -> int:
        assert sql.startswith("SELECT count(*) FROM loom.mirror_deliveries WHERE org = $1")
        state["polls"].append((org, sorted(seqs)))
        return sum((org, s) in state["owed"] for s in seqs)

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetchval", fetchval)
    monkeypatch.setattr(pg_mirrors.settings, "pg_mirror_wait_s", 0.05)
    monkeypatch.setattr(pg_mirrors, "POLL_S", 0.01)
    return state


async def test_an_op_waits_once_after_its_last_step(owed: dict[str, Any]) -> None:
    steps: list[str] = []

    @pg_mirrors.waits_once
    async def op() -> str:
        await pg_mirrors.landed("acme", [1])  # the directory row, inside a claim
        steps.append("after the first write")
        await pg_mirrors.landed("acme", [2])
        await pg_mirrors.landed("beta", [7])
        steps.append("last step")
        assert owed["polls"] == []  # nothing waited inside the op
        return "answer"

    assert await op() == "answer"
    assert steps == ["after the first write", "last step"]
    assert owed["polls"] == [("acme", [1, 2]), ("beta", [7])]


async def test_an_owed_row_answers_publication_pending_after_every_step(
    owed: dict[str, Any],
) -> None:
    owed["owed"].add(("acme", 2))
    steps: list[str] = []

    @pg_mirrors.waits_once
    async def op() -> None:
        await pg_mirrors.landed("acme", [2])
        steps.append("ran")

    with pytest.raises(pg_lease.PublicationPending):
        await op()
    assert steps == ["ran"]


async def test_another_keys_delivery_does_not_hold_the_op(owed: dict[str, Any]) -> None:
    owed["owed"].add(("acme", 99))

    @pg_mirrors.waits_once
    async def op() -> None:
        await pg_mirrors.landed("acme", [3])

    await op()


async def test_an_op_that_raises_waits_on_nothing(owed: dict[str, Any]) -> None:
    owed["owed"].add(("acme", 1))

    @pg_mirrors.waits_once
    async def op() -> None:
        await pg_mirrors.landed("acme", [1])
        raise LookupError("its own error")

    with pytest.raises(LookupError):
        await op()
    assert owed["polls"] == []
    # Outside an op a write waits where it is.
    owed["owed"].clear()
    await pg_mirrors.landed("acme", [1])
    assert owed["polls"] == [("acme", [1])]


async def test_clickhouse_only_opens_no_scope(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)

    @pg_mirrors.waits_once
    async def op() -> Any:
        return pg_mirrors._owed.get()

    assert await op() is None
