"""`pg_mirrors.waits_once`: a code op's writes record the deliveries they owe, and the op
waits for them all once, after its last step; an op that raises waits on nothing, an answer
that reports work left undone is returned when the wait runs out, a task that outlives the
op waits where it writes, and ClickHouse-only opens no scope."""

from __future__ import annotations

from typing import Any

import pytest

from server.core import background, pg, pg_lease, pg_mirrors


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

    @pg_mirrors.waits_once()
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

    @pg_mirrors.waits_once()
    async def op() -> None:
        await pg_mirrors.landed("acme", [2])
        steps.append("ran")

    with pytest.raises(pg_lease.PublicationPending):
        await op()
    assert steps == ["ran"]


async def test_an_answer_that_reports_work_left_undone_is_returned_when_the_wait_runs_out(
    owed: dict[str, Any],
) -> None:
    owed["owed"].add(("acme", 2))

    @pg_mirrors.waits_once(undone=lambda answer: answer == "partly done")
    async def op(answer: str) -> str:
        await pg_mirrors.landed("acme", [2])
        return answer

    assert await op("partly done") == "partly done"
    with pytest.raises(pg_lease.PublicationPending):
        await op("done")


async def test_a_task_that_outlives_the_op_waits_where_it_writes(owed: dict[str, Any]) -> None:
    async def saga() -> None:
        await pg_mirrors.landed("acme", [5])

    @pg_mirrors.waits_once()
    async def op() -> None:
        await background.create_deferred_task(saga())
        assert owed["polls"] == [("acme", [5])]  # the saga waited itself

    await op()
    assert owed["polls"] == [("acme", [5])]  # and the op owed nothing


async def test_another_keys_delivery_does_not_hold_the_op(owed: dict[str, Any]) -> None:
    owed["owed"].add(("acme", 99))

    @pg_mirrors.waits_once()
    async def op() -> None:
        await pg_mirrors.landed("acme", [3])

    await op()


async def test_an_op_that_raises_waits_on_nothing(owed: dict[str, Any]) -> None:
    owed["owed"].add(("acme", 1))

    @pg_mirrors.waits_once()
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

    @pg_mirrors.waits_once()
    async def op() -> Any:
        return pg_mirrors._owed.get()

    assert await op() is None


def test_the_code_ops_keep_an_answer_that_reports_work_left_undone() -> None:
    from server.code.api.models_repos import (
        CodeRepoAddOutput,
        CodeRepoRemoveAllOutput,
        CodeRepoRemoveRefused,
    )
    from server.code.app import repo_admin

    add = CodeRepoAddOutput(
        org="o", namespace="n", repo="r", branch="main", join_policy="open", classification=""
    )
    assert not repo_admin._skipped_branches(add)
    add.skipped.append({"branch": "dev", "reason": "it may be partly set up"})
    assert repo_admin._skipped_branches(add)

    removal = CodeRepoRemoveAllOutput(org="o", repo="r")
    refused = CodeRepoRemoveRefused(namespace="n", branch="b", code="X", message="m")
    removal.refused.append(refused)
    assert not repo_admin._retired_not_erased(removal)
    refused.retired = True
    assert repo_admin._retired_not_erased(removal)
