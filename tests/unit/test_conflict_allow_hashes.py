"""An allowed pair of memories exempts a write only while both rows hold the text the
pair was allowed for.

`conflicts.resolve` with `allow` records, for each pair it allowlists, the hash of each
side's value as the write check hashes it; the check exempts a candidate only when the
written value and the candidate's value are the two recorded texts. A pair recorded
without hashes is an exception by key and exempts any text.

The store's statements run against a fake client that answers by table: the allowlist
keeps one live row per key pair, as the table does.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import pytest

from server.auth.context import set_current_auth
from server.auth.jwt import AuthInfo
from server.core import ch as core_ch
from server.core import pg
from server.core.errors import ValidationError
from server.core.hashing import sha256_value_json
from server.memory.api.models_conflicts import ConflictsAllowlistListInput, ConflictsResolveInput
from server.memory.app import conflicts as cf
from server.memory.app import conflicts_ops as h
from server.memory.app.definition_disputes import head_claim
from server.memory.domain import conflicts as conflict_rules
from server.memory.domain.conflicts import pair_exempts
from server.memory.domain.definition_disputes import (
    PairException,
    dispute_candidates,
    dispute_state,
    holds,
)
from server.memory.domain.fact_scope import EVERYWHERE_KEY
from server.memory.store import MemoryRow, pg_conflict_allowlist, pg_memory
from server.memory.store import conflicts as repo
from server.memory.store.rows import stored_value_text
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl

NOW = datetime(2026, 10, 1)
A, B = "plan/deploy-day", "plan/release-day"
MONDAY, FRIDAY = "The deploy day is Monday.", "The deploy day is Friday."


def _sha(value: Any) -> str:
    """The hash of a value as a write stores and checks it."""
    return sha256_value_json(json.dumps(value))


def _id(n: int) -> str:
    return f"{n:08d}-1111-1111-1111-111111111111"


@dataclass
class _World:
    """A namespace's live heads by memory id and its allowlist: one live row per pair."""

    heads: dict[str, MemoryRow] = field(default_factory=dict)
    pairs: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    statements: list[str] = field(default_factory=list)
    # The texts the write check hashed.
    hashed: list[str] = field(default_factory=list)
    probe_fails: bool = False
    # The rows loom.memory serves when they trail the heads; None while they match.
    projected: dict[str, MemoryRow] | None = None
    # Whether each probe of a recorded pair's texts ran as a sequential read.
    probes_sequential: list[bool] = field(default_factory=list)
    insert_fails: bool = False

    def put(self, n: int, key: str, value: Any, *, peer: int = 0, **over: Any) -> str:
        """A live row; `peer` flags it as conflicted against that row."""
        base: dict[str, Any] = {
            "memory_id": _id(n),
            "org": "o",
            "namespace": "n",
            "agent": "a",
            "user_id": "-",
            "session_id": "-",
            "memory_key": key,
            "memory_type": "semantic",
            "value": value,
            "content_sha256": _sha(value),
            "confidence": 1.0,
            "version": 1,
            "pinned": False,
            "created_at": datetime(2026, 9, 12, tzinfo=UTC),
            "expires_at": None,
            "status": "conflicted" if peer else "active",
            "conflict_with": [_id(peer)] if peer else [],
        }
        self.heads[_id(n)] = MemoryRow(**{**base, **over})
        return _id(n)

    def flag(self, n: int, peer: int) -> None:
        for own, other in ((n, peer), (peer, n)):
            self.heads[_id(own)] = self.heads[_id(own)].model_copy(
                update={"status": "conflicted", "conflict_with": [_id(other)]}
            )

    def edit(self, n: int, value: Any) -> None:
        head = self.heads[_id(n)]
        self.heads[_id(n)] = head.model_copy(
            update={"value": value, "content_sha256": _sha(value), "version": head.version + 1}
        )

    def hashes(self, a: str = A, b: str = B) -> tuple[str, str]:
        row = self.pairs[(a, b)]
        return row["content_sha256_a"], row["content_sha256_b"]

    def candidates(self, written_key: str) -> list[dict[str, Any]]:
        """The close rows a write under `written_key` is judged against."""
        return [
            {
                "memory_id": head.memory_id,
                "memory_key": head.memory_key,
                "value": stored_value_text(head),
                "pinned": False,
                "agent": head.agent,
                "user_id": head.user_id,
                "session_id": head.session_id,
                "run_id": "-",
                "valid_at": None,
                "dist": 0.05,
                "scope_tags": [],
            }
            for head in self.heads.values()
            if head.memory_key != written_key and head.status in ("active", "conflicted")
        ]

    # ---- the client the store's statements run against

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        self.statements.append(sql)
        live = [dict(r) for r in self.pairs.values()]
        if "loom.conflict_allowlist" not in sql:
            return self.candidates(params["self_key"])
        if "AS bound" in sql:
            for r in live:
                r["bound"] = int(bool(r.pop("content_sha256_a") or r.pop("content_sha256_b")))
            return live
        if "{pairs:Array(Tuple(String, String))}" in sql:
            wanted = {tuple(p) for p in params["pairs"]}
            return [r for r in live if (r["memory_key_a"], r["memory_key_b"]) in wanted]
        return [r for r in live if params["k"] in (r["memory_key_a"], r["memory_key_b"])]

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> dict[str, Any] | None:
        self.statements.append(sql)
        if "GROUP BY agent, user_id, session_id" not in sql:
            return None
        self.probes_sequential.append(core_ch.sequential_reads_active())
        if self.probe_fails:
            raise ConnectionError("the probe did not answer")
        rows = self.heads if self.projected is None else self.projected
        texts = (params["a"], params["sha_a"], params["b"], params["sha_b"])
        return {"1": 1} if self.holds(rows, *texts) else None

    def holds(
        self, rows: dict[str, MemoryRow], key_a: str, sha_a: str, key_b: str, sha_b: str
    ) -> bool:
        """Whether one writer's rows hold both texts, as the probe asks."""
        held: dict[tuple[str, str, str], set[str]] = {}
        for head in rows.values():
            for side, key, sha in (("a", key_a, sha_a), ("b", key_b, sha_b)):
                if (head.memory_key, head.content_sha256) == (key, sha):
                    held.setdefault((head.agent, head.user_id, head.session_id), set()).add(side)
        return any(len(sides) == 2 for sides in held.values())

    async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        assert table == "loom.conflict_allowlist"
        if self.insert_fails:
            raise ConnectionError("the pair insert failed")
        assert len({tuple(sorted(r)) for r in rows}) == 1, "every row names the same columns"
        for r in rows:
            self.pairs[(r["memory_key_a"], r["memory_key_b"])] = dict(r)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    w = _World()

    async def get_by_id(memory_id: str, *, namespace: str | None = None, **_: Any) -> Any:
        return w.heads.get(memory_id)

    async def settle(org: str, *, activate: list[str], **_: Any) -> list[dict[str, Any]]:
        for memory_id in activate:
            w.heads[memory_id] = w.heads[memory_id].model_copy(update={"status": "active"})
        return []

    async def count(*_: Any, **__: Any) -> tuple[int, int]:
        return 0, 0

    async def announce(events: Any) -> None:
        return None

    async def threshold(*_: Any, **__: Any) -> float:
        return 0.85

    async def policy(*_: Any, **__: Any) -> str:
        return "auto_reinforce"

    def hashing(text: str) -> str:
        w.hashed.append(text)
        return sha256_value_json(text)

    monkeypatch.setattr(cf, "sha256_value_json", hashing)
    monkeypatch.setattr("server.memory.store.get_by_id", get_by_id)
    monkeypatch.setattr(repo, "settle", settle)
    monkeypatch.setattr(repo, "count_review", count)
    monkeypatch.setattr(repo, "_default_client", lambda: w)
    monkeypatch.setattr(h.webhooks, "announce", announce)
    monkeypatch.setattr(cf, "get_client", lambda: w)
    monkeypatch.setattr(cf, "_resolve_threshold", threshold)
    monkeypatch.setattr(cf, "_resolve_duplicate_threshold", threshold)
    monkeypatch.setattr(cf, "namespace_conflict_policy", policy)
    h.reset_conflicts_count_cache()
    return w


async def _allow(memory_id: str, **more: Any) -> Any:
    return await h.handle_conflicts_resolve(
        ConflictsResolveInput(
            org="o", namespace="n", memory_id=memory_id, decision="allow", reason="both", **more
        )
    )


async def _write(world: _World, key: str, value: Any, *, path: str = "memory.set") -> str:
    """The verdict of the write-time check for `value` under `key`, called as `path`
    calls it: `memory.set` lets the check read the peers and the pairs, `memory.update_by_id`
    passes the pairs it prefetched, and `memory.bulk_set` passes the peers its batch read."""
    how: dict[str, Any] = {}
    if path == "memory.update_by_id":
        pairs = await cf._allowlisted_keys("o", "n", key)
        how = conflict_rules.WriteConfig(0.85, 0.97, "auto_reinforce", pairs).check_kwargs()
    elif path == "memory.bulk_set":
        how = {"candidate_rows": world.candidates(key), "resolved_policy": "auto_reinforce"}
    result = await cf.check_on_commit(
        write_scope=EVERYWHERE_KEY,
        org="o",
        namespace="n",
        agent="a",
        memory_type="semantic",
        memory_key=key,
        new_value=json.dumps(value),
        new_embedding=[0.1, 0.2, 0.3],
        new_user_id="-",
        **how,
    )
    return result.verdict


def _conflicting_pair(world: _World) -> str:
    """`B` flagged against `A`; the id of `B`, the allow's target."""
    world.put(1, A, MONDAY, peer=2)
    return world.put(2, B, FRIDAY, peer=1)


# ---- at an allow


async def test_an_allow_from_a_marked_row_records_both_hashes(world: _World) -> None:
    """Fails when the pair is written without its hashes, or with them in the order the
    call names the rows rather than key order."""
    target = _conflicting_pair(world)
    out = await _allow(target, approved_sha256="a" * 64)
    assert out.resolved is True and out.ignored_args == ["approved_sha256"]
    assert list(world.pairs) == [(A, B)]
    assert world.hashes() == (_sha(MONDAY), _sha(FRIDAY))


@pytest.mark.parametrize(
    ("value", "stored"),
    [
        ({"day": "Monday", "by": "ops"}, '{"day": "Monday", "by": "ops"}'),
        ({"day": "Monday", "by": "ops"}, '{"by":"ops","day":"Monday"}'),  # another key order
        ("Monday", '"Monday"'),  # a JSON string value
        (["Monday", 2], '["Monday", 2]'),
    ],
)
async def test_the_hash_an_allow_writes_is_the_hash_the_check_computes_for_that_row(
    world: _World, value: Any, stored: str
) -> None:
    """Fails when the allow and the check hash one row's value differently: the pair
    would exempt nothing."""
    world.put(1, A, value, peer=2, value_text=stored, content_sha256="")
    target = world.put(2, B, FRIDAY, peer=1)
    await _allow(target)
    assert world.hashes()[0] == sha256_value_json(stored) == _sha(value)
    assert await _write(world, B, FRIDAY) == "clear"


@pytest.mark.parametrize("who", ["an administrator", "the owning agent"])
async def test_a_marked_allow_under_definition_keys_records_no_hash(
    world: _World, who: str
) -> None:
    """Rows of another identity under two `definition/` keys that hold two claims'
    values. Fails when a hash is written: the pair would read as the decision that the
    namespace's two definitions both apply, and their dispute would stop reading
    `suspected`."""
    thirty = {"term": "Active user", "body": "Signed in during the last 30 days."}
    ninety = {"term": "Active user", "body": "Signed in during the last 90 days."}
    keys = ("definition/active-user", "definition/active-user-finance")
    theirs = {"agent": "bot", "user_id": "u1", "memory_type": "definition"}
    world.put(1, keys[0], thirty, peer=2, **theirs)
    target = world.put(2, keys[1], ninety, peer=1, **theirs)
    roles = (("n", "admin"),) if who == "an administrator" else (("n", "writer"),)
    set_current_auth(
        AuthInfo(
            subject="sa:bot",
            org="o",
            namespaces=["n"],
            roles=(),
            is_service_account=True,
            ns_roles=roles,
        )
    )
    try:
        assert (await _allow(target)).resolved is True
    finally:
        set_current_auth(None)
    assert world.hashes(*keys) == ("", "")
    assert not any("IN {pairs:Array" in sql for sql in world.statements), "the pair is not read"

    claims = [head_claim(head, NOW) for head in world.heads.values()]
    by_key = {c.memory_key: c for c in claims if c is not None}
    row = world.pairs[keys]
    recorded = PairException(
        memory_key_a=row["memory_key_a"],
        memory_key_b=row["memory_key_b"],
        content_sha256_a=row["content_sha256_a"],
        content_sha256_b=row["content_sha256_b"],
        allowed_at=NOW,
        allowed_by="process:sa:bot",
        reason="both",
    )
    assert not holds(recorded, by_key)
    (dispute,) = dispute_candidates(by_key.values())
    assert dispute_state(dispute.claims, checks=10)[0] == "suspected"


async def test_a_pair_with_a_high_row_records_no_hash(world: _World) -> None:
    """Fails when the digest of a value labelled `high` is kept."""
    world.put(1, A, MONDAY, peer=2, sensitivity="high")
    target = world.put(2, B, FRIDAY, peer=1)
    await _allow(target)
    assert world.hashes() == ("", "")
    assert not any("IN {pairs:Array" in sql for sql in world.statements), "the pair is not read"


async def test_two_users_pairs_under_the_same_keys_both_stay_exempt(world: _World) -> None:
    """Fails when the second user's allow rebinds the pair to its own texts: the first
    user's next write would be flagged again."""
    world.put(1, A, MONDAY, peer=2, user_id="u1")
    first = world.put(2, B, FRIDAY, peer=1, user_id="u1")
    await _allow(first)
    assert world.hashes() == (_sha(MONDAY), _sha(FRIDAY))

    world.put(3, A, "The deploy day is Tuesday.", peer=4, user_id="u2")
    second = world.put(4, B, "The deploy day is Sunday.", peer=3, user_id="u2")
    await _allow(second)
    assert world.hashes() == ("", ""), "the second pair of texts makes it an exception by key"
    assert await _write(world, A, MONDAY) == "clear"
    assert await _write(world, A, "The deploy day is Tuesday.") == "clear"


async def test_a_second_allow_after_an_edit_rebinds_to_the_new_texts(world: _World) -> None:
    """Fails when the pair keeps the hashes of text no row holds any more, or becomes an
    exception by key though no writer still holds the recorded texts."""
    target = _conflicting_pair(world)
    await _allow(target)
    world.edit(1, "The deploy day is Tuesday.")
    assert await _write(world, B, FRIDAY) == "conflict"
    world.flag(2, 1)
    await _allow(target)
    assert world.hashes() == (_sha("The deploy day is Tuesday."), _sha(FRIDAY))
    assert await _write(world, B, FRIDAY) == "clear"


async def test_the_probe_of_a_recorded_pair_reads_sequentially(world: _World) -> None:
    """Fails when the probe may be answered by a replica that has not applied the edit:
    the row it still holds reads as a writer holding the recorded texts, and the pair
    becomes an exception by key."""
    target = _conflicting_pair(world)
    await _allow(target)
    world.edit(1, "The deploy day is Tuesday.")
    world.flag(2, 1)
    await _allow(target)
    assert world.probes_sequential == [True]


async def test_under_postgres_the_probe_reads_the_heads_not_loom_memory(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the probe reads loom.memory under Postgres: a projection that has not
    applied the edit still holds the recorded text, and the pair becomes an exception by
    key though no head holds that text any more."""
    target = _conflicting_pair(world)
    await _allow(target)
    world.projected = dict(world.heads)
    world.edit(1, "The deploy day is Tuesday.")
    world.flag(2, 1)
    asked: list[tuple[str, ...]] = []

    async def from_heads(*args: str) -> bool:
        asked.append(args)
        return world.holds(world.heads, *args[2:])

    # Under Postgres the allowlist is Postgres's too: the world's pairs stand for it.
    async def pairs_of(org: str, ns: str, pairs: Any) -> list[dict[str, Any]]:
        return [dict(world.pairs[p]) for p in pairs if p in world.pairs]

    async def upsert(rows: list[dict[str, Any]]) -> None:
        world.pairs.update({(r["memory_key_a"], r["memory_key_b"]): dict(r) for r in rows})

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "pair_still_held", from_heads)
    monkeypatch.setattr(pg_conflict_allowlist, "pairs_of", pairs_of)
    monkeypatch.setattr(pg_conflict_allowlist, "upsert", upsert)
    await _allow(target)
    assert world.hashes() == (_sha("The deploy day is Tuesday."), _sha(FRIDAY))
    assert asked == [("o", "n", A, _sha(MONDAY), B, _sha(FRIDAY))]
    assert not any("loom.memory FINAL" in sql for sql in world.statements)


async def test_under_postgres_an_allow_of_keys_too_long_to_index_settles_nothing(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the allow settles before its pair is refused: the conflict is settled,
    the answer is a 422 that says nothing was written, and the next write flags the pair
    again. ClickHouse holds such a pair, and allows it."""
    long_a, long_b = "plan/" + "a" * 1300, "plan/" + "b" * 1300
    world.put(1, long_a, MONDAY, peer=2)
    target = world.put(2, long_b, FRIDAY, peer=1)
    settled: list[str] = []

    async def settle(org: str, **_: Any) -> list[dict[str, Any]]:
        settled.append(org)
        return []

    monkeypatch.setattr(repo, "settle", settle)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    with pytest.raises(ValidationError, match="longer than the allowlist can index"):
        await _allow(target)
    assert settled == [] and world.pairs == {}
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert (await _allow(target)).resolved
    assert settled == ["o"] and set(world.pairs) == {(long_a, long_b)}


async def test_an_allow_of_the_same_two_texts_keeps_the_pair_bound(world: _World) -> None:
    target = _conflicting_pair(world)
    await _allow(target)
    world.flag(2, 1)
    await _allow(target)
    assert world.hashes() == (_sha(MONDAY), _sha(FRIDAY))
    assert not any("GROUP BY agent" in sql for sql in world.statements), "no probe is needed"


async def test_a_failed_probe_writes_no_hash(world: _World) -> None:
    """Fails when a pair is rebound though the server could not prove that no writer
    still holds the texts it was allowed for, or when the probe's failure fails the call."""
    target = _conflicting_pair(world)
    await _allow(target)
    world.edit(1, "The deploy day is Tuesday.")
    world.flag(2, 1)
    world.probe_fails = True
    assert (await _allow(target)).resolved is True
    assert world.hashes() == ("", "")


async def test_a_pair_allowed_by_key_stays_by_key(world: _World) -> None:
    """Fails when an allow binds a pair an administrator kept for any text."""
    target = _conflicting_pair(world)
    world.pairs[(A, B)] = _pair_row("", "")
    await _allow(target)
    assert world.hashes() == ("", "")


async def test_two_peers_under_one_key_with_different_text_make_one_pair_by_key(
    world: _World,
) -> None:
    """One row serves every identity's rows under its two keys: two texts under one key
    cannot both be the recorded one."""
    world.put(1, A, MONDAY, peer=3, user_id="u1")
    world.put(2, A, "The deploy day is Tuesday.", peer=3, user_id="u2")
    target = world.put(3, B, FRIDAY, conflict_with=[_id(1), _id(2)], status="conflicted")
    await _allow(target)
    assert list(world.pairs) == [(A, B)] and world.hashes() == ("", "")


async def test_an_allow_leaves_out_a_superseded_peer_and_binds_the_live_one(
    world: _World,
) -> None:
    """A value a later row replaced holds no claim: the pair binds the live text alone.
    Fails when the superseded text makes the pair one by key."""
    world.put(1, A, MONDAY, status="superseded")
    world.put(2, A, "The deploy day is Tuesday.")
    target = world.put(3, B, FRIDAY, conflict_with=[_id(1), _id(2)], status="conflicted")
    await _allow(target)
    assert list(world.pairs) == [(A, B)]
    assert world.hashes() == (_sha("The deploy day is Tuesday."), _sha(FRIDAY))


async def test_a_failed_pair_insert_after_an_accepted_settle_fails_the_call_and_a_repeat_leaves_one_pair_or_none(
    world: _World,
) -> None:
    target = _conflicting_pair(world)
    world.insert_fails = True
    with pytest.raises(ConnectionError):
        await _allow(target)
    assert world.pairs == {}
    assert {head.status for head in world.heads.values()} == {"active"}
    world.insert_fails = False
    assert (await _allow(target)).resolved is False, "both rows are active: nothing to decide"
    assert world.pairs == {}
    # The next write that conflicts flags the rows again, and its allow records the pair.
    assert await _write(world, B, FRIDAY) == "conflict"
    world.flag(2, 1)
    await _allow(target)
    assert list(world.pairs) == [(A, B)] and world.hashes() == (_sha(MONDAY), _sha(FRIDAY))


# ---- at a write


def _pair_row(sha_a: str, sha_b: str) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "n",
        "memory_key_a": A,
        "memory_key_b": B,
        "allowed_at": NOW,
        "allowed_by": "human:admin",
        "reason": "both",
        "tombstoned_at": None,
        "content_sha256_a": sha_a,
        "content_sha256_b": sha_b,
    }


def test_a_pair_exempts_the_two_texts_it_holds_or_any_text_when_it_holds_none() -> None:
    assert pair_exempts(("", ""), "x", "y")
    assert pair_exempts(("x", "y"), "x", "y")
    assert not pair_exempts(("x", "y"), "y", "x")
    assert not pair_exempts(("x", "y"), "x", "z")
    assert not pair_exempts(("x", ""), "x", "y"), "a pair with one hash exempts nothing"
    assert not pair_exempts(("x", ""), "x", "")


@pytest.mark.parametrize("path", ["memory.set", "memory.update_by_id", "memory.bulk_set"])
async def test_a_restatement_of_the_allowed_text_stays_exempt(world: _World, path: str) -> None:
    """Fails when a write of the same canonical JSON value is flagged again."""
    target = _conflicting_pair(world)
    await _allow(target)
    assert await _write(world, B, FRIDAY, path=path) == "clear"
    assert await _write(world, A, MONDAY, path=path) == "clear"


@pytest.mark.parametrize("path", ["memory.set", "memory.update_by_id", "memory.bulk_set"])
async def test_an_edit_of_either_side_is_judged_again(world: _World, path: str) -> None:
    """Fails when the pair still exempts a text it was not allowed for."""
    target = _conflicting_pair(world)
    assert await _write(world, B, FRIDAY, path=path) == "conflict", "no pair, no exemption"
    await _allow(target)
    # the written side is edited
    assert await _write(world, B, "The deploy day is Sunday.", path=path) == "conflict"
    assert await _write(world, A, "The deploy day is Tuesday.", path=path) == "conflict"
    # the other side was edited: a restatement of the written side is judged against it
    world.edit(1, "The deploy day is Tuesday.")
    assert await _write(world, B, FRIDAY, path=path) == "conflict"


async def test_a_peer_with_no_stored_hash_is_judged_by_its_value(world: _World) -> None:
    """Fails when the check reads a candidate's stored hash column: a row stored
    without one would never match the text it was allowed for."""
    world.put(1, A, MONDAY, content_sha256="")
    world.put(2, B, FRIDAY)
    world.pairs[(A, B)] = _pair_row(_sha(MONDAY), _sha(FRIDAY))
    assert await _write(world, B, FRIDAY) == "clear"
    world.edit(1, "The deploy day is Tuesday.")
    assert await _write(world, B, FRIDAY) == "conflict"


async def test_another_identitys_row_under_an_allowed_key_is_exempt_only_at_the_recorded_text(
    world: _World,
) -> None:
    target = _conflicting_pair(world)
    await _allow(target)
    world.put(3, A, "The deploy day is Tuesday.", agent="other")
    assert await _write(world, B, FRIDAY) == "conflict"
    world.put(3, A, MONDAY, agent="other")
    assert await _write(world, B, FRIDAY) == "clear"


async def test_a_pair_without_hashes_keeps_exempting_and_lists_as_not_bound(world: _World) -> None:
    """Fails when a pair recorded before hashes were kept stops exempting: every
    exception an administrator granted would be flagged again at its next write."""
    world.put(1, A, MONDAY)
    world.put(2, B, FRIDAY)
    world.pairs[(A, B)] = _pair_row("", "")
    assert await _write(world, B, "Any other text about the deploy day.") == "clear"
    assert await _write(world, A, "And any text under the other key.") == "clear"
    assert not world.hashed, "a pair that holds no hash costs no hash of the written value"
    out = await h.handle_conflicts_allowlist_list(
        ConflictsAllowlistListInput(org="o", namespace="n")
    )
    assert [r.bound for r in out.rows] == [False]


# ---- the list


async def test_the_list_serves_bound_and_no_hash(world: _World) -> None:
    target = _conflicting_pair(world)
    await _allow(target)
    out = await h.handle_conflicts_allowlist_list(
        ConflictsAllowlistListInput(org="o", namespace="n")
    )
    (row,) = out.rows
    assert (row.memory_key_a, row.memory_key_b, row.bound) == (A, B, True)
    served = out.model_dump_json()
    assert _sha(MONDAY) not in served and _sha(FRIDAY) not in served and "sha256" not in served


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
async def test_a_pair_written_without_the_hash_columns_lists_as_not_bound() -> None:
    """The insert a build one release behind makes names no hash column: the pair reads
    as an exception by key, on the list, at a write and at an allow."""
    old = (
        "INSERT INTO loom.conflict_allowlist "
        "(org, namespace, memory_key_a, memory_key_b, allowed_at, allowed_by, reason) VALUES "
        f"('o', 'n', '{A}', '{B}', '2026-10-01 00:00:00', 'human:admin', 'both')"
    )
    bound = old.replace("reason)", "reason, content_sha256_a, content_sha256_b)").replace(
        f"'{A}', '{B}'", "'plan/x', 'plan/y'"
    )
    bound = bound.replace("'both')", f"'both', '{_sha(MONDAY)}', '{_sha(FRIDAY)}')")
    ch = LocalCH(ddl("conflict_allowlist"), old, bound)
    listed = await repo.allowlist_list("o", "n", ch=ch)
    assert {(r["memory_key_a"], bool(r["bound"])) for r in listed} == {(A, False), ("plan/x", True)}
    assert await repo.allowlisted_peers("o", "n", B, ch=ch) == {A: ("", "")}
    assert await repo.allowlisted_peers("o", "n", "plan/y", ch=ch) == {
        "plan/x": (_sha(FRIDAY), _sha(MONDAY))
    }
    pairs = await repo.allowlist_pairs("o", "n", [(A, B), ("plan/x", "plan/y"), ("p", "q")], ch=ch)
    assert pairs == {(A, B): ("", ""), ("plan/x", "plan/y"): (_sha(MONDAY), _sha(FRIDAY))}


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
async def test_the_probe_finds_one_writer_that_still_holds_both_recorded_texts() -> None:
    """Fails when the probe matches two texts held by different writers (another user,
    session or agent), a row stored without a content hash, or a row that is not live."""

    def row(key: str, sha: str, user: str, **over: str) -> str:
        cols = {
            "org": "o",
            "namespace": "n",
            "agent": "a",
            "user_id": user,
            "session_id": "-",
            "memory_key": key,
            "memory_type": "semantic",
            "value": "{}",
            "content_sha256": sha,
            "memory_id": str(uuid.uuid5(uuid.NAMESPACE_URL, key + user)),
            **over,
        }
        quoted = ", ".join("'" + v + "'" for v in cols.values())
        return f"INSERT INTO loom.memory ({', '.join(cols)}, version) VALUES ({quoted}, 1)"

    one, two = "1" * 64, "2" * 64
    split = LocalCH(ddl("memory"), row(A, one, "u1"), row(B, two, "u2"))
    assert not await repo.pair_still_held("o", "n", A, one, B, two, ch=split)
    # The user holds B only under another session or another agent.
    elsewhere = (row(B, two, "u1", session_id="s2"), row(B, two, "u1", agent="b"))
    apart = LocalCH(ddl("memory"), row(A, one, "u1"), *elsewhere)
    assert not await repo.pair_still_held("o", "n", A, one, B, two, ch=apart)
    held = LocalCH(ddl("memory"), row(A, one, "u1"), row(B, two, "u1"), row(B, one, "u2"))
    assert await repo.pair_still_held("o", "n", A, one, B, two, ch=held)
    assert not await repo.pair_still_held("o", "n", A, two, B, one, ch=held)
    unhashed = LocalCH(ddl("memory"), row(A, "", "u1"), row(B, "", "u1"))
    assert not await repo.pair_still_held("o", "n", A, one, B, two, ch=unhashed)
    retired = LocalCH(ddl("memory"), row(A, one, "u1"), row(B, two, "u1", status="superseded"))
    assert not await repo.pair_still_held("o", "n", A, one, B, two, ch=retired)
