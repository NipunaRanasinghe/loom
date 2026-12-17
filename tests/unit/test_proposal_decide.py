"""`memory.proposal_decide` decides the pending proposal whose content hash the caller
sent, on clickhouse-local against the real table: a decision without the hash of the text
that was read is not applied, a key that several pending proposals hold is decided for
the one the hash names, and each result names the row it judged."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.core.hashing import sha256_value
from server.memory.app import proposals as p
from server.memory.domain import proposal_policy as pp
from server.memory.domain import proposal_triage as triage
from server.memory.store.pg_memory import AdmissionContendedError
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl
from tests.unit.proposal_caller import decide_as_caller, own_namespace
from tests.unit.proposal_history import no_text_history
from tests.unit.single_user import NOT_LOCAL, NOT_THE_USER, from_peer, serve

needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")

_COLUMNS = (
    "org, namespace, agent, user_id, session_id, memory_id, memory_key, value, value_json, "
    "status, requires_review, actor, content_sha256, version, tombstoned_at, created_at"
)
_REVIEWER = "human:t"


def _id(n: int) -> str:
    return f"00000000-0000-0000-0000-{n:012d}"


# Every version of a row carries one `created_at`, as a write does: the table is
# partitioned by its month, and a merge replaces a version only inside one partition.
_CREATED_AT = "2001-01-01 00:00:00"


def _row(
    n: int,
    key: str,
    value: Any,
    *,
    status: str = "proposed",
    user: str = "-",
    actor: str = "process:author",
    version: int = 1,
    sha: str | None = None,
    deleted: bool = False,
) -> str:
    """One `loom.memory` row as a write stores it: the hash of the value as written
    (`sha` stores another), a string as raw text and an object in the JSON column, which
    drops a null field. `deleted` makes it the tombstone a deletion writes."""
    text = value if isinstance(value, str) else json.dumps(value)
    stored = "{}" if isinstance(value, str) else text
    review = int(status in ("proposed", "rejected"))
    return (
        f"('o', 'n', 'a', '{user}', '-', '{_id(n)}', '{key}', '{text}', '{stored}', "
        f"'{status}', {review}, '{actor}', '{sha256_value(value) if sha is None else sha}', "
        f"{version}, {'now()' if deleted else 'NULL'}, '{_CREATED_AT}')"
    )


class _Bench:
    """`proposals.decide` over a kept `loom.memory`, with what it sends beside the rows."""

    def __init__(self, path: Path) -> None:
        # An acceptance reads which suite covers its keys: none does here.
        self.ch = KeptCH(path, ddl("memory"), ddl("knowledge_suites"))
        # One entry per insert into the audit log: the subjects of its rows.
        self.audits: list[list[dict[str, Any]]] = []
        self.mirrored: list[str] = []

    async def seed(self, *rows: str) -> None:
        await self.ch.execute(f"INSERT INTO loom.memory ({_COLUMNS}) VALUES " + ", ".join(rows))

    async def decide(
        self, decision: str, hashes: dict[str, str] | None, *keys: str, **more: Any
    ) -> list[p.DecideResult]:
        return await decide_as_caller(
            "o",
            "n",
            list(keys) or list(hashes or {}),
            decision,  # type: ignore[arg-type]
            actor=_REVIEWER,
            approved_sha256=hashes,
            ch=self.ch,
            **more,
        )

    async def table(self) -> dict[tuple[str, str], tuple[str, int]]:
        """(key, memory id) → (status, version) of every live head."""
        rows = await self.ch.query_all(
            "SELECT memory_key, toString(memory_id) AS id, status, version "
            "FROM loom.memory FINAL WHERE tombstoned_at IS NULL"
        )
        return {(r["memory_key"], r["id"]): (r["status"], int(r["version"])) for r in rows}

    async def landed(self) -> dict[tuple[str, str], tuple[str, int]]:
        """Decides the `sentinel` row, so a later "nothing was written" is read after a
        write through the same path has landed; the table and the sends are the baseline."""
        await self.seed(_row(999, "sentinel", "a fact that lands"))
        [out] = await self.decide("reject", {"sentinel": sha256_value("a fact that lands")})
        table = await self.table()
        assert out.decided and table[("sentinel", _id(999))][0] == "rejected"
        assert [len(a) for a in self.audits] == [1] and self.mirrored == ["sentinel"]
        return table


@pytest.fixture
def bench(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _Bench:
    from server.auth import aliases, authz, context
    from server.memory import store as memory_repo
    from server.observability import audit

    bench = _Bench(tmp_path)

    async def admits(*_a: Any, **_k: Any) -> bool:
        return True

    async def no_alias(*_a: Any, **_k: Any) -> list[str]:
        return ["t"]

    monkeypatch.setattr(
        context, "current_auth", lambda: SimpleNamespace(subject="t", is_service_account=False)
    )
    monkeypatch.setattr(authz.CachedGate, "admits", admits)
    monkeypatch.setattr(aliases, "read_aliases", no_alias)
    own_namespace(monkeypatch, False)

    async def mirror(batch: list[dict[str, Any]], *, ch: Any = None, **_: Any) -> int:
        bench.mirrored.extend(r["memory_key"] for r in batch)
        return len(batch)

    async def announce(_changes: Any) -> None:
        return None

    class _AuditLog:
        async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
            assert table == "loom.audit_log"
            bench.audits.append(
                [{**json.loads(r["subject"]), "event": r["event_type"]} for r in rows]
            )

    monkeypatch.setattr(memory_repo, "mirror_status_to_embeddings", mirror)
    monkeypatch.setattr(p.webhooks, "announce", announce)
    monkeypatch.setattr(audit, "get_client", _AuditLog)
    return bench


def _head(n: int, text: str) -> dict[str, Any]:
    return {"memory_id": _id(n), "content_sha256": sha256_value(text)}


@pytest.mark.parametrize(
    ("pending", "sent", "bound", "want"),
    [
        # The one row whose stored hash was sent, among several.
        ([_head(1, "one"), _head(2, "two")], sha256_value("two"), True, (_id(2), "")),
        # Two rows hold the text that was read: the hash names neither.
        ([_head(1, "one"), _head(2, "one")], sha256_value("one"), True, (None, "ambiguous")),
        # A key's only row is named whatever was sent: its whole value is compared next.
        ([_head(1, "one")], sha256_value("other"), True, (_id(1), "")),
        ([_head(1, "one"), _head(2, "two")], sha256_value("other"), True, (None, "changed")),
        ([_head(1, "one")], "", True, (None, "hash_required")),
        # The owner policy reads no text: it takes a key's only row, never one of several.
        ([_head(1, "one")], "", False, (_id(1), "")),
        ([_head(1, "one"), _head(2, "two")], "", False, (None, "ambiguous")),
    ],
)
def test_the_hash_names_one_pending_row_of_a_key(
    pending: list[dict[str, Any]], sent: str, bound: bool, want: tuple[str | None, str]
) -> None:
    head, code = triage.pick(pending, sent, bound)
    assert ((head or {}).get("memory_id"), code) == want


@needs_clickhouse
async def test_a_rejection_without_a_hash_is_not_applied(bench: _Bench) -> None:
    """Fails when a rejection that names no text rejects the row, also a row stored
    with no hash, which an unset hash would otherwise equal."""
    await bench.seed(_row(1, "p1", "candidate fact"), _row(2, "unhashed", "old row", sha="0"))
    before = await bench.landed()
    # No hash at all, a hash filed under another key, and the two unset values.
    sent = (None, {"p2": sha256_value("candidate fact")}, {"p1": ""}, {"unhashed": "0"})
    for hashes, key in zip(sent, ("p1", "p1", "p1", "unhashed"), strict=True):
        [out] = await bench.decide("reject", hashes, key)
        assert (out.decided, out.status, out.code, out.memory_id) == (
            False,
            "proposed",
            "hash_required",
            "",
        )
        assert out.reason == "send the content hash of the text you read for this key"
    assert await bench.table() == before and before[("p1", _id(1))] == ("proposed", 1)
    assert len(bench.audits) == 1 and bench.mirrored == ["sentinel"]


@needs_clickhouse
async def test_a_rejection_with_a_stale_hash_leaves_the_key_undecided(bench: _Bench) -> None:
    """Fails when a rejection prepared against other text rejects the row as it is now."""
    await bench.seed(_row(1, "p1", "the text as it is now"))
    before = await bench.landed()
    [out] = await bench.decide("reject", {"p1": sha256_value("the text that was read")})
    assert (out.decided, out.status, out.code) == (False, "proposed", "changed")
    assert out.memory_id == _id(1)
    assert out.reason == "the text changed since it was read; read it again"
    assert await bench.table() == before and len(bench.audits) == 1


@needs_clickhouse
async def test_a_rejection_is_bound_by_the_listed_hash_or_by_the_full_read(bench: _Bench) -> None:
    """The listing serves the stored hash and a full read the hash of the served value,
    which differ for an object with a null field. Fails when a rejection takes only one of
    them, or an acceptance takes the stored hash of a value the reviewer read otherwise."""
    written = {"window": "tuesday", "owner": None}
    listed, whole = sha256_value(written), sha256_value({"window": "tuesday"})
    assert listed != whole
    await bench.seed(*(_row(n, key, written) for n, key in enumerate(("a", "b", "c", "d"), 1)))
    rejected = await bench.decide("reject", {"a": listed, "b": whole})
    assert [(r.decided, r.status, r.code) for r in rejected] == [(True, "rejected", "")] * 2
    accepted = await bench.decide("accept", {"c": listed, "d": whole})
    assert [(r.decided, r.status, r.code) for r in accepted] == [
        (False, "proposed", "changed"),
        (True, "active", ""),
    ]
    assert {key: status for (key, _), (status, _) in (await bench.table()).items()} == {
        "a": "rejected",
        "b": "rejected",
        "c": "proposed",
        "d": "active",
    }


@needs_clickhouse
async def test_a_shared_key_is_decided_for_the_row_the_hash_names(bench: _Bench) -> None:
    """Two identities hold one key as pending proposals. Fails when the decision lands on
    the key's newest row instead of the one whose text was read."""
    await bench.seed(
        _row(1, "shared", "the older text", user="u1", version=1),
        _row(2, "shared", "the newer text", user="u2", version=2),
    )
    [out] = await bench.decide("reject", {"shared": sha256_value("the older text")})
    assert (out.decided, out.status, out.code, out.memory_id) == (True, "rejected", "", _id(1))
    table = await bench.table()
    assert table[("shared", _id(1))][0] == "rejected"
    assert table[("shared", _id(2))] == ("proposed", 2)
    assert bench.audits == [
        [
            {
                "event": "memory.proposal_reject",
                "memory_key": "shared",
                "memory_id": _id(1),
                "content_sha256": sha256_value("the older text"),
                "reason": "",
            }
        ]
    ]


@needs_clickhouse
async def test_a_shared_key_names_its_row_by_the_listed_hash(bench: _Bench) -> None:
    """Among several pending rows of a key only a stored hash names one, and an
    acceptance compares the hash of the served value. Fails when a row whose two hashes
    differ is accepted beside a pending sibling, is not rejected with its listed hash, or
    is not accepted once it is the key's only pending row."""
    written = {"window": "tuesday", "owner": None}
    listed, whole = sha256_value(written), sha256_value({"window": "tuesday"})
    await bench.seed(
        _row(1, "kept", written, user="u1"),
        _row(2, "kept", "a sibling", user="u2", version=2),
        _row(3, "dropped", written, user="u1"),
        _row(4, "dropped", "a sibling", user="u2", version=2),
    )
    for decision, sent, judged in (
        ("accept", whole, ""),
        ("accept", listed, _id(1)),
        ("reject", whole, ""),
    ):
        [out] = await bench.decide(decision, {"kept": sent})
        assert (out.decided, out.status, out.code, out.memory_id) == (
            False,
            "proposed",
            "changed",
            judged,
        )
    [out] = await bench.decide("reject", {"dropped": listed})
    assert (out.decided, out.status, out.memory_id) == (True, "rejected", _id(3))
    [out] = await bench.decide("reject", {"kept": sha256_value("a sibling")})
    assert (out.decided, out.memory_id) == (True, _id(2))
    [out] = await bench.decide("accept", {"kept": whole})
    assert (out.decided, out.status, out.memory_id) == (True, "active", _id(1))
    assert {row: status for row, (status, _) in (await bench.table()).items()} == {
        ("kept", _id(1)): "active",
        ("kept", _id(2)): "rejected",
        ("dropped", _id(3)): "rejected",
        ("dropped", _id(4)): "proposed",
    }


@needs_clickhouse
async def test_two_pending_rows_with_one_text_are_ambiguous(bench: _Bench) -> None:
    """Fails when a hash that two pending rows of the key hold decides either of them."""
    await bench.seed(
        _row(1, "twin", "one text", user="u1", version=1),
        _row(2, "twin", "one text", user="u2", version=2),
    )
    before = await bench.landed()
    for decision in ("reject", "accept"):
        [out] = await bench.decide(decision, {"twin": sha256_value("one text")})
        assert (out.decided, out.status, out.code, out.memory_id) == (
            False,
            "proposed",
            "ambiguous",
            "",
        )
    assert await bench.table() == before and len(bench.audits) == 1


@needs_clickhouse
async def test_a_pending_row_behind_a_decided_sibling_is_decided(bench: _Bench) -> None:
    """The key's newest row is another identity's rejected proposal. Fails when the pending
    row behind it answers "not a proposal"."""
    await bench.seed(
        _row(1, "behind", "still waiting", user="u1", version=1),
        _row(2, "behind", "turned down", user="u2", version=5, status="rejected"),
    )
    [out] = await bench.decide("accept", {"behind": sha256_value("still waiting")})
    assert (out.decided, out.status, out.code, out.memory_id) == (True, "active", "", _id(1))
    table = await bench.table()
    assert table[("behind", _id(1))][0] == "active"
    assert table[("behind", _id(2))] == ("rejected", 5)


@needs_clickhouse
async def test_a_replayed_batch_writes_nothing(bench: _Bench) -> None:
    """Fails when the same batch sent again writes a version, an audit row or a mirror."""
    await bench.seed(_row(1, "p1", "first fact"), _row(2, "p2", "second fact"))
    hashes = {"p1": sha256_value("first fact"), "p2": sha256_value("second fact")}
    first = await bench.decide("reject", hashes)
    assert [r.decided for r in first] == [True, True]
    after = await bench.table()
    assert {status for status, _ in after.values()} == {"rejected"}
    replayed = await bench.decide("reject", hashes)
    assert [(r.decided, r.status, r.code, r.memory_id) for r in replayed] == [
        (False, "rejected", "not_proposed", _id(1)),
        (False, "rejected", "not_proposed", _id(2)),
    ]
    assert replayed[0].reason == "not a proposal (status rejected)"
    assert await bench.table() == after
    assert [len(a) for a in bench.audits] == [2] and bench.mirrored == ["p1", "p2"]


@needs_clickhouse
async def test_the_owner_policy_leaves_a_shared_key_to_a_person(
    bench: _Bench, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The policy reads a key's graded record, not a text, and sends no hash. Fails when
    it rejects one of several pending proposals of a key, or needs a hash for a key's
    only one."""
    policy = pp.ProposalPolicy(mode="auto", reject_after_fails=1)

    async def auto(*_a: Any, **_k: Any) -> pp.ProposalPolicy:
        return policy

    async def failed(*_a: Any, **_k: Any) -> dict[str, p.GradedCounts]:
        return {key: p.GradedCounts(fails=3) for key in ("lone", "shared")}

    monkeypatch.setattr(p, "policy_for", auto)
    monkeypatch.setattr(p, "graded_counts", failed)
    no_text_history(monkeypatch)
    await bench.seed(
        _row(1, "lone", "failed alone"),
        _row(2, "shared", "failed for one", user="u1", version=1),
        _row(3, "shared", "failed for another", user="u2", version=2),
    )
    rejected = await p.apply_policy("o", "n", ["lone", "shared"], ch=bench.ch)
    assert [(key, decision) for key, decision, _ in rejected] == [("lone", "reject")]
    table = await bench.table()
    assert table[("lone", _id(1))][0] == "rejected"
    assert table[("shared", _id(2))] == ("proposed", 1)
    assert table[("shared", _id(3))] == ("proposed", 2)
    [left] = await p.decide(
        "o",
        "n",
        ["shared"],
        "reject",
        actor="process:proposal_policy",
        decider=p.INTERNAL,
        policy=policy,
        ch=bench.ch,
    )
    assert (left.decided, left.code) == (False, "ambiguous")
    assert left.reason == "several pending proposals of this key match"


@needs_clickhouse
async def test_one_audit_insert_names_every_decided_row(bench: _Bench) -> None:
    """Fails when a batch is audited one insert per key, or a decided row is not named."""
    texts = {"p1": "first fact", "p2": "second fact", "p3": "third fact"}
    await bench.seed(*(_row(n, key, text) for n, (key, text) in enumerate(texts.items(), 1)))
    hashes = {key: sha256_value(text) for key, text in texts.items()}
    out = await bench.decide("reject", {**hashes, "p3": sha256_value("other")}, reason="wrong")
    assert [r.decided for r in out] == [True, True, False]
    [batch] = bench.audits
    assert [(s["event"], s["memory_key"], s["memory_id"], s["content_sha256"]) for s in batch] == [
        ("memory.proposal_reject", key, _id(n), hashes[key]) for n, key in ((1, "p1"), (2, "p2"))
    ]


@needs_clickhouse
async def test_a_moved_head_writes_no_row_of_the_batch(
    bench: _Bench, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One row of the batch is rewritten after it was read and before the fenced insert.
    Fails when the other rows of the batch are written, or the call answers decided."""
    from server.memory.store import write_fence

    await bench.seed(_row(1, "p1", "first fact"), _row(2, "p2", "second fact"))
    before = await bench.landed()
    fence_read = write_fence.memory_rows_by_identity_keys

    async def after_a_competing_write(keys: Any, **kwargs: Any) -> Any:
        await bench.seed(_row(2, "p2", "rewritten since", version=7))
        return await fence_read(keys, **kwargs)

    monkeypatch.setattr(write_fence, "memory_rows_by_identity_keys", after_a_competing_write)
    hashes = {"p1": sha256_value("first fact"), "p2": sha256_value("second fact")}
    with pytest.raises(AdmissionContendedError):
        await bench.decide("reject", hashes)
    assert await bench.table() == {**before, ("p2", _id(2)): ("proposed", 7)}
    assert len(bench.audits) == 1 and bench.mirrored == ["sentinel"]


def _replaced_before_the_whole_read(
    bench: _Bench, monkeypatch: pytest.MonkeyPatch, newer: str
) -> None:
    """Another write lands between a decision's two reads: the `newer` version is stored
    after the heads are located, and a merge drops the version it replaces before the
    picked rows are read whole."""
    from server.memory import store as memory_repo

    whole_read = memory_repo.whole_rows

    async def after_a_merged_write(*args: Any, **kwargs: Any) -> Any:
        await bench.seed(newer)
        await bench.ch.execute("OPTIMIZE TABLE loom.memory FINAL")
        return await whole_read(*args, **kwargs)

    monkeypatch.setattr(memory_repo, "whole_rows", after_a_merged_write)


@needs_clickhouse
@pytest.mark.parametrize(
    ("decision", "held", "newer", "answer"),
    [
        # Another reviewer rejected it, or accepted it.
        ("reject", "proposed", {"status": "rejected"}, ("not_proposed", "rejected", _id(1))),
        ("accept", "proposed", {"status": "active"}, ("not_proposed", "active", _id(1))),
        # Its writer proposed other text, which still waits, or deleted it.
        ("reject", "proposed", {"value": "other text"}, ("changed", "proposed", _id(1))),
        ("reject", "proposed", {"deleted": True}, ("not_found", "", "")),
        # Another reopen put it back in the queue.
        ("reopen", "rejected", {"status": "proposed"}, ("not_rejected", "proposed", _id(1))),
    ],
)
async def test_a_row_replaced_between_the_two_reads_answers_what_it_holds_now(
    bench: _Bench,
    monkeypatch: pytest.MonkeyPatch,
    decision: str,
    held: str,
    newer: dict[str, Any],
    answer: tuple[str, str, str],
) -> None:
    """The picked row gets a newer version after the heads were located, and the located
    version is merged away before the whole read. Fails when the key answers the status
    the call looked for and no row instead of the row it holds now, or the call writes."""
    text = "a fact that waits"
    await bench.seed(_row(1, "p1", text, status=held))
    before = await bench.landed()
    replaced = {"value": text, "status": held, **newer}
    _replaced_before_the_whole_read(bench, monkeypatch, _row(1, "p1", version=7, **replaced))
    [out] = await bench.decide(decision, {"p1": sha256_value(text)})
    assert (out.decided, out.code, out.status, out.memory_id) == (False, *answer)
    # The table is as the other write left it: its version, or no live row once deleted.
    del before[("p1", _id(1))]
    left = {("p1", _id(1)): (answer[1], 7)} if answer[2] else {}
    assert await bench.table() == {**before, **left}
    assert len(bench.audits) == 1 and bench.mirrored == ["sentinel"]


@needs_clickhouse
@pytest.mark.parametrize(
    ("newer", "answer"),
    [
        # Another reviewer accepted the named row, which is now the key's newest.
        ({"status": "active"}, ("not_proposed", "active", _id(1))),
        # The named row was deleted: the other identity's row of the key still waits.
        ({"deleted": True}, ("changed", "proposed", _id(2))),
    ],
)
async def test_a_replaced_row_of_a_shared_key_is_answered_in_the_one_newest_row_read(
    bench: _Bench,
    monkeypatch: pytest.MonkeyPatch,
    newer: dict[str, Any],
    answer: tuple[str, str, str],
) -> None:
    """Two identities hold `twin` as pending proposals, and the row the hash names is
    replaced between the two reads, in a batch with a key that is decided and a key no
    row holds. Fails when `twin` names no row, `other` is not decided and audited alone,
    or the newest rows of `twin` and `absent` are read in two calls."""
    from server.memory import store as memory_repo

    await bench.seed(
        _row(1, "twin", "the named text", user="u1", version=1),
        _row(2, "twin", "the other text", user="u2", version=2),
        _row(3, "other", "a fact to reject"),
    )
    await bench.landed()
    _replaced_before_the_whole_read(
        bench, monkeypatch, _row(1, "twin", "the named text", user="u1", version=7, **newer)
    )
    newest_rows = memory_repo.get_many_by_keys
    read: list[list[str]] = []

    async def recorded(identity: Any, keys: list[str], **kwargs: Any) -> Any:
        read.append(list(keys))
        return await newest_rows(identity, keys, **kwargs)

    monkeypatch.setattr(memory_repo, "get_many_by_keys", recorded)
    hashes = {"twin": sha256_value("the named text"), "other": sha256_value("a fact to reject")}
    out = await bench.decide("reject", hashes, "twin", "other", "absent")
    assert [(r.memory_key, r.decided, r.code, r.status, r.memory_id) for r in out] == [
        ("twin", False, *answer),
        ("other", True, "", "rejected", _id(3)),
        ("absent", False, "not_found", "", ""),
    ]
    assert read == [["twin", "absent"]]
    assert [[s["memory_key"] for s in batch] for batch in bench.audits] == [["sentinel"], ["other"]]
    assert bench.mirrored == ["sentinel", "other"]


@needs_clickhouse
async def test_a_result_names_the_row_it_judged(bench: _Bench) -> None:
    """Each undecided key answers its code, its sentence and the row that was judged.
    Fails when a code, a sentence or an id of the table is another's."""
    await bench.seed(
        _row(1, "decided", "a fact to accept"),
        _row(2, "stale", "the text as it is now"),
        _row(3, "fact", "an established fact", status="active"),
        _row(4, "twin", "one text", user="u1", version=1),
        _row(5, "twin", "one text", user="u2", version=2),
        _row(6, "unread", "nobody sent a hash"),
        _row(7, "own", "the reviewer wrote this", actor=_REVIEWER),
        _row(8, "orphan", "nobody is recorded", actor=""),
    )
    hashes = {
        "decided": sha256_value("a fact to accept"),
        "stale": sha256_value("the text that was read"),
        "fact": sha256_value("an established fact"),
        "twin": sha256_value("one text"),
        "own": sha256_value("the reviewer wrote this"),
        "orphan": sha256_value("nobody is recorded"),
    }
    out = await bench.decide("accept", hashes, *hashes, "unread", "absent")
    assert [(r.memory_key, r.decided, r.status, r.code, r.memory_id, r.reason) for r in out] == [
        ("decided", True, "active", "", _id(1), ""),
        ("stale", False, "proposed", "changed", _id(2), triage.REASONS["changed"]),
        ("fact", False, "active", "not_proposed", _id(3), "not a proposal (status active)"),
        ("twin", False, "proposed", "ambiguous", "", triage.REASONS["ambiguous"]),
        ("own", False, "proposed", "not_independent", _id(7), triage.REASONS["not_independent"]),
        (
            "orphan",
            False,
            "proposed",
            "proposer_unknown",
            _id(8),
            triage.REASONS["proposer_unknown"],
        ),
        ("unread", False, "proposed", "hash_required", "", triage.REASONS["hash_required"]),
        ("absent", False, "", "not_found", "", "no memory holds this key"),
    ]
    assert bench.mirrored == ["decided"]


@needs_clickhouse
async def test_more_pending_rows_than_the_scan_cap_are_refused_before_any_whole_read(
    bench: _Bench, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a call whose keys hold more pending rows than the cap reads them whole
    or decides any of them."""
    from server.core import errors
    from server.memory import store as memory_repo
    from server.settings import settings

    async def no_whole_read(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("the refusal reads no row whole")

    await bench.seed(*(_row(n, f"p{n}", f"fact {n}") for n in (1, 2, 3)))
    before = await bench.landed()
    monkeypatch.setattr(settings, "memory_proposals_scan_cap", 2)
    monkeypatch.setattr(memory_repo, "whole_rows", no_whole_read)
    hashes = {f"p{n}": sha256_value(f"fact {n}") for n in (1, 2, 3)}
    with pytest.raises(errors.ValidationError, match="send fewer keys"):
        await bench.decide("reject", hashes)
    assert await bench.table() == before and len(bench.audits) == 1


@needs_clickhouse
async def test_the_local_single_user_accepts_any_proposer(
    bench: _Bench, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the one user of a single-user server only this machine reaches cannot
    accept from the HTTP transport a proposal written without a token or under its own
    name; when the hash check is waived with independence; or when the accepted row and
    the audit row do not name the user and say `single_user`."""
    from server.auth import context

    serve(monkeypatch)
    monkeypatch.setattr(context, "current_auth", lambda: None)
    await bench.seed(
        _row(1, "agent_wrote", "a fact an agent wrote", actor=""),
        _row(2, "you_wrote", "your fact", actor="human:you"),
        _row(3, "stale", "read once"),
    )
    hashes = {
        "agent_wrote": sha256_value("a fact an agent wrote"),
        "you_wrote": sha256_value("your fact"),
        "stale": sha256_value("something else"),
    }
    with from_peer():
        out = await decide_as_caller(
            "o", "n", list(hashes), "accept", actor="human:you", approved_sha256=hashes, ch=bench.ch
        )
    assert [(r.memory_key, r.decided, r.status) for r in out] == [
        ("agent_wrote", True, "active"),
        ("you_wrote", True, "active"),
        ("stale", False, "proposed"),
    ]
    assert out[2].code == triage.CHANGED
    rows = await bench.ch.query_all(
        "SELECT memory_key, verified_by FROM loom.memory FINAL WHERE status = 'active' "
        "ORDER BY memory_key"
    )
    assert [(r["memory_key"], r["verified_by"]) for r in rows] == [
        ("agent_wrote", "human:you"),
        ("you_wrote", "human:you"),
    ]
    [batch] = bench.audits
    assert [(s["event"], s["memory_key"], s.get("single_user")) for s in batch] == [
        ("memory.proposal_accept", "agent_wrote", True),
        ("memory.proposal_accept", "you_wrote", True),
    ]


@pytest.mark.parametrize(
    ("posture", "peer"),
    [*((p, "127.0.0.1") for p in NOT_LOCAL), *(("local", h) for h in NOT_THE_USER.values())],
)
async def test_no_single_user_accept_elsewhere(
    monkeypatch: pytest.MonkeyPatch, posture: str, peer: str
) -> None:
    """Fails when a call without a token accepts on a server others can reach or with
    sign-in on, or from another host or the MCP transport of a local one: one 403 and
    no statement."""
    from fastapi import HTTPException

    from server.auth import context
    from tests.unit.ch_fake import RecordingCH

    serve(monkeypatch, **NOT_LOCAL.get(posture, {}))
    monkeypatch.setattr(context, "current_auth", lambda: None)
    ch = RecordingCH()
    with from_peer(peer), pytest.raises(HTTPException) as refused:
        await decide_as_caller("o", "n", ["k"], "accept", actor="human:you", ch=ch)
    assert refused.value.status_code == 403
    assert ch.statements() == []


@pytest.mark.parametrize(
    ("peer", "actor"), [("", "-"), ("10.0.0.7", "-"), ("127.0.0.1", "human:you")]
)
async def test_a_local_reject_names_the_user_only_for_its_own_call(
    monkeypatch: pytest.MonkeyPatch, peer: str, actor: str
) -> None:
    """Fails when a reject sent without a token over MCP, or from another host, of a local
    single-user server is recorded as the user's decision: only the user's own call over
    HTTP from this machine names `human:you`."""
    from server.auth import context
    from server.memory.api.models_proposals import MemoryProposalDecideInput
    from server.memory.app import proposals_ops

    serve(monkeypatch)
    monkeypatch.setattr(context, "current_auth", lambda: None)
    seen: list[str] = []

    async def decide(*args: Any, actor: str, **kw: Any) -> list[Any]:
        seen.append(actor)
        return []

    monkeypatch.setattr(p, "decide", decide)
    with from_peer(peer):
        await proposals_ops.handle_memory_proposal_decide(
            MemoryProposalDecideInput(org="o", namespace="n", memory_keys=["k"], decision="reject")
        )
    assert seen == [actor]


async def test_a_requirement_published_during_an_accept_answers_per_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a required suite's refusal at the commit, for a requirement published
    after the accept read the suites, fails the whole call, leaves the held key answered
    as accepted, or drops the rows the suite does not hold."""
    from server.core.errors import ChecksRequiredError
    from server.memory import store as memory_repo
    from server.memory.domain.suite_gate import Held
    from tests.unit.test_memory_verify import _row as head

    heads = [
        head(memory_key=key, status="proposed", requires_review=True) for key in ("held", "free")
    ]
    rows = [
        memory_repo.build_memory_version_row(h, status="active", version=h.version + 1)
        for h in heads
    ]
    out = [p.DecideResult(str(h.memory_key), True, "active") for h in heads]
    refusal = ChecksRequiredError(
        [
            Held(
                memory_key="held",
                suite="deploys",
                revision=4,
                state="failed",
                passed=1,
                failed=2,
                unavailable=0,
                content_sha256="c" * 64,
                high=False,
                identity=memory_repo.identity_key(rows[0]),
            )
        ]
    )
    inserts: list[list[str]] = []

    async def insert(batch: list[dict[str, Any]], _heads: Any, **_k: Any) -> None:
        inserts.append([str(r["memory_key"]) for r in batch])
        if len(inserts) == 1:
            raise refusal

    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", insert)
    written, decided = await p._write_unrefused(rows, heads, "accept", out, ch=None)
    assert inserts == [["held", "free"], ["free"]]
    assert written == [rows[1]] and decided == [heads[1]]
    assert (out[0].decided, out[0].status, out[0].code) == (False, "proposed", "checks_required")
    assert out[0].reason == triage.checks_reason("deploys", 4, "failed", 2, 0)
    assert out[0].memory_id == str(heads[0].memory_id)
    assert out[1].decided and out[1].status == "active"

    # A refusal of the second insert fails the call: the suites changed under it twice.
    inserts.clear()

    async def always(batch: list[dict[str, Any]], _heads: Any, **_k: Any) -> None:
        inserts.append([str(r["memory_key"]) for r in batch])
        raise refusal

    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", always)
    again = [p.DecideResult(str(h.memory_key), True, "active") for h in heads]
    with pytest.raises(ChecksRequiredError):
        await p._write_unrefused(rows, heads, "accept", again, ch=None)
    assert inserts == [["held", "free"], ["free"]]


class _Rule:
    """The namespace's review rule as `review_routes.rule_on` reads it, and each read."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from server.auth import context
        from server.memory.app import review_routes
        from tests.unit.principals import principal

        self.on = False
        self.fails = False
        self.asked = 0

        async def rule_on(org: str, namespace: str) -> bool:
            self.asked += 1
            if self.fails:
                from server.core.errors import OverloadedError

                raise OverloadedError("the namespace's review rule could not be read")
            return self.on

        monkeypatch.setattr(review_routes, "rule_on", rule_on)
        # A person's own token, so the call over HTTP is their own.
        person = principal("admin", subject="t", namespaces=("n",), org="o", service_account=False)
        monkeypatch.setattr(context, "current_auth", lambda: person)


_MINE = "a fact I proposed"
_THEIRS = "a fact an agent proposed"
_BOTH = {"mine": sha256_value(_MINE), "theirs": sha256_value(_THEIRS)}


async def _accept_both(bench: _Bench, *, http: bool = True) -> list[p.DecideResult]:
    from tests.unit.principals import over_http

    await bench.seed(_row(1, "mine", _MINE, actor=_REVIEWER), _row(2, "theirs", _THEIRS))
    with over_http(http):
        return await bench.decide("accept", _BOTH)


@needs_clickhouse
async def test_the_proposer_accepts_their_own_proposal_where_the_rule_is_off(
    bench: _Bench, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an administrator cannot accept a proposal they made on their own call
    while the namespace's review rule is off; when that acceptance records them as its
    verifier, or its result and audit row do not say `self_accepted`; or when the rule
    is read more than once for the batch."""
    rule = _Rule(monkeypatch)
    out = await _accept_both(bench)
    assert [(r.memory_key, r.decided, r.status, r.self_accepted) for r in out] == [
        ("mine", True, "active", True),
        ("theirs", True, "active", False),
    ]
    rows = await bench.ch.query_all(
        "SELECT memory_key, verified_by FROM loom.memory FINAL ORDER BY memory_key"
    )
    assert [(r["memory_key"], r["verified_by"]) for r in rows] == [
        ("mine", ""),
        ("theirs", _REVIEWER),
    ]
    [batch] = bench.audits
    assert [(s["memory_key"], s.get("self_accepted")) for s in batch] == [
        ("mine", True),
        ("theirs", None),
    ]
    assert rule.asked == 1


@needs_clickhouse
async def test_the_proposer_is_refused_where_review_is_required(
    bench: _Bench, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when, under the namespace's review rule, an administrator accepts a
    proposal they made, or the rule refuses a proposal another wrote."""
    rule = _Rule(monkeypatch)
    rule.on = True
    out = await _accept_both(bench)
    assert [(r.memory_key, r.decided, r.code) for r in out] == [
        ("mine", False, triage.NOT_INDEPENDENT),
        ("theirs", True, ""),
    ]


@needs_clickhouse
async def test_the_proposer_is_refused_over_an_agents_tool_connection(
    bench: _Bench, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a proposer accepts their own proposal over MCP while the rule is off,
    or when such a call reads the rule."""
    rule = _Rule(monkeypatch)
    out = await _accept_both(bench, http=False)
    assert [(r.memory_key, r.decided, r.code) for r in out] == [
        ("mine", False, triage.NOT_INDEPENDENT),
        ("theirs", True, ""),
    ]
    assert rule.asked == 0


@needs_clickhouse
async def test_an_unread_rule_refuses_the_proposers_batch(
    bench: _Bench, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a batch holding the proposer's own proposal passes on a review rule
    that could not be read, or writes any row of it; or when a batch with none of their
    proposals reads the rule."""
    from server.core.errors import OverloadedError
    from tests.unit.principals import over_http

    rule = _Rule(monkeypatch)
    rule.fails = True
    with pytest.raises(OverloadedError):
        await _accept_both(bench)
    assert {status for status, _ in (await bench.table()).values()} == {"proposed"}
    with over_http():
        [theirs] = await bench.decide("accept", {"theirs": _BOTH["theirs"]})
    assert theirs.decided and rule.asked == 1
