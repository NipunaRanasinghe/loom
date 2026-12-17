"""The suggestion store's row builders and the shape of its statements: a builder sets
every column of its table, a new version keeps its partition key and holds no model text
once decided, every read of a current state is FINAL and limited, and the erasure binds
each fingerprint as the hex it was written with, never the bytes ClickHouse reads it as."""

from __future__ import annotations

import inspect
import re
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any

import pytest

from server.erasure.store import steps_memory
from server.memory.domain import link_suggestions as domain
from server.memory.store import link_suggestions as store
from tests.unit.ch_fake import RecordingCH

NOW = datetime(2026, 12, 1, 10, 0, 0)
FP = domain.fingerprint_link("o", "team", "auth/login", "depends_on", "auth/tokens")


def suggestion(**over: Any) -> dict[str, Any]:
    """A pending link suggestion as stored, every column set."""
    fp = over.pop("fingerprint", FP)
    suggested_at = over.pop("suggested_at", NOW)
    expires_at = over.pop("expires_at", suggested_at + domain.EXPIRY)
    row: dict[str, Any] = {
        "org": "o",
        "namespace": "team",
        "fingerprint": fp,
        "id": domain.wire_id(fp),
        "type": "link",
        "state": "pending",
        "memory_key": "auth/login",
        "memory_id": "m-1",
        "memory_sha256": "a" * 64,
        "agent": "claude-code",
        "user_id": "-",
        "session_id": "s-1",
        "suggested_kind": "",
        "suggested_status": "",
        "relation": "depends_on",
        "from_key": "auth/login",
        "to_key": "auth/tokens",
        "target_key": "auth/tokens",
        "target_memory_id": "m-2",
        "target_sha256": "b" * 64,
        "target_user_id": "-",
        "reason": "login reads the stored tokens",
        "quote": "login needs the token store",
        "said_by": "assistant",
        "owners": ["process:writer@example.test"],
        "capture_id": "c-1",
        "workstream": "",
        "held": 0,
        "model": "m",
        "prompt_version": "1",
        "first_seen_at": suggested_at,
        "suggested_at": suggested_at,
        "expires_at": expires_at,
        "decided_by": "",
        "decided_at": None,
        "decision_code": "",
        "decision_note": "",
        "retain_until": expires_at + domain.PENDING_TAIL,
        "version": 1,
    }
    return row | over


def job_row(**over: Any) -> dict[str, Any]:
    """An owed job as stored, every column set."""
    row: dict[str, Any] = {
        "org": "o",
        "namespace": "team",
        "agent": "claude-code",
        "user_id": "-",
        "session_id": "s-1",
        "run_id": "r-1",
        "capture_id": "c-1",
        "memory_ids": ["m-1", "m-2"],
        "line_tags": ["repo:loom"],
        "owner": "human:user:writer@example.test",
        "enqueued_by": "human:user:writer@example.test",
        "capture_origin": "plugin",
        "read_scope": "team",
        "state": "owed",
        "skip_reason": "",
        "attempts": 0,
        "lease_until": datetime(1970, 1, 1),
        "suggested": 0,
        "tokens_in": 0,
        "tokens_out": 0,
        "model": "",
        "enqueued_at": NOW,
        "updated_at": NOW,
        "version": 1,
    }
    return row | over


def test_builders_set_every_column() -> None:
    job = store.Job.from_row(job_row())
    assert tuple(job.as_row()) == store.JOB_COLS
    assert tuple(store.job_version(job, now=NOW, state="running")) == store.JOB_COLS
    assert set(suggestion()) == set(store.COLS)
    assert tuple(store.suggestion_version(suggestion(), state="pending", now=NOW)) == store.COLS
    assert tuple(store.rejection_row(suggestion(), now=NOW)) == store.REJECTION_COLS


@pytest.mark.parametrize("state", ["accepted", "rejected", "dropped", "stale"])
def test_suggestion_version_blanks_text_unless_pending(state: domain.SuggestionState) -> None:
    decided = store.suggestion_version(suggestion(), state=state, now=NOW, decided_by="human:a")
    assert (decided["reason"], decided["quote"], decided["state"]) == ("", "", state)
    assert decided["decided_by"] == "human:a"
    assert decided["retain_until"] == NOW + domain.DECIDED_KEEP
    refreshed = store.suggestion_version(suggestion(), state="pending", now=NOW, reason="new")
    assert (refreshed["reason"], refreshed["quote"]) == ("new", "login needs the token store")
    with pytest.raises(TypeError, match="no such suggestion column: reasons"):
        store.suggestion_version(suggestion(), state="pending", now=NOW, reasons="x")


def test_suggestion_version_keeps_first_seen_at() -> None:
    """A refresh a month later is a new version in the first one's partition, bound by
    the fingerprint as text though the stored row holds bytes, and its TTL is no earlier
    than the stored one's."""
    stored = suggestion(fingerprint=FP.encode(), retain_until=NOW + timedelta(days=90))
    later = NOW + timedelta(days=31)
    new = store.suggestion_version(
        stored, state="pending", now=later, suggested_at=later, expires_at=later + domain.EXPIRY
    )
    assert new["first_seen_at"] == NOW and new["suggested_at"] == later
    assert new["fingerprint"] == FP
    assert new["retain_until"] == NOW + timedelta(days=90)
    assert new["version"] > stored["version"]


def test_job_version_keeps_enqueued_at() -> None:
    job = store.Job.from_row(job_row())
    later = NOW + timedelta(days=2)
    new = store.job_version(job, now=later, state="running", enqueued_at=later, attempts=1)
    assert new["enqueued_at"] == NOW and new["updated_at"] == later
    assert (new["state"], new["attempts"], new["owner"]) == ("running", 1, job.owner)
    assert new["memory_ids"] == ["m-1", "m-2"] and new["version"] > job.version


async def test_due_jobs_binds_refused_orgs() -> None:
    ch = RecordingCH().on("FROM loom.memory_suggestion_jobs FINAL", [])
    await store.due_jobs(limit=50, exclude_orgs=("held",), now=NOW, ch=ch)
    [read] = ch.statements()
    assert "org NOT IN {refused:Array(String)}" in read.sql
    assert read.params == {
        "since": NOW - domain.JOB_WINDOW,
        "refused": ["held"],
        "now": NOW,
        "limit": 50,
    }


async def test_pending_page_adds_only_given_filters() -> None:
    ch = RecordingCH().on("FROM loom.memory_suggestions FINAL", [])
    await store.pending_page("o", "team", now=NOW, ch=ch)
    await store.pending_page(
        "o",
        "team",
        now=NOW,
        owner="human:a",
        since=NOW - timedelta(days=1),
        keys=["auth/login"],
        workstream="w",
        include_held=False,
        after=(NOW, FP),
        scan=40,
        ch=ch,
    )
    bare, full = ch.statements()
    for clause in ("has(owners", "suggested_at >", "from_key IN", "workstream =", "held = 0"):
        assert clause not in bare.sql and clause in full.sql, clause
    assert "(suggested_at, fingerprint) <" not in bare.sql
    assert "(suggested_at, fingerprint) <" in full.sql
    assert set(bare.params) == {"org", "ns", "now", "scan"}
    assert full.params["keys"] == ["auth/login"] and full.params["c_fp"] == FP
    assert full.params["scan"] == 40


def _reads() -> list[tuple[str, Callable[[RecordingCH], Any]]]:
    """Each read of the store, called with arguments that reach its statement."""
    keys = ["auth/login"]
    return [
        ("due_jobs", lambda ch: store.due_jobs(limit=1, exclude_orgs=(), now=NOW, ch=ch)),
        ("stale_jobs", lambda ch: store.stale_jobs(now=NOW, ch=ch)),
        ("job", lambda ch: store.job("o", "team", "c-1", ch=ch)),
        ("by_fingerprints", lambda ch: store.by_fingerprints("o", "team", [FP], ch=ch)),
        ("rejected", lambda ch: store.rejected("o", "team", [FP], ch=ch)),
        ("by_ids", lambda ch: store.by_ids("o", "team", ["0123456789abcdef"], ch=ch)),
        ("pending_page", lambda ch: store.pending_page("o", "team", now=NOW, ch=ch)),
        ("pending_count", lambda ch: store.pending_count("o", "team", now=NOW, ch=ch)),
        ("pending_for_keys", lambda ch: store.pending_for_keys("o", "team", keys, now=NOW, ch=ch)),
        ("pending_for_rows", lambda ch: store.pending_for_rows("o", "team", ["m-1"], ch=ch)),
        ("pending_naming", lambda ch: store.pending_naming("o", "team", "k", "a" * 64, ch=ch)),
        (
            "pending_kind_rows",
            lambda ch: store.pending_kind_rows("o", "team", exclude_keys=[], now=NOW, ch=ch),
        ),
    ]


async def test_every_select_is_final_and_limited() -> None:
    read = {
        name
        for name, fn in inspect.getmembers(store, inspect.iscoroutinefunction)
        if fn.__module__ == store.__name__ and not name.startswith(("put_", "purge_", "_"))
    }
    assert read == {name for name, _ in _reads()}, "a new read needs a case here"
    for name, call in _reads():
        ch = RecordingCH().on("FROM loom.", [])
        await call(ch)
        [statement] = ch.statements()
        assert " FINAL" in statement.sql, name
        assert "LIMIT " in statement.sql, name


async def test_redacted_text_purge_counts_every_version_then_deletes_them() -> None:
    """The count reads without FINAL, so it sees the older versions that still hold a
    reason or quote under the blank current one; the delete waits for every replica, and
    a count of none submits nothing."""
    ch = RecordingCH().on("count() AS n FROM loom.memory_suggestions", [{"n": 3}], times=1)
    assert await store.purge_redacted_text("o", "team", "auth/login", "a" * 64, ch=ch) == 3
    count, delete = ch.statements()
    assert "FINAL" not in count.sql
    assert delete.sql.startswith("ALTER TABLE loom.memory_suggestions DELETE")
    assert delete.sql.endswith("SETTINGS mutations_sync = 2")
    for statement in (count, delete):
        assert "(reason != '' OR quote != '')" in statement.sql
        assert "memory_sha256 = {sha:String}" in statement.sql
        assert "target_sha256 = {sha:String}" in statement.sql
        assert statement.params == {"org": "o", "ns": "team", "key": "auth/login", "sha": "a" * 64}
    again = RecordingCH().on("count() AS n FROM loom.memory_suggestions", [{"n": 0}])
    assert await store.purge_redacted_text("o", "team", "auth/login", "a" * 64, ch=again) == 0
    [only] = again.statements()
    assert only.kind == "query_one"


async def test_suggestion_erasure_binds_the_decoded_fingerprint() -> None:
    """ClickHouse answers a FixedString as bytes; bound as such, or as their repr, the
    pair matches no suggestion and the delete leaves the person's rows."""
    done = [{"mutation_id": "m", "is_done": 1, "parts_to_do": 0, "latest_fail_reason": ""}]
    ch = (
        RecordingCH()
        .on(
            "SELECT DISTINCT namespace, fingerprint",
            [{"namespace": "team", "fingerprint": b"a" * 64}],
        )
        .on(re.compile(r"count\(\) AS n FROM loom\.memory_suggestions\s"), [{"n": 1}])
        .on("FROM loom.memory_suggestion_jobs", [{"n": 0}])
        .on("FROM loom.memory_suggestion_rejections", [{"n": 0}])
        .on("FROM system.mutations", done)
    )
    deleted = await steps_memory.delete_link_suggestions_by_user(
        "o", "ana", ["ana@example.test"], ch=ch
    )
    assert deleted == 1
    [count] = [s for s in ch.statements("count()") if "suggestions " in s.sql]
    [delete] = ch.statements("ALTER TABLE loom.memory_suggestions\n")
    for statement in (count, delete):
        assert "(namespace, fingerprint) IN {pairs:" in statement.sql
        assert statement.params["pairs"] == [("team", "a" * 64)]
    [found] = ch.statements("SELECT DISTINCT")
    assert "FINAL" not in found.sql
    assert found.params == {"org": "o", "uid": "ana", "spellings": ["ana@example.test"]}
