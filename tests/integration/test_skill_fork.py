"""`skill.fork` over HTTP: the published revision of one namespace's skill becomes a
draft of another namespace of the same org.

Two namespaces of one org: `original` holds a published skill and `target` takes the
fork. These tests fail when the row read back differs from the original's bytes or
names anything but where they came from, when the forker publishes the fork or a
second administrator cannot, when a replayed call writes twice, when an erasure of
the target leaves the fork or an erasure of the original removes it, or when calls
that race write two rows for one `expected_revision`.

Runs against a real Control Plane + ClickHouse (LOOM_BASE_URL, LOOM_CH_*).
"""

from __future__ import annotations

import json
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx
import pytest

from tests.integration._eventually import wait_until
from tests.integration._resources import require_independent_review, unique_org
from tests.integration._skills import draft_hint, folder, manifest_sha


class _Pair:
    """One org with the namespace that holds the original and the one that takes the
    fork, and the tokens of its callers."""

    def __init__(self, base: str) -> None:
        self.base = base
        self.org = unique_org("skill-fork")
        self.original = f"platform-{uuid.uuid4().hex[:8]}"
        self.target = f"apps-{uuid.uuid4().hex[:8]}"
        self.name = f"deploy-notes-{uuid.uuid4().hex[:6]}"
        self.both = [self.original, self.target]

    def token(self, subject: str, role: str, namespaces: list[str], *, person: bool = True) -> str:
        from server.auth.jwt import mint_token

        return mint_token(
            subject=subject,
            org=self.org,
            namespaces=namespaces,
            roles=[role],
            ttl_seconds=600,
            is_service_account=not person,
        )

    def post(
        self, op: str, token: str, namespace: str, *, key: str = "", **fields: Any
    ) -> httpx.Response:
        """The answer to one call; a call the namespace's rate limit refuses waits the
        time the refusal names and is sent again."""
        body = {"org": self.org, "namespace": namespace, **fields}
        headers = {"Authorization": f"Bearer {token}"}
        if key:
            headers["Idempotency-Key"] = key
        with httpx.Client(base_url=self.base, timeout=60.0) as c:
            for _ in range(19):
                r = c.post(f"/v1/{op}", json=body, headers=headers)
                if r.status_code != 429:
                    return r
                time.sleep(float(r.json()["detail"].get("retry_after_s") or 1))
            return c.post(f"/v1/{op}", json=body, headers=headers)

    def ok(self, op: str, token: str, namespace: str, **fields: Any) -> dict[str, Any]:
        r = self.post(op, token, namespace, **fields)
        assert r.status_code == 200, r.text
        answer: dict[str, Any] = r.json()
        return answer

    def publish(self, token: str, namespace: str, saved: dict[str, Any]) -> httpx.Response:
        return self.post(
            "skill.decide",
            token,
            namespace,
            name=self.name,
            decision="publish",
            revision=saved["revision"],
            approved_sha256=saved["content_sha256"],
        )

    def published_original(self, files: list[dict[str, str]]) -> dict[str, Any]:
        """`files` saved by one person and published by another in `original`."""
        author = self.token("olga@example.test", "writer", [self.original])
        reviewer = self.token("omar@example.test", "admin", [self.original])
        saved = self.ok("skill.save", author, self.original, files=files)
        assert saved["written"], saved
        assert self.publish(reviewer, self.original, saved).status_code == 200
        return saved

    def fork(self, token: str, expected_revision: int = 0, **fields: Any) -> httpx.Response:
        return self.post(
            "skill.fork",
            token,
            self.target,
            from_namespace=self.original,
            name=self.name,
            expected_revision=expected_revision,
            **fields,
        )

    def rows(self, ch_client: Any, namespace: str) -> list[dict[str, Any]]:
        found = ch_client.query(
            "SELECT * FROM loom.skills WHERE org = {org:String} AND namespace = {ns:String} "
            "ORDER BY name, seq, act",
            parameters={"org": self.org, "ns": namespace},
        )
        return [dict(zip(found.column_names, row, strict=True)) for row in found.result_rows]


@pytest.fixture
def pair(control_plane_url: str) -> _Pair:
    return _Pair(control_plane_url)


def _files(pair: _Pair, body: str = "Roll back with the last tag.") -> list[dict[str, str]]:
    return [*folder(pair.name, body), {"path": "reference.md", "text": "# Reference\n\nNone.\n"}]


def test_forker_cannot_publish_the_fork(pair: _Pair, ch_client: Any) -> None:
    """A person who administers both namespaces forks, and the row is read back field
    by field. Fails when the stored bytes differ from the original's, the row carries
    anything of the original but where it came from, or the forker publishes it where
    the target requires independent review."""
    files = _files(pair)
    original = pair.published_original(files)
    sha = manifest_sha(files)
    assert original["content_sha256"] == sha
    forker = pair.token("ada@example.test", "admin", pair.both)

    forked = pair.fork(forker, note="for the apps team")
    assert forked.status_code == 200, forked.text
    lineage = {"namespace": pair.original, "name": pair.name, "revision": 1, "content_sha256": sha}
    assert forked.json() == {
        "written": True,
        "conflict": False,
        "namespace": pair.target,
        "name": pair.name,
        "revision": 1,
        "content_sha256": sha,
        "revision_state": "draft",
        "refusals": [],
        "findings": [],
        "operations": [],
        "current": None,
        # The target namespace holds no admin grant.
        **draft_hint(pair.target),
        "forked_from": lineage,
    }
    [row] = pair.rows(ch_client, pair.target)
    assert (row["seq"], row["act"], row["revision"], row["content_sha256"]) == (1, "save", 1, sha)
    assert row["content"] == files[0]["text"]
    assert row["files"] == {"reference.md": files[1]["text"]}
    assert (row["description"], row["listed"]) == ("How this team deploys.", 1)
    assert (row["actor"], row["source_class"]) == ("human:ada@example.test", "imported")
    assert (row["agent"], row["user_id"], row["session_id"]) == ("-", "-", "-")
    assert json.loads(row["origin"]) == {"forked_from": lineage}
    assert (row["note"], list(row["contributors"])) == ("for the apps team", ["ada@example.test"])
    assert list(row["op_names"]) == []
    # The original holds its two rows and no more.
    assert [r["act"] for r in pair.rows(ch_client, pair.original)] == ["save", "publish"]

    require_independent_review(ch_client, pair.org, pair.target)
    refused = pair.publish(forker, pair.target, forked.json())
    assert refused.status_code == 403, refused.text
    assert "You contributed to this revision (ada@example.test)" in refused.text
    assert [r["act"] for r in pair.rows(ch_client, pair.target)] == ["save"]
    # A draft: no reader below WRITER of the target is served it.
    viewer = pair.token("vera@example.test", "viewer", [pair.target])
    assert pair.ok("skill.get", viewer, pair.target, name=pair.name)["found"] is False


def test_another_admin_publishes_the_fork(pair: _Pair, ch_client: Any) -> None:
    """Fails when an administrator of the target who saved no part of the fork cannot
    publish it, when the published fork does not read as one, or when a reader with no
    role on the original's namespace is told where it came from."""
    files = _files(pair)
    pair.published_original(files)
    forker = pair.token("ada@example.test", "writer", pair.both)
    reviewer = pair.token("bob@example.test", "admin", [pair.target])
    forked = pair.fork(forker).json()

    published = pair.publish(reviewer, pair.target, forked)
    assert published.status_code == 200, published.text
    assert published.json()["published_revision"] == 1
    rows = pair.rows(ch_client, pair.target)
    assert [(r["act"], r["actor"]) for r in rows] == [
        ("save", "human:ada@example.test"),
        ("publish", "human:bob@example.test"),
    ]

    lineage = {
        "namespace": pair.original,
        "name": pair.name,
        "revision": 1,
        "content_sha256": forked["content_sha256"],
    }
    seen = pair.ok("skill.get", forker, pair.target, name=pair.name)
    assert (seen["found"], seen["forked"], seen["forked_from"]) == (True, True, lineage)
    assert (seen["content"], seen["revision_state"]) == (files[0]["text"], "published")
    assert seen["binding"] == {"namespace": pair.target, "writable": True}
    # The reviewer administers the target and holds no role on the original.
    for token in (reviewer, pair.token("vera@example.test", "viewer", [pair.target])):
        r = pair.post("skill.get", token, pair.target, name=pair.name)
        assert r.status_code == 200 and pair.original not in r.text, r.text
        assert (r.json()["forked"], r.json()["forked_from"]) == (True, None)
    # The original is no fork.
    original = pair.ok("skill.get", forker, pair.original, name=pair.name)
    assert (original["found"], original["forked"], original["forked_from"]) == (True, False, None)


def test_a_replayed_fork_writes_one_row(pair: _Pair, ch_client: Any) -> None:
    """The same call with one `Idempotency-Key`, sent again until the transport replays
    it, then once more without a key. Fails when two rows are written, the replayed
    answer differs from the first, or a repeat of a fork that landed is a conflict."""
    pair.published_original(_files(pair))
    forker = pair.token("ada@example.test", "writer", pair.both)
    key = f"fork-{uuid.uuid4().hex}"
    first = pair.fork(forker, key=key)
    assert first.status_code == 200 and first.json()["written"] is True, first.text

    def replayed() -> httpx.Response | None:
        r = pair.fork(forker, key=key)
        return r if r.headers.get("X-Idempotent-Replay") == "true" else None

    again = wait_until(replayed, interval=0.2, description="the fork to be replayed")
    assert (again.status_code, again.json()) == (200, first.json())
    # No key: the handler runs, finds the bytes and the original in place and writes
    # nothing.
    unkeyed = pair.fork(forker).json()
    assert (unkeyed["written"], unkeyed["conflict"], unkeyed["revision"]) == (False, False, 1)
    assert unkeyed["forked_from"] == first.json()["forked_from"]
    assert [(r["seq"], r["revision"]) for r in pair.rows(ch_client, pair.target)] == [(1, 1)]


def test_erasing_the_target_removes_the_fork_and_erasing_the_original_leaves_it(
    pair: _Pair, ch_client: Any
) -> None:
    """Fails when an erasure of the original's namespace removes or changes the fork,
    or an erasure of the target's namespace leaves its row."""
    files = _files(pair, "canary-5c1e")
    admin = pair.token("sa:fork-admin", "admin", pair.both, person=False)
    for namespace in pair.both:
        pair.ok("namespace.register", admin, namespace, owner_email="sa:fork-admin")
    pair.published_original(files)
    forked = pair.fork(admin)
    assert forked.status_code == 200 and forked.json()["written"] is True, forked.text
    [before] = pair.rows(ch_client, pair.target)

    erased = pair.ok(
        "erasure.request",
        admin,
        pair.original,
        scope_type="namespace",
        scope_value=pair.original,
        requester="ops",
    )
    assert erased["status"] == "completed", erased
    assert pair.rows(ch_client, pair.original) == []
    # The fork is the target's: every column is as it was, the original's name too.
    assert pair.rows(ch_client, pair.target) == [before]
    assert json.loads(before["origin"])["forked_from"]["namespace"] == pair.original
    kept = pair.ok("skill.get", admin, pair.target, name=pair.name, revision=1)
    assert (kept["found"], kept["forked"], kept["unserved_content"]) == (
        True,
        True,
        files[0]["text"],
    )

    erased = pair.ok(
        "erasure.request",
        admin,
        pair.target,
        scope_type="namespace",
        scope_value=pair.target,
        requester="ops",
    )
    assert erased["status"] == "completed", erased
    steps = {s["step"]: s for s in erased["steps"]}
    assert steps["skills.delete"]["rows_affected"] == 1
    assert erased["census"]["loom.skills"] == 0 and erased["residue_count"] == 0
    assert pair.rows(ch_client, pair.target) == []


def test_eight_concurrent_forks_write_one_revision(pair: _Pair, ch_client: Any) -> None:
    """Eight forks of one original into one target at once, each made from nothing.
    Fails when two rows are written for one `expected_revision`, or a call answers
    anything but a write, the revision already in place or a retry."""
    original = pair.published_original(_files(pair))
    forkers = [pair.token(f"forker-{n}@example.test", "writer", pair.both) for n in range(8)]
    start = threading.Barrier(8)

    def fork(token: str) -> httpx.Response:
        start.wait(timeout=30)
        return pair.fork(token)

    with ThreadPoolExecutor(max_workers=8) as pool:
        answers = list(pool.map(fork, forkers))

    done = [r.json() for r in answers if r.status_code == 200]
    # The claim's wait ran out: an answer that says to retry.
    retries = [r for r in answers if r.status_code == 503]
    assert len(done) + len(retries) == 8, [(r.status_code, r.text[:200]) for r in answers]
    written = [a for a in done if a["written"]]
    assert len(written) == 1, done
    for answer in done:
        # The losers find the bytes and the original in place: no conflict.
        assert (answer["conflict"], answer["revision"]) == (False, 1), answer
        assert answer["content_sha256"] == original["content_sha256"]
    rows = pair.rows(ch_client, pair.target)
    assert [(r["seq"], r["act"], r["revision"]) for r in rows] == [(1, "save", 1)]


def test_a_fork_and_a_save_of_one_target_write_one_revision_and_one_conflict(
    pair: _Pair, ch_client: Any
) -> None:
    """A `skill.fork` and a `skill.save` of other text, both made from the target's
    latest revision, at once, twenty rounds. Either may take the claim first. A save
    that lost is sent again from the winner's revision, so the latest revision is a
    save's text when the next round starts and the fork has a revision to write. Fails
    when both write for one `expected_revision`, when two rows share a `seq` or a
    revision, or when the loser answers anything but a conflict that names the winner."""
    pair.published_original(_files(pair))
    forker = pair.token("ada@example.test", "writer", pair.both)
    saver = pair.token("sam@example.test", "writer", [pair.target])

    def save(text: int, expected: int, go: threading.Barrier | None = None) -> httpx.Response:
        if go is not None:
            go.wait(timeout=30)
        files = _files(pair, f"Cut {text}.")
        return pair.post("skill.save", saver, pair.target, files=files, expected_revision=expected)

    def fork(expected: int, go: threading.Barrier) -> httpx.Response:
        go.wait(timeout=30)
        return pair.fork(forker, expected)

    latest = fork_wins = 0
    for round_ in range(20):
        start = threading.Barrier(2)
        with ThreadPoolExecutor(max_workers=2) as pool:
            racing = [pool.submit(fork, latest, start), pool.submit(save, round_, latest, start)]
            forked, saved = (call.result() for call in racing)
        assert forked.status_code == saved.status_code == 200, (forked.text, saved.text)
        answers = [forked.json(), saved.json()]
        [won] = [a for a in answers if a["written"]]
        [lost] = [a for a in answers if not a["written"]]
        assert won["revision"] == latest + 1, answers
        assert lost["conflict"] is True, answers
        assert lost["current"] == {
            "revision": won["revision"],
            "content_sha256": won["content_sha256"],
        }
        latest = won["revision"]
        if won is answers[0]:
            fork_wins += 1
            again = save(round_, latest).json()
            assert (again["written"], again["revision"]) == (True, latest + 1), again
            latest = again["revision"]

    rows = pair.rows(ch_client, pair.target)
    assert len(rows) == 20 + fork_wins == latest
    assert [(r["seq"], r["revision"]) for r in rows] == [(n, n) for n in range(1, latest + 1)]
    assert {r["act"] for r in rows} == {"save"}
    assert sum(r["source_class"] == "imported" for r in rows) == fork_wins
