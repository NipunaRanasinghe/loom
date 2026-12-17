"""`skill.decide` against a running server: what a fetch answers while a revision is
published, what a read receipt names, and what two decisions of one draft leave.

These tests fail when a fetch during a publish answers the text of one revision under
the number or hash of another; when a receipt names anything but the revision its fetch
served, or changes after another revision is published; when an inspector's look leaves
a receipt; when two decisions of one draft share a `seq` or the served state is not the
later one's; when a reject or an archive leaves a state a read does not answer; or
when a publish answers another operations report than the names its revision's save
stored.

Runs against a real Control Plane + ClickHouse (LOOM_BASE_URL, LOOM_CH_*).
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

from tests.integration._skills import Space, folder

ROUNDS = 20

# `skill.save`, `skill.decide` and `skill.get` each draw one token from one bucket per
# namespace, the limiter's `default` class: 50 tokens, refilled at 10 a second. A refused
# request fails its test, so the two loops below are paced from those numbers.

# Two readers at one fetch per 0.25 s each send at most 8 a second, under the refill of
# 10, however long the publishes take. The test's 15 other requests (7 saves, 7 publishes,
# the last fetch) and each reader's first fetch leave at least 50 - 17 = 33 tokens.
FETCH_INTERVAL_S = 0.25

# A round sends 4 requests (a save, the two decisions, a fetch). One round per 0.4 s is
# the refill of 10 a second, and a round starts no sooner than that after the one before,
# so each round starts with the bucket within one round of full.
ROUND_INTERVAL_S = 0.4


@pytest.fixture
def space(control_plane_url: str) -> Space:
    return Space(control_plane_url, "skill-decide")


def _published(space: Space, name: str, body: str, reviewer: str, after: int = 0) -> dict[str, Any]:
    """Save `body` as the revision after `after` and publish it; the saved revision."""
    saved = space.save(space.token("sa:skill-author"), folder(name, body), expected_revision=after)
    assert space.publish(reviewer, name, saved).status_code == 200
    return saved


def test_a_fetch_during_a_publish_answers_one_revision_and_one_hash(space: Space) -> None:
    name, reviewer = space.name(), space.person("reviewer@example.test")
    viewer = space.token("sa:skill-reader", "viewer")
    author = space.token("sa:skill-author")
    saved = _published(space, name, "Revision 1.", reviewer)
    # What each revision holds: a fetch answers one of these, whole.
    known = {1: (saved["content_sha256"], folder(name, "Revision 1.")[0]["text"])}
    answers: list[tuple[int, str, str]] = []
    stop = threading.Event()

    def fetch(delay: float) -> None:
        while not stop.wait(delay):
            got = space.ok("skill.get", viewer, name=name)
            assert got["found"], got
            answers.append((got["revision"], got["content_sha256"], got["content"]))
            delay = FETCH_INTERVAL_S

    with ThreadPoolExecutor(max_workers=2) as pool:
        # The second reader starts half an interval after the first, so the fetches are
        # spread over the publishes.
        readers = [pool.submit(fetch, FETCH_INTERVAL_S / 2 * n) for n in range(2)]
        try:
            for number in range(2, 8):
                files = folder(name, f"Revision {number}.")
                draft = space.save(author, files, expected_revision=number - 1)
                known[number] = (draft["content_sha256"], files[0]["text"])
                assert space.publish(reviewer, name, draft).status_code == 200
        finally:
            stop.set()
        for reader in readers:
            reader.result()

    assert answers
    for revision, sha, text in answers:
        assert (sha, text) == known[revision], (revision, sha)
    # A reader is never served an older revision after a newer one.
    assert space.ok("skill.get", viewer, name=name)["revision"] == 7


def _receipts(ch_client: Any, space: Space, name: str) -> list[tuple[int, str, str]]:
    found = ch_client.query(
        "SELECT version, content_sha256, operation FROM loom.read_receipts "
        "WHERE org = {org:String} AND namespace = {ns:String} AND kind = 'skill' "
        "AND item_key = {name:String} ORDER BY ts, version DESC",
        parameters={"org": space.org, "ns": space.ns, "name": name},
    )
    return [tuple(row) for row in found.result_rows]


def _landed(ch_client: Any, space: Space, name: str, count: int) -> list[tuple[int, str, str]]:
    """The skill's receipts once `count` are stored: a receipt is written after the answer."""
    deadline = time.monotonic() + 20
    while len(rows := _receipts(ch_client, space, name)) < count:
        assert time.monotonic() < deadline, f"{count} receipts of {name} never landed: {rows}"
        time.sleep(0.2)
    return rows


def test_a_receipt_names_the_revision_served_after_an_earlier_one_is_published_again(
    space: Space, ch_client: Any
) -> None:
    name, reviewer = space.name(), space.person("reviewer@example.test")
    viewer = space.token("sa:skill-reader", "viewer")
    first = _published(space, name, "Revision 1.", reviewer)
    second = _published(space, name, "Revision 2.", reviewer, after=1)

    # An inspector's look at the served revision is not a fetch.
    looked = space.ok("skill.get", viewer, name=name, consumer="loom-cli-inspect")
    assert looked["revision"] == 2
    # A fetch is: one receipt, of the revision and hash it served.
    assert space.ok("skill.get", viewer, name=name)["revision"] == 2
    served_two = (2, second["content_sha256"], "skill.get")
    assert _landed(ch_client, space, name, 1) == [served_two]

    deleted = space.ok("skill.delete", reviewer, name=name, revision=2)
    assert (deleted["deleted_revisions"], deleted["archived"]) == (1, True)
    assert space.ok("skill.get", viewer, name=name)["found"] is False
    again = space.publish(reviewer, name, first)
    assert again.status_code == 200, again.text
    assert (again.json()["published_revision"], again.json()["state"]) == (1, "published")
    # The fetch that served revision 2 still says so.
    assert _receipts(ch_client, space, name) == [served_two]

    assert space.ok("skill.get", viewer, name=name)["revision"] == 1
    assert _landed(ch_client, space, name, 2) == [
        served_two,
        (1, first["content_sha256"], "skill.get"),
    ]


def _raced(
    space: Space, name: str, saved: dict[str, Any], publisher: str, rejecter: str
) -> tuple[int, int]:
    """The statuses of a publish and a reject of one draft, sent at once by two people."""
    start = threading.Barrier(2)

    def publish() -> int:
        start.wait()
        return space.publish(publisher, name, saved).status_code

    def reject() -> int:
        start.wait()
        decision = {"decision": "reject", "revision": saved["revision"], "note": "Not yet."}
        return space.post("skill.decide", rejecter, name=name, **decision).status_code

    with ThreadPoolExecutor(max_workers=2) as pool:
        published, rejected = pool.submit(publish), pool.submit(reject)
        return published.result(), rejected.result()


def test_two_decisions_of_one_draft_leave_one_state(space: Space, ch_client: Any) -> None:
    publisher, rejecter = space.person("ann@example.test"), space.person("ben@example.test")
    author, viewer = space.token("sa:skill-author"), space.token("sa:skill-reader", "viewer")
    next_round = time.monotonic()
    for round_ in range(ROUNDS):
        time.sleep(max(0.0, next_round - time.monotonic()))
        next_round = time.monotonic() + ROUND_INTERVAL_S
        name = space.name(f"race-{round_}")
        statuses = _raced(space, name, space.save(author, folder(name)), publisher, rejecter)
        rows = space.acts(ch_client, name)
        acts = [row["act"] for row in rows]
        assert [row["seq"] for row in rows] == list(range(1, len(rows) + 1)), rows
        # A publish wins either way: a reject of a published revision is refused, and a
        # rejected draft is still published.
        assert (acts, statuses) in (
            (["save", "publish"], (200, 409)),
            (["save", "reject", "publish"], (200, 200)),
        ), (round_, acts, statuses)
        got = space.ok("skill.get", viewer, name=name)
        assert (got["found"], got["revision"], got["state"]) == (True, 1, "published")
        assert got["approved_by"] == "human:ann@example.test"


def test_a_rejected_draft_and_an_archived_skill_are_read_as_such(
    space: Space, ch_client: Any
) -> None:
    name, reviewer = space.name(), space.person("reviewer@example.test")
    author, viewer = space.token("sa:skill-author"), space.token("sa:skill-reader", "viewer")
    saved = space.save(author, folder(name))

    def decide(**fields: Any) -> Any:
        return space.post("skill.decide", reviewer, name=name, **fields)

    # A field that is not the decision's is refused before anything is read.
    for fields in (
        {"decision": "publish", "revision": 1},
        {"decision": "reject", "revision": 1},
        {"decision": "archive", "revision": 1},
    ):
        assert decide(**fields).status_code == 422, fields
    unknown = {"decision": "reject", "note": "Not yet."}
    assert decide(**unknown, revision=2).status_code == 404
    missing = space.post("skill.decide", reviewer, name="never-saved", **unknown, revision=1)
    assert missing.status_code == 404 and missing.json() == decide(**unknown, revision=2).json()
    # Nothing is served, so there is nothing to archive.
    assert decide(decision="archive").status_code == 409

    rejected = decide(decision="reject", revision=1, note="Name the rollback tag.")
    assert rejected.status_code == 200, rejected.text
    assert rejected.json() == {
        "namespace": space.ns,
        "name": name,
        "decision": "reject",
        "revision": 1,
        "content_sha256": saved["content_sha256"],
        "state": "unpublished",
        "revision_state": "rejected",
        "published_revision": 0,
        "operations": [],
        "self_published": False,
        "dry_run": False,
    }
    assert decide(decision="reject", revision=1, note="Again.").json() == rejected.json()
    read = space.ok("skill.get", author, name=name, revision=1, history=True)
    assert (read["revision_state"], read["open_draft"]) == ("rejected", None)
    assert [(act["act"], act["note"]) for act in read["history"]] == [
        ("save", ""),
        ("reject", "Name the rollback tag."),
    ]
    assert space.ok("skill.get", viewer, name=name)["found"] is False

    assert space.publish(reviewer, name, saved).status_code == 200
    archived = decide(decision="archive", note="Replaced by the runbook.")
    assert archived.status_code == 200, archived.text
    assert archived.json() == {
        "namespace": space.ns,
        "name": name,
        "decision": "archive",
        "revision": 1,
        "content_sha256": saved["content_sha256"],
        "state": "archived",
        "revision_state": "withdrawn",
        "published_revision": 0,
        "operations": [],
        "self_published": False,
        "dry_run": False,
    }
    assert decide(decision="archive").json()["state"] == "archived"
    assert [row["act"] for row in space.acts(ch_client, name)] == [
        "save",
        "reject",
        "publish",
        "archive",
    ]
    # An archived skill reaches no reader below WRITER, by name or in a list.
    assert space.ok("skill.get", viewer, name=name)["found"] is False
    assert space.ok("skill.get", viewer, name=name, revision=1)["found"] is False
    assert space.ok("skill.list", viewer, kind="team", state="all")["total"] == 0
    assert space.ok("skill.get", author, name=name)["state"] == "archived"


def test_a_publish_answers_the_operations_the_save_stored(space: Space, ch_client: Any) -> None:
    name, reviewer = space.name(), space.person("reviewer@example.test")
    author = space.token("sa:skill-author")
    # One operation the server serves and one no build holds, both in code spans.
    body = "Save with `memory.set`, never with `memory.no_such_op`."
    saved = space.save(author, folder(name, body))
    stored = ch_client.query(
        "SELECT op_names FROM loom.skills WHERE org = {org:String} AND namespace = {ns:String} "
        "AND name = {name:String} AND act = 'save'",
        parameters={"org": space.org, "ns": space.ns, "name": name},
    ).result_rows
    assert [list(row[0]) for row in stored] == [["memory.set", "memory.no_such_op"]]

    published = space.publish(reviewer, name, saved)
    assert published.status_code == 200, published.text
    operations = published.json()["operations"]
    served, unserved = operations
    assert served == {
        "name": "memory.set",
        "kind": "op",
        "known": True,
        "required_role": "WRITER",
        "mcp": "tool",
        "toolsets": served["toolsets"],
        "path": "",
        "line": 0,
    }
    assert served["toolsets"]
    # A name the server does not serve is answered, and refused the publish nothing.
    assert unserved == {
        "name": "memory.no_such_op",
        "kind": "op",
        "known": False,
        "required_role": "",
        "mcp": "",
        "toolsets": [],
        "path": "",
        "line": 0,
    }
    assert published.json()["published_revision"] == 1
    # The report a read of the published revision answers, and a second publish too.
    assert space.ok("skill.get", author, name=name)["operations"] == operations
    again = space.publish(reviewer, name, saved)
    assert again.status_code == 200, again.text
    assert again.json()["operations"] == operations
    assert [row["act"] for row in space.acts(ch_client, name)] == ["save", "publish"]
