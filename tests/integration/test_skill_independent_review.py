"""Only an administrator signed in as a person publishes a skill revision: where the
namespace requires independent review, one who saved no part of it.

Over HTTP with minted tokens: check, save, decide, get. These tests fail when a service
account, a writer or a caller with no token publishes a draft, or under independent
review its author; when the author of a draft cannot publish it, or is not recorded as
publishing their own, where the review rule is off; when a dry run writes; when a
reader below WRITER is served a draft or anything but the published revision; when an
administrator publishes, under independent review, a draft that a token they minted or a
child of that token saved, before or after that token is revoked; when a draft no person saved is not
published by one administrator; when the folder `loom skill pull` writes for a
reader is not the published revision, or `loom skill status` calls it current after a
second publish; or when `skill.usage` counts a look as a fetch, misses a fetch the
ledger holds, or tells who fetched to a caller below ADMIN.

Runs against a real Control Plane + ClickHouse (LOOM_BASE_URL, LOOM_CH_*).
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import httpx
import jwt as pyjwt
import pytest

from server.settings import settings
from tests.integration._eventually import acl_change_adopted, wait_until
from tests.integration._resources import decides_as_single_user, require_independent_review
from tests.integration._skills import Space, folder, manifest_sha


@pytest.fixture
def space(control_plane_url: str) -> Space:
    return Space(control_plane_url, "skill-review")


def _audit_rows(ch_client: Any, space: Space) -> list[dict[str, Any]]:
    found = ch_client.query(
        "SELECT actor, subject FROM loom.audit_log WHERE org = {org:String} "
        "AND namespace = {ns:String} AND event_type = 'skill.decide' ORDER BY ts, row_hash",
        parameters={"org": space.org, "ns": space.ns},
    )
    return [{"actor": actor, **json.loads(subject)} for actor, subject in found.result_rows]


def test_publishing_a_skill_requires_an_independent_human_administrator(
    space: Space, ch_client: Any
) -> None:
    require_independent_review(ch_client, space.org, space.ns)
    name = space.name()
    files = folder(name)
    author = space.person("author@example.test", "writer")
    reviewer = space.person("reviewer@example.test")
    viewer = space.token("sa:skill-viewer", "viewer")

    checked = space.ok("skill.check", author, files=files)
    assert (checked["ok"], checked["content_sha256"]) == (True, manifest_sha(files))
    saved = space.save(author, files)
    assert saved["content_sha256"] == checked["content_sha256"]

    # A draft reaches no reader below WRITER.
    assert space.ok("skill.get", viewer, name=name)["found"] is False
    assert space.ok("skill.list", viewer, kind="team")["total"] == 0

    # A call with no token is no person, except on a single-user server only this machine
    # reaches, where it is the one user publishing (tests/unit/test_skill_decide.py).
    if not decides_as_single_user(space.base):
        anonymous = space.publish(None, name, saved)
        assert anonymous.status_code == (401 if settings.auth_required else 403), anonymous.text
    refusals = {
        # The op is an administrator's.
        "a writer": (author, ""),
        "a service account": (
            space.token("sa:skill-admin", "admin"),
            "This token is a service account's. Publishing needs an administrator signed in "
            "as a person.",
        ),
        # The author, signed in again as an administrator.
        "the author": (
            space.person("Author@Example.test"),
            "You contributed to this revision (author@example.test)",
        ),
    }
    for who, (bearer, says) in refusals.items():
        refused = space.publish(bearer, name, saved)
        assert refused.status_code == 403, (who, refused.text)
        assert says in refused.text, (who, refused.text)
    # The hash of other text is no approval of this one.
    stale = space.publish(reviewer, name, {**saved, "content_sha256": "0" * 64})
    assert stale.status_code == 409 and saved["content_sha256"] not in stale.text, stale.text
    assert [row["act"] for row in space.acts(ch_client, name)] == ["save"]
    assert _audit_rows(ch_client, space) == []

    published = space.publish(reviewer, name, saved)
    assert published.status_code == 200, published.text
    assert published.json() == {
        "namespace": space.ns,
        "name": name,
        "decision": "publish",
        "revision": 1,
        "content_sha256": saved["content_sha256"],
        "state": "published",
        "revision_state": "published",
        "published_revision": 1,
        # The draft's text names no operation.
        "operations": [],
        "self_published": False,
        "dry_run": False,
    }
    # The same decision again writes nothing and answers the same.
    assert space.publish(reviewer, name, saved).json() == published.json()
    rows = space.acts(ch_client, name)
    assert [(row["seq"], row["act"], row["revision"]) for row in rows] == [
        (1, "save", 1),
        (2, "publish", 1),
    ]
    assert rows[1]["actor"] == "human:reviewer@example.test"
    [recorded] = _audit_rows(ch_client, space)
    assert recorded == {
        "actor": "human:reviewer@example.test",
        "name": name,
        "revision": 1,
        "content_sha256": saved["content_sha256"],
        "decision": "publish",
        "author": "human:author@example.test",
        "contributors": ["author@example.test"],
        "note_sha256": recorded["note_sha256"],
        "note_chars": 0,
    }

    # A viewer reads the published revision, and who approved it.
    got = space.ok("skill.get", viewer, name=name)
    assert (got["found"], got["revision"], got["revision_state"]) == (True, 1, "published")
    assert (got["content"], got["unserved_content"]) == (files[0]["text"], "")
    assert (got["content_sha256"], got["state"]) == (saved["content_sha256"], "published")
    assert (got["author"], got["approved_by"]) == (
        "human:author@example.test",
        "human:reviewer@example.test",
    )
    assert got["published_at"] and got["open_draft"] is None
    [listed] = space.ok("skill.list", viewer, kind="team")["skills"]
    assert (listed["name"], listed["published_revision"], listed["latest_revision"]) == (name, 1, 1)


def _revoke(base: str, org: str, subject: str) -> None:
    from server.auth.jwt import mint_token

    operator = mint_token(
        subject="ops@example.com",
        org="ops",
        namespaces=["*"],
        roles=["platform_admin"],
        is_service_account=False,
    )
    revoked = httpx.post(
        f"{base}/v1/admin/revoke_subject",
        json={"org": org, "subject": subject, "reason": "skill review test"},
        headers={"Authorization": f"Bearer {operator}"},
        timeout=30.0,
    )
    assert revoked.status_code == 200, revoked.text


def test_under_independent_review_no_administrator_publishes_what_their_token_saved(
    space: Space, ch_client: Any
) -> None:
    require_independent_review(ch_client, space.org, space.ns)
    alice, bob = space.person("alice@example.test"), space.person("bob@example.test")
    # A token Alice minted, and a token minted from that one: both name her as creator,
    # and act within the grant she holds.
    space.ok("grants.create", alice, subject="alice@example.test", role="admin")
    acl_change_adopted()
    minted_subject = f"sa:alice-notes-{space.ns}"
    minted = space.token(minted_subject, creator="alice@example.test")
    claims = pyjwt.decode(minted, options={"verify_signature": False})
    child = space.token(
        f"sa:alice-notes-child-{space.ns}",
        creator="alice@example.test",
        parents=[claims["jti"]],
        parent_subjects=[minted_subject],
        parent_iats=[claims["iat"]],
    )
    first, second = space.name("minted"), space.name("child")
    drafts = {
        first: space.save(minted, folder(first)),
        second: space.save(child, folder(second)),
    }
    for name, saved in drafts.items():
        refused = space.publish(alice, name, saved)
        assert refused.status_code == 403, refused.text
        assert "You contributed to this revision (alice@example.test)" in refused.text

    # Revoking the token does not make its creator independent of what it saved.
    _revoke(space.base, space.org, minted_subject)
    deadline = time.monotonic() + 30
    while space.post("skill.list", minted, kind="team").status_code == 200:
        assert time.monotonic() < deadline, "the revoked token is still served"
        time.sleep(0.2)
    for name, saved in drafts.items():
        refused = space.publish(alice, name, saved)
        assert refused.status_code == 403, refused.text
        assert [row["act"] for row in space.acts(ch_client, name)] == ["save"]

    for name, saved in drafts.items():
        published = space.publish(bob, name, saved)
        assert published.status_code == 200, published.text
        assert published.json()["published_revision"] == 1
        assert [(row["act"], row["actor"]) for row in space.acts(ch_client, name)][1:] == [
            ("publish", "human:bob@example.test")
        ]


def test_where_the_rule_is_off_the_author_publishes_their_own_draft(
    space: Space, ch_client: Any
) -> None:
    """Fails when the author, an administrator signed in as a person, cannot publish
    their draft in a namespace whose review rule is off, when a dry run of it writes, or
    when the publish is not recorded as their own; or when a service account that
    administers the namespace publishes it there."""
    name = space.name()
    author = space.person("author@example.test")
    saved = space.save(author, folder(name))
    robot = space.publish(space.token("sa:skill-admin", "admin"), name, saved)
    assert robot.status_code == 403, robot.text

    fields = {"revision": saved["revision"], "approved_sha256": saved["content_sha256"]}
    plan = space.ok("skill.decide", author, name=name, decision="publish", dry_run=True, **fields)
    assert (plan["dry_run"], plan["self_published"], plan["state"]) == (True, True, "published")
    assert [row["act"] for row in space.acts(ch_client, name)] == ["save"]
    assert _audit_rows(ch_client, space) == []

    published = space.publish(author, name, saved)
    assert published.status_code == 200, published.text
    answer = published.json()
    assert (answer["state"], answer["self_published"], answer["dry_run"]) == (
        "published",
        True,
        False,
    )
    assert [row["act"] for row in space.acts(ch_client, name)] == ["save", "publish"]
    [recorded] = _audit_rows(ch_client, space)
    assert (recorded["actor"], recorded["contributors"], recorded["self_published"]) == (
        "human:author@example.test",
        ["author@example.test"],
        True,
    )


def test_one_administrator_publishes_a_draft_no_person_saved(space: Space) -> None:
    name = space.name()
    saved = space.save(space.token("sa:importer"), folder(name))
    got = space.ok("skill.get", space.token("sa:importer"), name=name, revision=1)
    assert got["contributors"] == ["sa:importer"]
    published = space.publish(space.person("carol@example.test"), name, saved)
    assert published.status_code == 200, published.text
    assert (published.json()["state"], published.json()["published_revision"]) == ("published", 1)


def test_a_reader_pulls_the_published_revision_and_status_follows_the_server(
    space: Space,
    ch_client: Any,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from loom import cli
    from loom.skills import LOCK_FILE, NAMESPACE_TOKEN

    name = space.name()
    author, reviewer = space.token("sa:skill-author"), space.person("reviewer@example.test")
    files = folder(name, f"Save the tag to {NAMESPACE_TOKEN}.")
    first = space.save(author, files)
    assert space.publish(reviewer, name, first).status_code == 200

    monkeypatch.setenv("LOOM_API_KEY", space.token("sa:skill-reader", "viewer"))
    monkeypatch.delenv("LOOM_PROFILE", raising=False)
    monkeypatch.setattr("loom.credentials.CREDENTIALS_FILE", tmp_path / "credentials")
    to = tmp_path / "skills"
    to.mkdir()
    skill, scope = f"{space.ns}/{name}", ["--org", space.org, "--server", space.base]
    capsys.readouterr()

    # The reader pulls the published revision: the files as reviewed, the token named.
    assert cli.main(["skill", "pull", skill, "--to", str(to), *scope]) == 0
    written = files[0]["text"].replace(NAMESPACE_TOKEN, space.ns)
    assert (to / name / "SKILL.md").read_text("utf-8") == written
    lock = json.loads((to / name / LOCK_FILE).read_text("utf-8"))
    assert lock == {
        "format": 1,
        "server": space.base.rstrip("/"),
        "namespace": space.ns,
        "name": name,
        "revision": 1,
        "content_sha256": first["content_sha256"],
        "written_sha256": manifest_sha([{"path": "SKILL.md", "text": written}]),
        "token_replaced": True,
        "revision_state": "published",
    }
    # A folder's reader gets no notice, so the command prints the server's.
    assert "may not write to it" in capsys.readouterr().out
    # The pull is a fetch of the skill; a status reads no text and leaves no receipt.
    served = [(1, first["content_sha256"], "skill.get")]
    assert space.receipts(ch_client, name, 1) == served

    assert cli.main(["skill", "status", str(to), *scope]) == 0
    assert f"{skill} revision 1  unchanged, current" in capsys.readouterr().out

    second = space.save(
        author, folder(name, "Roll back with the tag before last."), expected_revision=1
    )
    assert space.publish(reviewer, name, second).status_code == 200
    assert cli.main(["skill", "status", str(to), *scope]) == 1
    out = capsys.readouterr().out
    assert f"{skill} revision 1  unchanged, behind: revision 2 is published" in out
    assert f"loom skill pull {skill} --to {to}" in out

    # The command status printed writes the published revision over the copy.
    assert cli.main(["skill", "pull", skill, "--to", str(to), *scope]) == 0
    assert json.loads((to / name / LOCK_FILE).read_text("utf-8"))["revision"] == 2
    # Each pull left one receipt and no status left any: one a status left is queued
    # before the second pull's, so it would be in this list. A receipt's time is in
    # whole seconds and the two pulls can share one, so they are compared by revision.
    fetched = sorted(space.receipts(ch_client, name, 2))
    assert fetched == [*served, (2, second["content_sha256"], "skill.get")]
    assert cli.main(["skill", "status", str(to), *scope]) == 0
    # An archived skill is not listed to a reader: the copy stays, and status says so.
    space.ok("skill.decide", reviewer, name=name, decision="archive")
    capsys.readouterr()
    assert cli.main(["skill", "status", str(to), *scope]) == 1
    assert f"{skill} revision 2  unchanged, no longer served" in capsys.readouterr().out
    assert (to / name / "SKILL.md").is_file()


def test_a_fetch_is_counted_once_it_is_flushed(
    space: Space,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A viewer's read of a published skill appears in `fetches` once the ledger holds
    its row, and the command's `show` appears only in `inspector_fetches`. A writer's
    read of the draft before it was published is no fetch, and who fetched is told to
    an administrator alone."""
    from loom import cli

    name = space.name()
    author, reviewer = space.token("sa:skill-author"), space.person("reviewer@example.test")
    reader = space.token("sa:skill-reader", "viewer")
    saved = space.save(author, folder(name))
    # The author reads the draft: the hash is not published yet, so this is no fetch.
    assert space.ok("skill.get", author, name=name, revision=1)["revision_state"] == "draft"
    assert space.publish(reviewer, name, saved).status_code == 200
    # A publish is recorded in whole seconds, and a fetch counts from the next one.
    time.sleep(1.1)

    # The reader fetches twice in one session, then looks with the command.
    for _ in range(2):
        got = space.ok("skill.get", reader, name=name, session_id="usage-session")
        assert got["content_sha256"] == saved["content_sha256"]
    monkeypatch.setenv("LOOM_API_KEY", reader)
    monkeypatch.delenv("LOOM_PROFILE", raising=False)
    monkeypatch.setattr("loom.credentials.CREDENTIALS_FILE", tmp_path / "credentials")
    skill, scope = f"{space.ns}/{name}", ["--org", space.org, "--server", space.base]
    assert cli.main(["skill", "show", skill, *scope]) == 0
    capsys.readouterr()

    def counted() -> dict[str, Any] | None:
        [reported] = space.ok("skill.usage", reader, name=name)["skills"]
        fetches = reported["fetches"]
        flushed = fetches and fetches[0]["sessions"] and fetches[0]["inspector_fetches"]
        return reported if flushed else None

    reported = wait_until(counted, max_wait=30, interval=0.5, description="the ledger to flush")
    [fetched] = reported["fetches"]
    assert fetched["last_at"] is not None
    assert {k: v for k, v in fetched.items() if k != "last_at"} == {
        "revision": 1,
        "content_sha256": saved["content_sha256"],
        "sessions": 1,
        "subjects": 1,
        "inspector_fetches": 1,
    }
    assert (reported["published_revision"], reported["stale"], reported["subjects"]) == (1, [], [])
    assert reported["statement"] == (
        "Revision 1 was fetched by at least 1 session of at least 1 principal in the last 30 days."
    )

    # The command prints the server's sentences.
    assert cli.main(["skill", "usage", skill, *scope]) == 0
    out = capsys.readouterr().out
    assert reported["statement"] in out and "Counts cover the last 30 days" in out

    # Who fetched is an administrator's to read: the reader and the author are refused.
    for token in (reader, author):
        refused = space.post("skill.usage", token, name=name, by_subject=True)
        assert refused.status_code == 403, refused.text
        assert "sa:skill-reader" not in refused.text
    [named] = space.ok("skill.usage", reviewer, name=name, by_subject=True)["skills"]
    who = {(s["subject"], s["revision"], s["transport"], s["consumer"]) for s in named["subjects"]}
    assert who == {
        ("sa:skill-reader", 1, "http", "service-account"),
        ("sa:skill-reader", 1, "http", "loom-cli-inspect"),
    }
