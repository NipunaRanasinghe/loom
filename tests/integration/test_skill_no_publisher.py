"""A draft's answer says when no admin grant of its namespace names someone who may
publish it, and when the caller may publish it themselves.

Over HTTP against a server that requires sign-in, started here, with minted tokens and
grants made through `grants.create`. These tests fail when, under independent review,
the author's own admin grant, under any case, counts as another administrator; when an
author who administers the namespace is not told they may publish their draft where the
review rule is off; when `skill.get` still answers the code
after a second administrator holds a grant; when the code keeps an administrator whose
token carries the role from publishing; or when a reader below WRITER is answered it.

Runs against a real Control Plane + ClickHouse (LOOM_CH_*).
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

from tests.integration._eventually import acl_change_adopted
from tests.integration._resources import require_independent_review
from tests.integration._skills import Space, folder
from tests.integration._spawn import loom_server

pytestmark = pytest.mark.slow

AUTHOR = "author@example.test"
NO_OTHER_ADMIN = "no_other_admin"


@pytest.fixture(scope="module")
def base() -> Iterator[str]:
    with loom_server("skill-no-publisher", {"LOOM_AUTH_REQUIRED": "true"}) as url:
        yield url


@pytest.fixture
def space(base: str) -> Space:
    return Space(base, "skill-no-publisher")


def _grant_admin(space: Space, subject: str) -> None:
    """An admin grant on the space's namespace, made by an administrator whose token
    carries the role and who holds no grant."""
    boss = space.person("boss@example.test")
    space.ok("grants.create", boss, subject=subject, role="admin")
    acl_change_adopted()


def _draft(space: Space, name: str, revision: int = 1) -> dict[str, Any]:
    """The draft as a writer of the namespace reads it."""
    writer = space.person("writer@example.test", "writer")
    got = space.ok("skill.get", writer, name=name, revision=revision)
    assert (got["found"], got["revision_state"]) == (True, "draft"), got
    return got


def test_save_answers_no_other_admin_for_a_sole_administrator(space: Space, ch_client: Any) -> None:
    require_independent_review(ch_client, space.org, space.ns)
    name = space.name()
    author = space.person(AUTHOR, "writer")
    # No admin grant at all: nobody the grants name may publish.
    first = space.save(author, folder(name))
    assert first["no_publisher"] == NO_OTHER_ADMIN, first
    # The author's own grant, spelled in another case, is no other administrator.
    _grant_admin(space, "Author@Example.test")
    second = space.save(author, folder(name, body="A second cut."), expected_revision=1)
    assert (second["revision"], second["no_publisher"]) == (2, NO_OTHER_ADMIN), second
    assert _draft(space, name, 2)["no_publisher"] == NO_OTHER_ADMIN
    # The same files again write nothing, and a save that wrote nothing answers no code.
    same = space.ok(
        "skill.save", author, files=folder(name, body="A second cut."), expected_revision=2
    )
    assert (same["written"], same["no_publisher"]) == (False, ""), same


def test_code_goes_when_a_second_admin_is_granted(space: Space, ch_client: Any) -> None:
    require_independent_review(ch_client, space.org, space.ns)
    name = space.name()
    _grant_admin(space, AUTHOR)
    saved = space.save(space.person(AUTHOR, "writer"), folder(name))
    assert saved["no_publisher"] == NO_OTHER_ADMIN, saved
    assert _draft(space, name)["no_publisher"] == NO_OTHER_ADMIN
    _grant_admin(space, "reviewer@example.test")
    assert _draft(space, name)["no_publisher"] == ""
    # The next draft is saved with a second administrator in place.
    again = space.save(
        space.person(AUTHOR, "writer"), folder(name, body="A second cut."), expected_revision=1
    )
    assert again["no_publisher"] == "", again


def test_a_sole_administrator_publishes_their_own_draft_where_the_rule_is_off(
    space: Space,
) -> None:
    """Fails when the author, who administers the namespace by a grant, is answered a
    code, or is not told they may publish it, where the review rule is off; or when the
    publish that follows is refused or not recorded as their own."""
    name = space.name()
    _grant_admin(space, AUTHOR)
    author = space.person(AUTHOR, "writer")
    saved = space.save(author, folder(name))
    assert (saved["no_publisher"], saved["self_publish"]) == ("", True), saved
    got = space.ok("skill.get", author, name=name, revision=1)
    assert (got["no_publisher"], got["self_publish"]) == ("", True), got
    published = space.publish(author, name, saved)
    assert published.status_code == 200, published.text
    assert published.json()["self_published"] is True


def test_a_claim_administrator_publishes_while_the_code_is_answered(space: Space) -> None:
    """The code reads grants only: an administrator whose token carries the role holds
    none, so the code is answered and the publish still lands."""
    name = space.name()
    saved = space.save(space.person(AUTHOR, "writer"), folder(name))
    assert saved["no_publisher"] == NO_OTHER_ADMIN, saved
    assert _draft(space, name)["no_publisher"] == NO_OTHER_ADMIN
    published = space.publish(space.person("reviewer@example.test"), name, saved)
    assert published.status_code == 200, published.text
    assert published.json()["revision_state"] == "published"
    # A published revision waits for nobody.
    got = space.ok("skill.get", space.person("writer@example.test", "writer"), name=name)
    assert (got["revision_state"], got["no_publisher"]) == ("published", "")


def test_a_reader_below_writer_is_never_answered_the_code(space: Space) -> None:
    name = space.name()
    saved = space.save(space.person(AUTHOR, "writer"), folder(name))
    assert saved["no_publisher"] == NO_OTHER_ADMIN, saved
    viewer = space.token("sa:skill-viewer", "viewer")
    for fields in ({}, {"revision": 1}):
        hidden = space.ok("skill.get", viewer, name=name, **fields)
        assert (hidden["found"], hidden["no_publisher"]) == (False, ""), hidden
    assert space.publish(space.person("reviewer@example.test"), name, saved).status_code == 200
    served = space.ok("skill.get", viewer, name=name)
    assert (served["found"], served["no_publisher"]) == (True, ""), served
