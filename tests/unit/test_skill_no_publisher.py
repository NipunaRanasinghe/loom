"""A draft's answer says who may publish it, as far as the server can see.

`no_publisher` on `skill.save`, `skill.fork` and `skill.get` is `sign_in_off` on a
server without sign-in that has no single user, `no_other_admin` when the caller may not
publish it and no live admin grant of the namespace names someone else who may (other
than the draft's contributors where the review rule is on, other than the caller where
it is off), and empty otherwise. `self_publish` says the caller may publish it although
they contributed to it; a save also names `publishers` and says it all in `next`. It is
a hint: it is computed only for a draft, after the namespace's claim is released, and a
read that fails leaves the answer without it. Each test says in its docstring which
defect fails it.
"""

from __future__ import annotations

import dataclasses
from typing import Any

import pytest

from server.auth.jwt import AuthInfo
from server.identity.api.models_skills import SkillGetInput, SkillGetOutput, SkillSaveOutput
from server.identity.app.skill_fork import handle_skill_fork
from server.identity.app.skill_save import handle_skill_save
from server.identity.app.skills import handle_skill_get
from server.identity.domain.skill_decide import (
    NO_OTHER_ADMIN,
    SIGN_IN_OFF,
    draft_next,
    no_publisher,
)
from tests.unit import single_user, skill_store
from tests.unit.principals import NAMESPACE, ORG, acting_as, principal
from tests.unit.skill_store import ORIGINAL, Skills, folder, fork_input, save_input

BOTH = (NAMESPACE, ORIGINAL)
ALICE = principal("writer", subject="alice@example.com", service_account=False, namespaces=BOTH)
BOB = principal("writer", subject="bob@example.com", service_account=False)
# A token Alice minted for a job: its subject is the job's, its creator is Alice.
JOB = principal("writer", subject="sa:nightly", creator="Alice@Example.com")
VIEWER = principal("viewer", subject="vera@example.com", service_account=False)
NAME = "deploy-notes"


@pytest.fixture()
def store(monkeypatch: pytest.MonkeyPatch) -> Skills:
    return skill_store.install(monkeypatch)


async def _save(auth: AuthInfo | None, body: str = "one", expected: int = 0) -> SkillSaveOutput:
    with acting_as(auth):
        return await handle_skill_save(save_input(folder(body=body), expected))


async def _get(auth: AuthInfo | None, revision: int = 0, **fields: Any) -> SkillGetOutput:
    with acting_as(auth):
        return await handle_skill_get(
            SkillGetInput(org=ORG, namespace=NAMESPACE, name=NAME, revision=revision, **fields)
        )


def test_no_publisher_is_pure_and_total() -> None:
    """Fails when sign-in off answers anything but its code whatever the count, when a
    count of 0 with sign-in answers no code, or when one other grant still answers
    one."""
    assert [no_publisher(False, n) for n in (0, 1, 7)] == [SIGN_IN_OFF] * 3
    assert no_publisher(True, 0) == NO_OTHER_ADMIN
    assert [no_publisher(True, n) for n in (1, 7)] == ["", ""]
    assert (SIGN_IN_OFF, NO_OTHER_ADMIN) == ("sign_in_off", "no_other_admin")


async def test_save_answers_sign_in_off_without_sign_in(
    store: Skills, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the code is empty on a server without sign-in that others reach, or
    when a grants statement is issued there."""
    single_user.serve(monkeypatch, bind_host="0.0.0.0")
    out = await _save(ALICE)
    assert (out.written, out.no_publisher) == (True, SIGN_IN_OFF)
    assert (await _get(ALICE, 1)).no_publisher == SIGN_IN_OFF
    assert store.admins_asked == []


async def test_the_single_user_of_a_local_server_is_answered_no_code(
    store: Skills, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the one user of a server only this machine reaches, who publishes its
    own drafts, is told that nobody can or is not told they may, when a caller with a
    token, who is not that user, is told they may, or when a grant is read for it."""
    single_user.serve(monkeypatch)
    out = await _save(ALICE)
    assert (out.written, out.no_publisher, out.self_publish) == (True, "", False)
    assert (await _get(ALICE, 1)).no_publisher == ""
    with single_user.from_peer():
        you = await _save(None, "two", 1)
        assert (you.written, you.no_publisher, you.self_publish) == (True, "", True)
        assert (await _get(None, 2)).self_publish
    # Outside the HTTP op transport, as over an agent's tool connection, they may not.
    assert not (await _get(None, 2)).self_publish
    assert store.admins_asked == []


async def test_the_count_excludes_the_revisions_contributors_whatever_their_case(
    store: Skills,
) -> None:
    """Fails when, under the review rule, the author's own grant, or the grant of the
    principal that created the author's token, counts as another administrator, or when
    the count is asked to leave out anyone but the written row's contributors."""
    store.review_rule = "independent"
    store.admins = ["SA:Nightly", "alice@example.com"]
    out = await _save(JOB)
    assert (out.written, out.no_publisher) == (True, NO_OTHER_ADMIN)
    assert store.admins_asked == [(("sa:nightly", "Alice@Example.com"), False)]
    # Bob saves on top of the job's draft: the draft has three contributors, and the
    # count leaves out all of them.
    store.admins.append("Bob@example.com")
    again = await _save(BOB, "two", 1)
    assert (again.written, again.no_publisher) == (True, NO_OTHER_ADMIN)
    assert store.admins_asked[-1][0] == ("sa:nightly", "Alice@Example.com", "bob@example.com")
    store.admins.append("carol@example.com")
    assert (await _get(BOB, 2)).no_publisher == ""


async def test_get_of_a_draft_answers_the_code_to_its_writer(store: Skills) -> None:
    """Fails when, under the review rule, a writer's read of a draft carries no code
    while only its author holds an admin grant, when the code stays once another
    administrator holds one, or when a reader below writer is answered the draft or a
    count is made for it."""
    store.review_rule = "independent"
    store.admins = ["alice@example.com"]
    await _save(ALICE)
    asked = len(store.admins_asked)
    got = await _get(BOB, 1)
    assert (got.revision_state, got.no_publisher) == ("draft", NO_OTHER_ADMIN)
    assert store.admins_asked[asked:] == [(("alice@example.com",), False)]
    store.admins.append("bob@example.com")
    assert (await _get(BOB, 1)).no_publisher == ""
    asked = len(store.admins_asked)
    hidden = await _get(VIEWER, 1)
    assert (hidden.found, hidden.no_publisher) == (False, "")
    assert store.admins_asked[asked:] == []


async def test_get_of_a_published_revision_reads_no_grants(store: Skills) -> None:
    """Fails when the count runs on a session's fetch of the published revision, on a
    rejected revision, on an answer with no revision or on a built-in."""
    first = await _save(ALICE)
    store.add(NAME, 2, "publish", 1, first.content_sha256)
    second = await _save(ALICE, "two", 1)
    store.add(NAME, 4, "reject", 2, second.content_sha256)
    asked = len(store.admins_asked)
    for auth, revision in ((VIEWER, 0), (ALICE, 1), (ALICE, 2), (ALICE, 0)):
        got = await _get(auth, revision)
        assert (got.found, got.no_publisher) == (True, ""), (auth.subject, revision)
    assert (await _get(ALICE, 2)).revision_state == "rejected"
    store.rows.clear()
    await _save(ALICE)
    asked_after_save = len(store.admins_asked)
    # Nothing is published and no revision is named: the skill, and no revision.
    bare = await _get(ALICE)
    assert (bare.found, bare.revision, bare.no_publisher) == (True, 0, "")
    assert (await _get(ALICE, kind="builtin")).no_publisher == ""
    assert asked_after_save == asked + 1 and len(store.admins_asked) == asked_after_save


async def test_the_count_runs_after_the_lease_is_released(store: Skills) -> None:
    """Fails when the grants statement is issued while the namespace's claim is held,
    where it would keep the next writer waiting."""
    out = await _save(ALICE)
    assert out.written and store.claims
    assert store.admins_asked == [(("alice@example.com",), False)]


async def test_a_save_that_wrote_nothing_answers_no_code(store: Skills) -> None:
    """Fails when unchanged files, a conflict or a refused folder answers a code or
    reads a grant: the hint is of the draft a call wrote."""
    await _save(ALICE)
    asked = len(store.admins_asked)
    unchanged = await _save(ALICE, "one", 1)
    conflict = await _save(BOB, "two", 0)
    with acting_as(ALICE):
        refused = await handle_skill_save(save_input(folder(name="Not A Name"), 0))
    assert (unchanged.written, unchanged.conflict, unchanged.refusals) == (False, False, [])
    assert (conflict.written, conflict.conflict) == (False, True)
    assert not refused.written and refused.refusals
    assert [o.no_publisher for o in (unchanged, conflict, refused)] == ["", "", ""]
    assert len(store.admins_asked) == asked


async def test_a_fork_answers_the_code_as_a_save_does(store: Skills) -> None:
    """Fails when a fork that wrote a draft answers no code, when its count leaves out
    anyone but the fork's own contributors, or when a fork that wrote nothing answers
    one."""
    store.original(folder(), contributors=["olga@example.com"])
    store.admins = ["alice@example.com"]
    with acting_as(ALICE):
        out = await handle_skill_fork(fork_input(NAME))
    assert (out.written, out.no_publisher) == (True, NO_OTHER_ADMIN)
    assert store.admins_asked == [(("alice@example.com",), False)]
    with acting_as(ALICE):
        same = await handle_skill_fork(fork_input(NAME, 1))
    assert (same.written, same.no_publisher) == (False, "")
    assert len(store.admins_asked) == 1
    # The original's contributor saved no part of the fork: her grant clears the code.
    store.admins.append("olga@example.com")
    assert (await _get(ALICE, 1)).no_publisher == ""


async def test_save_is_answered_written_when_the_grants_read_fails(store: Skills) -> None:
    """Fails when a save whose row is written answers an error because the grants could
    not be read, or answers a code it did not compute."""
    store.admins_fail = True
    out = await _save(ALICE)
    assert (out.written, out.revision, out.revision_state, out.no_publisher) == (
        True,
        1,
        "draft",
        "",
    )
    assert [row["act"] for row in store.rows] == ["save"]
    assert len(store.admins_asked) == 1


async def test_get_is_answered_when_the_grants_read_fails(store: Skills) -> None:
    """Fails when a read of a draft answers an error, or a code, because the grants
    could not be read."""
    await _save(ALICE)
    store.admins_fail = True
    got = await _get(ALICE, 1)
    assert (got.found, got.revision_state, got.no_publisher) == (True, "draft", "")
    assert got.unserved_content


ADA = principal("admin", subject="ada@example.com", service_account=False)
TOM = "tom@example.com"


async def test_an_administrator_publishes_their_own_draft_where_the_rule_is_off(
    store: Skills,
) -> None:
    """Fails when a person who administers the namespace saves a draft while its review
    rule is off and is not told they may publish it themselves, is answered a code, or
    is named among the other publishers; or when a writer who cannot publish reads that
    they may. Signed in through another client, whose own publish that call is refused,
    Ada is still told she may: she publishes it signed in as herself."""
    store.admins = ["ada@example.com", TOM]
    out = await _save(ADA)
    assert (out.no_publisher, out.self_publish, out.publishers) == ("", True, [TOM])
    assert out.next == (
        "The draft is not served until it is published. You may publish it yourself from "
        "the dashboard, the CLI or an SDK; an agent's tool connection does not publish."
    )
    assert store.admins_asked[-1][0] == ("ada@example.com",)
    got = await _get(ADA, 1)
    assert (got.no_publisher, got.self_publish) == ("", True)
    got = await _get(BOB, 1)
    assert (got.no_publisher, got.self_publish) == ("", False)
    elsewhere = dataclasses.replace(ADA, session_id="another-client", first_party=False)
    assert (await _get(elsewhere, 1)).self_publish


async def test_a_sole_administrator_on_another_clients_sign_in_is_told_to_publish_it(
    store: Skills,
) -> None:
    """Fails when the one administrator of a namespace whose rule is off, saving through
    another client's sign-in, is told to grant a second person; or when the sentence an
    agent's tool connection reads tells the agent it may publish the draft."""
    from server.observability import invocation

    store.admins = ["ada@example.com"]
    elsewhere = dataclasses.replace(ADA, session_id="another-client", first_party=False)
    with invocation.bind({"transport": "mcp"}):
        out = await _save(elsewhere)
    assert (out.no_publisher, out.self_publish, out.publishers) == ("", True, [])
    assert out.next == (
        "The draft is not served until it is published. The person whose token saved it "
        "may publish it themselves, from the dashboard, the CLI or an SDK, after reading "
        "it: tell them, and do not publish it for them."
    )


async def test_under_the_rule_the_author_is_told_who_else_publishes(store: Skills) -> None:
    """Fails when, under the review rule, an administrator who saved a draft is told
    they may publish it, or is not named the other administrators who may."""
    store.review_rule = "independent"
    store.admins = ["ada@example.com", TOM, "carol@example.com"]
    out = await _save(ADA)
    assert (out.no_publisher, out.self_publish) == ("", False)
    assert out.publishers == ["carol@example.com", TOM]
    assert out.next.endswith(
        "carol@example.com or tom@example.com can publish it from the dashboard, the CLI or "
        "an SDK; an agent's tool connection does not publish."
    )
    store.admins = ["ada@example.com"]
    alone = await _save(ADA, "two", 1)
    assert (alone.no_publisher, alone.publishers) == (NO_OTHER_ADMIN, [])
    assert f"No other administrator of {NAMESPACE} holds a grant" in alone.next


async def test_a_reader_who_may_publish_is_answered_no_code(store: Skills) -> None:
    """Fails when an independent administrator whose role no grant holds reads a draft
    and is told nobody may publish it."""
    store.review_rule = "independent"
    store.admins = []
    await _save(BOB)
    assert (await _get(ADA, 1)).no_publisher == ""
    assert (await _get(BOB, 1)).no_publisher == NO_OTHER_ADMIN


async def test_an_unread_rule_names_the_fewest_publishers(store: Skills) -> None:
    """Fails when a review rule that could not be read fails the save, or lets the
    author read that they may publish their own draft."""
    store.rule_fails = True
    store.admins = ["ada@example.com"]
    out = await _save(ADA)
    assert out.written and (out.no_publisher, out.self_publish) == (NO_OTHER_ADMIN, False)


def test_the_next_sentence_names_up_to_three_and_says_when_there_are_more() -> None:
    """Fails when the sentence lists the names in another form, drops the hint that more
    administrators may publish, or says anything but that nobody can on a server without
    sign-in."""

    def said(**hint: object) -> str:
        fields: dict[str, object] = {
            "code": "",
            "self_publish": False,
            "publishers": [],
            "more": False,
            **hint,
        }
        return draft_next("team", **fields)  # type: ignore[arg-type]

    assert " tom can publish it " in said(publishers=["tom"])
    assert " a, b or c can publish it " in said(publishers=["a", "b", "c"])
    assert " a, b, c or another administrator of team can publish it " in said(
        publishers=["a", "b", "c"], more=True
    )
    assert said(code=SIGN_IN_OFF) == (
        "The draft is not served, and nobody can publish it: the server runs without "
        "sign-in, so no caller is a person."
    )
    assert said().endswith(
        " An administrator of team publishes it from the dashboard, "
        "the CLI or an SDK; an agent's tool connection does not publish."
    )
