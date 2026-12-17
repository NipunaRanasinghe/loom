"""skill.save refuses, before it reads a skill, what must never be stored.

A token bound to one end user, a namespace that is not a memory namespace, a fleet
with a replica that could not erase a skill, and a note or a source over its bound or
breaking a content rule. These tests fail when any of them reaches the insert, when a
refusal quotes the value it refuses, or when a busy claim writes. A source's `repo` is
stored and answered as a repository reference is read: without the user info of a URL.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from server.core.errors import OverloadedError, ValidationError
from server.identity.api.models_skills import SkillGetInput
from server.identity.app import skill_save, skills
from server.identity.app.skill_save import handle_skill_save
from server.identity.domain import skill_drafts
from tests.unit import skill_store
from tests.unit.principals import NAMESPACE, ORG, acting_as, principal
from tests.unit.skill_store import Skills, folder, save_input

ALICE = principal("writer", subject="alice@example.com", service_account=False)
# A string the secret rule refuses, assembled so that this file holds no such line.
SECRET = "aws_access_key_id = " + "AKIA" + "IOSFODNN7EXAMPLE"[::-1]
# A made-up token of a forge's shape, assembled the same way.
TOKEN = "gh" + "p_" + "a1B2c3D4e5F6" * 3
NAMED = "https://git.example/acme/api.git"


@pytest.fixture()
def store(monkeypatch: pytest.MonkeyPatch) -> Skills:
    store = skill_store.install(monkeypatch)
    # A sentinel row: "nothing written" is then a table that still holds one row.
    store.add("kept", 1, "save", 1, "a" * 64)
    return store


def _untouched(store: Skills) -> bool:
    return [r["name"] for r in store.rows] == ["kept"] and store.claims == []


async def test_a_token_bound_to_one_end_user_is_refused(store: Skills) -> None:
    bound = principal("writer", subject="alice@example.com", read_user_id="user-7")
    with acting_as(bound), pytest.raises(ValidationError, match="bound to one end user"):
        await handle_skill_save(save_input(folder()))
    assert _untouched(store) and store.fleet_asked == []


@pytest.mark.parametrize(
    ("namespace", "kinds", "names"),
    [
        ("col-handbook", {}, "a collection"),
        ("col-me-alice", {}, "a collection"),
        ("repo-loom", {"repo-loom": "code"}, "'code'"),
        ("qa-suite", {"qa-suite": "qa"}, "'qa'"),
    ],
)
async def test_a_namespace_that_is_not_a_memory_namespace_is_refused(
    store: Skills, namespace: str, kinds: dict[str, str], names: str
) -> None:
    store.kinds = kinds
    input = save_input(folder()).model_copy(update={"namespace": namespace})
    with acting_as(ALICE), pytest.raises(ValidationError, match=names):
        await handle_skill_save(input)
    assert _untouched(store) and store.fleet_asked == []


async def test_a_namespace_with_no_kind_row_is_a_memory_namespace(store: Skills) -> None:
    store.kinds = {"other": "code"}
    with acting_as(ALICE):
        assert (await handle_skill_save(save_input(folder()))).written


async def test_a_pending_fleet_is_refused_with_a_retry(store: Skills) -> None:
    store.fleet = False
    with acting_as(ALICE), pytest.raises(OverloadedError) as refused:
        await handle_skill_save(save_input(folder()))
    assert refused.value.to_detail()["retry_after_s"] == 30
    assert store.fleet_asked == [skill_save.SKILLS_MIGRATION]
    assert _untouched(store)


@pytest.mark.parametrize(
    ("fields", "names"),
    [
        ({"note": "n" * (skill_drafts.NOTE_CHARS_MAX + 1)}, "note is over 500 characters"),
        (
            {"source": {"repo": "r" * (skill_drafts.SOURCE_CHARS_MAX + 1)}},
            "source.repo is over 512 characters",
        ),
        ({"source": {"path": "p" * 513}}, "source.path is over 512 characters"),
        ({"source": {"commit": "c" * 513}}, "source.commit is over 512 characters"),
        ({"note": "see \U000e0041 here"}, "note holds a character that hides"),
        ({"source": {"path": "skills/‮deploy"}}, "source.path holds a character that hides"),
        ({"note": SECRET}, "note reads as a credential"),
        ({"source": {"repo": SECRET}}, "source.repo reads as a credential"),
    ],
)
async def test_a_note_or_a_source_over_its_bound_or_breaking_a_rule_is_refused_by_name(
    store: Skills, fields: dict[str, Any], names: str
) -> None:
    with acting_as(ALICE), pytest.raises(ValidationError, match=names) as refused:
        await handle_skill_save(save_input(folder(), **fields))
    # The refusal names the field and never quotes what it held.
    values = [fields.get("note", ""), *fields.get("source", {}).values()]
    assert all(value not in str(refused.value) for value in values if value)
    assert _untouched(store) and store.fleet_asked == []


async def test_a_note_and_a_source_at_their_bounds_are_stored(store: Skills) -> None:
    source = {"repo": "r" * 512, "path": "skills/deploy-notes", "commit": "c" * 40}
    with acting_as(ALICE):
        out = await handle_skill_save(save_input(folder(), note="n" * 500, source=source))
    assert out.written
    row = store.rows[-1]
    assert row["note"] == "n" * 500
    assert json.loads(row["origin"]) == {"source": source}


@pytest.mark.parametrize(
    "sent",
    [
        "https://ci:made-up@git.example/acme/api.git",
        f"https://x-access-token:{TOKEN}@git.example/acme/api.git",
        "https://git.example/acme/\U000e0041api.git",
    ],
    ids=["user-and-password", "token-shaped-user-info", "tag-character"],
)
async def test_a_source_repo_is_stored_and_answered_as_read(store: Skills, sent: str) -> None:
    """Fails when the stored origin or the answer of `skill.get` holds the user info of
    the source's URL, whatever its shape, or a character that renders as nothing."""
    with acting_as(ALICE):
        out = await handle_skill_save(save_input(folder(), source={"repo": sent}))
        got = await skills.handle_skill_get(
            SkillGetInput(org=ORG, namespace=NAMESPACE, name=out.name, revision=out.revision)
        )
    assert out.written
    assert json.loads(store.rows[-1]["origin"])["source"]["repo"] == NAMED
    assert got.origin.source.repo == NAMED


async def test_a_stored_source_repo_with_user_info_is_answered_without_it(store: Skills) -> None:
    """Fails when `skill.get` answers the user info a stored row's source holds."""
    with acting_as(ALICE):
        out = await handle_skill_save(save_input(folder(), source={"repo": NAMED}))
        stored = {"source": {"repo": "https://ci:made-up@git.example/acme/api.git"}}
        store.rows[-1]["origin"] = json.dumps(stored)
        got = await skills.handle_skill_get(
            SkillGetInput(org=ORG, namespace=NAMESPACE, name=out.name, revision=out.revision)
        )
    assert got.origin.source.repo == NAMED
    assert "made-up" not in got.model_dump_json()


@pytest.mark.parametrize(
    "repo",
    ["ci:made-up@git.example/acme/api", "https://git.example/acme/" + "a" * 1000],
    ids=["not-a-url-with-user-info", "over-the-cap"],
)
async def test_a_stored_origin_the_type_refuses_is_answered_empty(store: Skills, repo: str) -> None:
    """Fails when `skill.get` answers a stored `origin.source.repo` that the wire type of
    a repository reference refuses (a value that is not read as a URL and may hold user
    info, or one over the cap) as written, fails on it, or answers the source's `path`
    or `commit` otherwise than stored."""
    source = {"repo": repo, "path": "skills/review", "commit": "a" * 40}
    with acting_as(ALICE):
        out = await handle_skill_save(save_input(folder(), source={"repo": NAMED}))
        store.rows[-1]["origin"] = json.dumps({"source": source})
        got = await skills.handle_skill_get(
            SkillGetInput(org=ORG, namespace=NAMESPACE, name=out.name, revision=out.revision)
        )
    assert got.origin.source.model_dump() == {**source, "repo": ""}
    assert "made-up" not in got.model_dump_json()


async def test_a_save_with_no_source_stores_an_empty_origin(store: Skills) -> None:
    with acting_as(ALICE):
        await handle_skill_save(save_input(folder()))
    assert store.rows[-1]["origin"] == "{}"


@pytest.mark.parametrize("declared", ["asserted", "verified", "no-such-class"])
async def test_a_source_class_the_body_may_not_declare_is_refused(
    store: Skills, declared: str
) -> None:
    with acting_as(ALICE), pytest.raises(ValidationError, match="source_class"):
        await handle_skill_save(save_input(folder(), source_class=declared))
    assert _untouched(store)


@pytest.mark.parametrize("declared", ["derived", "external", "imported"])
async def test_a_declared_downgrade_is_recorded(store: Skills, declared: str) -> None:
    with acting_as(ALICE):
        await handle_skill_save(save_input(folder(), source_class=declared))
    assert store.rows[-1]["source_class"] == declared


async def test_a_busy_claim_refuses_with_a_retry_and_writes_nothing(store: Skills) -> None:
    store.held = False
    with acting_as(ALICE), pytest.raises(OverloadedError, match="retry"):
        await handle_skill_save(save_input(folder()))
    assert [r["name"] for r in store.rows] == ["kept"]
    assert store.claims == [f'skills:["{ORG}", "{NAMESPACE}"]']


async def test_a_skill_that_is_not_listed_is_stored_so(store: Skills) -> None:
    files = folder()
    text = files[0].text.replace("description:", "disable-model-invocation: true\ndescription:")
    files[0] = files[0].model_copy(update={"text": text})
    with acting_as(ALICE):
        out = await handle_skill_save(save_input(files))
    assert out.written and store.rows[-1]["listed"] == 0
