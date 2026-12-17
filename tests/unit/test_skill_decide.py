"""skill.decide publishes or rejects a revision of a namespace's skill, or archives it.

A decision is one row, written after its audit row, under the transition table of
`server.identity.domain.skill_decide` and, for a publish, the publish rule: a person who
administers the namespace, saved no part of the revision and approved its hash. Each
test says in its docstring which defect fails it.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

import pytest

from server.auth.jwt import AuthInfo
from server.core.errors import (
    AuthInsufficientError,
    BackendUnavailableError,
    NotFoundError,
    PreconditionFailedError,
    ValidationError,
)
from server.identity.api.models_skills import (
    SkillDecideInput,
    SkillDecideOutput,
    SkillDeleteInput,
    SkillEvidence,
    SkillGetInput,
)
from server.identity.app import skill_decide
from server.identity.app.skill_delete import handle_skill_delete
from server.identity.app.skill_save import handle_skill_save, lease_name
from server.identity.app.skills import handle_skill_get
from server.identity.domain.skill_decide import unknown_origin_keys
from server.operations import registry
from tests.unit import skill_store
from tests.unit.principals import NAMESPACE, ORG, acting_as, over_http, principal
from tests.unit.single_user import NOT_LOCAL, NOT_THE_USER, from_peer, serve
from tests.unit.skill_store import Skills, folder, save_input

ADA = principal("admin", subject="ada@example.com", service_account=False)
BOB = principal("admin", subject="bob@example.com", service_account=False)
ROBOT = principal("admin", subject="sa:robot")
NAME = "deploy-notes"
WRONG = "0" * 64


@pytest.fixture()
def store(monkeypatch: pytest.MonkeyPatch) -> Skills:
    return skill_store.install(monkeypatch)


async def _save(auth: AuthInfo | None, body: str, expected: int = 0, name: str = NAME) -> str:
    """Save a revision of `name` and answer its hash."""
    with acting_as(auth):
        saved = await handle_skill_save(save_input(folder(name, body), expected))
    assert saved.written, saved
    return saved.content_sha256


async def _decide(
    auth: AuthInfo | None, decision: str, revision: int = 0, name: str = NAME, **fields: Any
) -> SkillDecideOutput:
    with acting_as(auth):
        return await skill_decide.handle_skill_decide(
            SkillDecideInput(
                org=ORG,
                namespace=NAMESPACE,
                name=name,
                decision=decision,
                revision=revision,
                **fields,
            )
        )


def _answer(out: SkillDecideOutput) -> tuple[int, str, str, int]:
    return out.revision, out.state, out.revision_state, out.published_revision


def _acts(store: Skills, name: str = NAME) -> list[tuple[int, str, int]]:
    rows = sorted((r for r in store.rows if r["name"] == name), key=lambda r: r["seq"])
    return [(r["seq"], r["act"], r["revision"]) for r in rows]


def _written(store: Skills) -> tuple[int, int]:
    """How many skill rows and audit rows the store holds."""
    return len(store.rows), len(store.audit)


async def test_skill_decide_transitions(store: Skills) -> None:
    """Fails when any cell of the transition table writes a different row, writes on a
    state the skill is already in, or answers another status."""
    first = await _save(ADA, "First.")
    # publish, the latest revision, a draft: a `publish` row with the values a listing
    # answers, copied from the `save` row.
    assert _answer(await _decide(BOB, "publish", 1, approved_sha256=first)) == (
        1,
        "published",
        "published",
        1,
    )
    row = store.rows[-1]
    assert (row["seq"], row["act"], row["revision"], row["content_sha256"]) == (
        2,
        "publish",
        1,
        first,
    )
    assert (row["description"], row["listed"]) == ("How this team deploys.", 1)
    assert (row["content"], row["files"], row["note"]) == ("", {}, "")
    # The identity tuple: the token's actor, no user, the op's class.
    assert (row["actor"], row["source_class"]) == ("human:bob@example.com", "asserted")
    assert (row["agent"], row["user_id"], row["session_id"]) == ("-", "-", "-")
    assert store.claims[-1] == lease_name(ORG, NAMESPACE)

    # publish, already served with that hash: nothing written, by anyone who may call.
    before = _written(store)
    for caller in (BOB, ADA, ROBOT):
        again = await _decide(caller, "publish", 1, approved_sha256=first)
        assert _answer(again) == (1, "published", "published", 1)
    assert _written(store) == before

    # publish, not the latest revision: 409 that names the latest number.
    second = await _save(ADA, "Second.", 1)
    with pytest.raises(PreconditionFailedError, match="latest revision of this skill, which is 2"):
        await _decide(BOB, "publish", 1, approved_sha256=first)

    # reject, the open draft: a `reject` row with the note, by a service account too.
    rejected = await _decide(ROBOT, "reject", 2, note="Names the wrong tag.")
    assert _answer(rejected) == (2, "published", "rejected", 1)
    row = store.rows[-1]
    assert (row["act"], row["revision"], row["content_sha256"]) == ("reject", 2, second)
    assert (row["note"], row["actor"]) == ("Names the wrong tag.", "process:sa:robot")
    # reject, already rejected: nothing written.
    before = _written(store)
    assert _answer(await _decide(BOB, "reject", 2, note="Again.")) == (
        2,
        "published",
        "rejected",
        1,
    )
    assert _written(store) == before
    # reject, the served revision: 409 that names archive.
    with pytest.raises(PreconditionFailedError, match="archive it"):
        await _decide(BOB, "reject", 1, note="No.")

    # publish, the latest revision, rejected: the last decision on it wins.
    assert _answer(await _decide(BOB, "publish", 2, approved_sha256=second)) == (
        2,
        "published",
        "published",
        2,
    )
    # reject, an older revision: 409 that names archive.
    with pytest.raises(PreconditionFailedError, match="archive it"):
        await _decide(BOB, "reject", 1, note="No.")

    # archive, a served skill: an `archive` row recording the served revision and hash.
    archived = await _decide(ROBOT, "archive", note="Retired.")
    assert _answer(archived) == (2, "archived", "withdrawn", 0)
    row = store.rows[-1]
    assert (row["act"], row["revision"], row["content_sha256"]) == ("archive", 2, second)
    assert row["note"] == "Retired."
    # archive, an archived skill: nothing written.
    before = _written(store)
    assert _answer(await _decide(BOB, "archive")) == (0, "archived", "", 0)
    assert _written(store) == before

    # publish, the latest revision, withdrawn.
    assert _answer(await _decide(BOB, "publish", 2, approved_sha256=second)) == (
        2,
        "published",
        "published",
        2,
    )
    assert _acts(store) == [
        (1, "save", 1),
        (2, "publish", 1),
        (3, "save", 2),
        (4, "reject", 2),
        (5, "publish", 2),
        (6, "archive", 2),
        (7, "publish", 2),
    ]

    # archive, a skill never served: 409 that names `skill.delete`.
    await _save(ADA, "A draft alone.", name="runbook")
    with pytest.raises(PreconditionFailedError, match=r"`skill\.delete`"):
        await _decide(BOB, "archive", name="runbook")
    assert _acts(store, "runbook") == [(1, "save", 1)]


async def test_a_missing_skill_or_revision_is_one_answer(store: Skills) -> None:
    """Fails when a skill never saved, a number never saved and a deleted revision
    answer anything but the one 404, for any decision, or when one of them writes."""
    sha = await _save(ADA, "First.")
    await _save(ADA, "Second.", 1)
    with acting_as(ADA):
        await handle_skill_delete(
            SkillDeleteInput(org=ORG, namespace=NAMESPACE, name=NAME, revision=1)
        )
    before = _written(store)
    asked: list[tuple[str, int, str, dict[str, Any]]] = [
        ("publish", 1, "no-such-skill", {"approved_sha256": sha}),
        ("reject", 1, "no-such-skill", {"note": "No."}),
        ("archive", 0, "no-such-skill", {}),
        ("publish", 9, NAME, {"approved_sha256": sha}),  # never saved
        ("reject", 9, NAME, {"note": "No."}),
        ("publish", 1, NAME, {"approved_sha256": sha}),  # void
        ("reject", 1, NAME, {"note": "No."}),
    ]
    messages = set()
    for decision, revision, name, fields in asked:
        with pytest.raises(NotFoundError) as missing:
            await _decide(BOB, decision, revision, name, **fields)
        messages.add(missing.value.message)
    assert messages == {"no such skill or revision"}
    assert _written(store) == before


FIELDS: list[tuple[str, dict[str, Any], str]] = [
    ("publish", {"approved_sha256": WRONG}, "needs `revision`"),
    ("publish", {"revision": 1}, "needs `approved_sha256`"),
    ("publish", {"revision": 1, "approved_sha256": WRONG, "note": "x"}, "takes no `note`"),
    ("reject", {"note": "No."}, "needs `revision`"),
    ("reject", {"revision": 1}, "needs `note`"),
    ("reject", {"revision": 1, "note": "   "}, "needs `note`"),
    ("reject", {"revision": 1, "note": "No.", "approved_sha256": WRONG}, "approved_sha256"),
    ("archive", {"revision": 1}, "takes no `revision`"),
    ("archive", {"approved_sha256": WRONG}, "approved_sha256"),
    ("reject", {"revision": 1, "note": "n" * 501}, "note is over 500 characters"),
    ("archive", {"note": "n" * 501}, "note is over 500 characters"),
]


@pytest.mark.parametrize(("decision", "fields", "says"), FIELDS, ids=[f[2] for f in FIELDS])
async def test_a_decision_takes_its_own_fields(
    store: Skills, decision: str, fields: dict[str, Any], says: str
) -> None:
    """Fails when a decision runs without a field it needs, or with one it does not
    check, or with a note over the bound."""
    await _save(ADA, "First.")
    with pytest.raises(ValidationError, match=says):
        await _decide(BOB, decision, name=NAME, **fields)
    assert _written(store) == (1, 0) and store.claims == [lease_name(ORG, NAMESPACE)]


@pytest.mark.parametrize(
    "note",
    ["Looks fine‮.", "token ghp_" + "a1B2c3D4e5F6g7H8i9J0" * 2],
    ids=["hidden text", "a secret"],
)
async def test_a_note_that_breaks_a_content_rule_is_refused_by_its_field(
    store: Skills, note: str
) -> None:
    """Fails when a note that hides text or reads as a secret is stored, or when the
    refusal quotes it."""
    await _save(ADA, "First.")
    with pytest.raises(ValidationError) as refused:
        await _decide(BOB, "reject", 1, note=note)
    assert refused.value.message.startswith("note ") and note not in refused.value.message
    assert _written(store) == (1, 0)


async def test_skill_decide_publish_rule(store: Skills, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the author, a contributor matched through an alias or through the
    `creator` claim, a service account, a mismatched actor, a caller who is not an
    administrator or a wrong hash publishes; when a draft with no contributor, or one
    whose `origin` holds a key this build does not know, publishes; when a failed alias
    read publishes; or when the service account's message says "proposal"."""
    # A token ada created saved the draft: its subject and its creator contributed.
    bot = principal("writer", subject="sa:bot", creator="ada@example.com")
    sha = await _save(bot, "First.")
    assert store.rows[-1]["contributors"] == ["sa:bot", "ada@example.com"]
    before = _written(store)

    async def refused(auth: AuthInfo | None, approved: str = sha) -> AuthInsufficientError:
        with pytest.raises(AuthInsufficientError) as error:
            await _decide(auth, "publish", 1, approved_sha256=approved)
        assert _written(store) == before
        return error.value

    # The principal that created the saving token, by the `creator` claim.
    assert "You contributed to this revision (ada@example.com)" in (await refused(ADA)).message
    # A person the alias directory ties to a contributor, in another case.
    carol = principal("admin", subject="carol@example.com", service_account=False)
    store.aliases["carol@example.com"] = ["ADA@Example.com"]
    assert "You contributed to this revision (ada@example.com)" in (await refused(carol)).message
    # A service account, the saver itself and any other.
    for account in (principal("admin", subject="sa:bot"), ROBOT):
        said = (await refused(account)).message
        assert said == (
            "This token is a service account's. Publishing needs an administrator signed "
            "in as a person."
        )
        assert "proposal" not in said.lower()
    # Nobody signed in.
    assert (await refused(None)).message == (
        "Publishing needs an administrator signed in as a person."
    )
    # A person who does not administer the namespace.
    await refused(principal("writer", subject="wendy@example.com", service_account=False))
    # A decision recorded under a name that is not the token's own.
    with monkeypatch.context() as patched:
        patched.setattr(skill_decide, "deciding_actor", lambda: "human:someone-else")
        assert "own name" in (await refused(BOB)).message
    # A hash that is not the revision's: 409, which never carries the stored hash.
    with pytest.raises(PreconditionFailedError) as stale:
        await _decide(BOB, "publish", 1, approved_sha256=WRONG)
    assert sha not in json.dumps(stale.value.to_detail())
    # The alias directory cannot be read: the publish does not happen.
    store.alias_read_fails = True
    with pytest.raises(RuntimeError, match="alias read failed"):
        await _decide(BOB, "publish", 1, approved_sha256=sha)
    store.alias_read_fails = False
    assert _written(store) == before

    # A draft saved with sign-in off names no contributor: never independent.
    unsigned = await _save(None, "Nobody.", name="unsigned")
    assert store.rows[-1]["contributors"] == []
    with pytest.raises(AuthInsufficientError, match="names no contributor"):
        await _decide(BOB, "publish", 1, "unsigned", approved_sha256=unsigned)
    # A draft whose `origin` holds a key a later build stores: this build has no check
    # for it and does not publish past it.
    store.add(
        "newer",
        1,
        "save",
        1,
        "a" * 64,
        contributors=["zed@example.com"],
        origin=json.dumps({"source": {}, "later_key": {"run": "r1"}}),
    )
    with pytest.raises(PreconditionFailedError, match="saved by a newer build; retry"):
        await _decide(BOB, "publish", 1, "newer", approved_sha256="a" * 64)
    assert [r["act"] for r in store.rows] == ["save", "save", "save"] and store.audit == []

    # An independent person with the hash publishes the first draft: the refusals above
    # were the rule's, not the draft's.
    published = await _decide(BOB, "publish", 1, approved_sha256=sha)
    assert _answer(published) == (1, "published", "published", 1)


JOURNAL = "journal"
CITED_MEMORY = "0b0e7a52-3c1d-4f6e-9a57-2f4d8f0c6a11"
CITED_RUN = "run-2f4d8f0c"
# A writer who reads the namespace the cited rows live in; a reviewer need not.
CITING = principal(
    "writer",
    subject="cy@example.com",
    service_account=False,
    namespaces=(NAMESPACE, JOURNAL),
)


async def _save_citing(store: Skills, auth: AuthInfo | None = CITING) -> str:
    """Save revision 1 naming a run and a memory of `JOURNAL`, which exist; its hash."""
    store.runs.add((JOURNAL, CITED_RUN))
    store.memories.add((JOURNAL, CITED_MEMORY))
    evidence = [
        SkillEvidence(kind="run", namespace=JOURNAL, id=CITED_RUN),
        SkillEvidence(kind="memory", namespace=JOURNAL, id=CITED_MEMORY),
    ]
    with acting_as(auth):
        saved = await handle_skill_save(save_input(folder(NAME, "First."), evidence=evidence))
    assert saved.written, saved
    return saved.content_sha256


async def test_refusal_names_positions_and_contributors_and_no_namespace(store: Skills) -> None:
    """Fails if the 409 of a publish whose evidence is gone lacks `reason`, `positions`
    or `contributors` in its detail, or if the detail or the message holds a namespace
    or an id of an entry, or if the refusal writes a row or an audit row."""
    sha = await _save_citing(store)
    store.runs.clear()
    store.memories.clear()
    before = _written(store)
    with pytest.raises(PreconditionFailedError) as refused:
        await _decide(BOB, "publish", 1, approved_sha256=sha)
    error = refused.value
    assert error.message == (
        "This revision names evidence that no longer exists (entry 1, 2). Whoever saved it "
        "could read every entry then. Ask a contributor (cy@example.com) to save the "
        "revision again without that evidence, then publish the new revision."
    )
    detail = error.to_detail()
    assert detail["reason"] == "evidence_unavailable"
    assert detail["positions"] == [1, 2]
    assert detail["contributors"] == ["cy@example.com"]
    text = json.dumps(detail)
    assert JOURNAL not in text and CITED_RUN not in text and CITED_MEMORY not in text
    assert _written(store) == before
    # One entry back: the refusal names the other alone.
    store.runs.add((JOURNAL, CITED_RUN))
    with pytest.raises(PreconditionFailedError, match=r"\(entry 2\)") as second:
        await _decide(BOB, "publish", 1, approved_sha256=sha)
    assert second.value.extra["positions"] == [2]


async def test_a_refused_reviewer_learns_nothing_about_the_evidence(store: Skills) -> None:
    """Fails if a reviewer the publish rule refuses is told of the evidence, or if an
    evidence reader runs for them: the author of the revision gets the independence
    refusal also when an entry is gone, and a stale hash its own 409."""
    author = principal(
        "admin", subject="cy@example.com", service_account=False, namespaces=(NAMESPACE, JOURNAL)
    )
    sha = await _save_citing(store, author)
    store.memories.clear()
    store.evidence_reads.clear()
    with pytest.raises(AuthInsufficientError, match="You contributed to this revision"):
        await _decide(author, "publish", 1, approved_sha256=sha)
    with pytest.raises(PreconditionFailedError, match="approved_sha256") as stale:
        await _decide(BOB, "publish", 1, approved_sha256=WRONG)
    assert "reason" not in stale.value.extra
    with pytest.raises(AuthInsufficientError):
        await _decide(ROBOT, "publish", 1, approved_sha256=sha)
    assert store.evidence_reads == []


async def test_reject_and_archive_read_no_evidence(store: Skills) -> None:
    """Fails if a reject, an archive or a repeat of a publish that landed reads the
    evidence, or is refused because an entry is gone."""
    sha = await _save_citing(store)
    await _decide(BOB, "publish", 1, approved_sha256=sha)
    store.runs.clear()
    store.memories.clear()
    store.evidence_reads.clear()
    again = await _decide(BOB, "publish", 1, approved_sha256=sha)
    assert _answer(again) == (1, "published", "published", 1)
    with acting_as(CITING):
        second = await handle_skill_save(save_input(folder(NAME, "Second."), 1))
    assert second.written
    await _decide(ROBOT, "reject", 2, note="Names the wrong tag.")
    await _decide(ROBOT, "archive")
    assert store.evidence_reads == []
    assert [act for _, act, _ in _acts(store)] == ["save", "publish", "save", "reject", "archive"]


async def test_older_build_refuses_to_publish_a_revision_with_evidence(
    store: Skills, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails if a build that knows no `evidence` key publishes a revision that holds
    one: with the keys of that build the stored origin reports `evidence`, and the
    publish is the 409 a retry on a newer replica passes."""
    sha = await _save_citing(store)
    origin = store.rows[-1]["origin"]
    assert unknown_origin_keys(origin) == []
    monkeypatch.setattr(
        "server.identity.domain.skill_decide.ORIGIN_KEYS", frozenset({"source", "forked_from"})
    )
    assert unknown_origin_keys(origin) == ["evidence"]
    before = _written(store)
    with pytest.raises(PreconditionFailedError, match="saved by a newer build; retry"):
        await _decide(BOB, "publish", 1, approved_sha256=sha)
    assert _written(store) == before


async def test_rejecting_and_archiving_need_no_person(store: Skills) -> None:
    """Fails when stopping a skill asks more of an administrator than the role: the
    author, a service account and a caller with sign-in off reject and archive."""
    first = await _save(ADA, "First.")
    assert (await _decide(ADA, "reject", 1, note="Mine, and wrong.")).revision_state == "rejected"
    await _decide(BOB, "publish", 1, approved_sha256=first)
    await _save(ADA, "Second.", 1)
    assert (await _decide(ROBOT, "reject", 2, note="No.")).revision_state == "rejected"
    assert (await _decide(None, "archive")).state == "archived"
    assert [r["actor"] for r in store.rows if r["act"] != "save"] == [
        "human:ada@example.com",
        "human:bob@example.com",
        "process:sa:robot",
        "",
    ]


async def test_skill_decide_audit_first(store: Skills) -> None:
    """Fails when a failing audit insert leaves a decision row, when the audit row is
    written after the decision, when it holds the note, or when a decision the skill
    is already in writes an audit row."""
    sha = await _save(ADA, "First.")
    store.audit_fails = True
    with pytest.raises(BackendUnavailableError, match="nothing was decided"):
        await _decide(BOB, "publish", 1, approved_sha256=sha)
    with pytest.raises(BackendUnavailableError):
        await _decide(ROBOT, "reject", 1, note="No.")
    assert _written(store) == (1, 0)

    store.audit_fails = False
    store.events.clear()
    note = "Names the wrong tag."
    await _decide(ROBOT, "reject", 1, note=note)
    await _decide(BOB, "publish", 1, approved_sha256=sha)
    assert store.events == ["audit", "insert", "audit", "insert"]
    rejected, published = store.audit
    assert rejected == {
        "event_type": "skill.decide",
        "org": ORG,
        "namespace": NAMESPACE,
        "actor": "process:sa:robot",
        "subject": {
            "name": NAME,
            "revision": 1,
            "content_sha256": sha,
            "decision": "reject",
            "author": "human:ada@example.com",
            "contributors": ["ada@example.com"],
            "note_sha256": hashlib.sha256(note.encode()).hexdigest(),
            "note_chars": len(note),
        },
    }
    assert note not in json.dumps(store.audit)
    assert (published["actor"], published["subject"]["decision"]) == (
        "human:bob@example.com",
        "publish",
    )
    assert (published["subject"]["note_sha256"], published["subject"]["note_chars"]) == ("", 0)

    # A decision the skill is already in: no row and no audit row.
    await _decide(BOB, "publish", 1, approved_sha256=sha)
    await _decide(ROBOT, "archive")
    await _decide(ROBOT, "archive")
    assert [a["subject"]["decision"] for a in store.audit] == ["reject", "publish", "archive"]
    assert store.audit[-1]["subject"]["revision"] == 1


async def test_a_decision_waits_for_the_namespaces_claim(store: Skills) -> None:
    """Fails when a decision reads or writes without the claim every write of the
    namespace's skills holds."""
    from server.core.errors import OverloadedError

    sha = await _save(ADA, "First.")
    store.held = False
    with pytest.raises(OverloadedError):
        await _decide(BOB, "publish", 1, approved_sha256=sha)
    assert _written(store) == (1, 0)


async def test_the_local_single_user_publishes_its_own_drafts(
    store: Skills, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the one user of a single-user server only this machine reaches cannot
    publish a draft saved without a token from the HTTP transport; when the hash or the
    origin check is waived with independence; or when the row and the audit row do not
    name the user and say `single_user`."""
    serve(monkeypatch)
    sha = await _save(None, "First.")
    store.add(
        "newer",
        1,
        "save",
        1,
        "a" * 64,
        contributors=[],
        origin=json.dumps({"source": {}, "later_key": {"run": "r1"}}),
    )
    with from_peer():
        with pytest.raises(PreconditionFailedError):
            await _decide(None, "publish", 1, approved_sha256=WRONG)
        with pytest.raises(PreconditionFailedError, match="saved by a newer build"):
            await _decide(None, "publish", 1, "newer", approved_sha256="a" * 64)
        assert store.audit == []
        published = await _decide(None, "publish", 1, approved_sha256=sha)
    assert _answer(published) == (1, "published", "published", 1)
    assert (store.rows[-1]["act"], store.rows[-1]["actor"]) == ("publish", "human:you")
    (audited,) = store.audit
    assert audited["actor"] == "human:you"
    assert audited["subject"]["single_user"] is True
    assert audited["subject"]["contributors"] == []


async def test_the_single_user_is_told_to_save_gone_evidence_again(
    store: Skills, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails if the 409 of a publish whose evidence is gone tells the one user of a
    single-user server to ask a contributor: a revision saved without a token names
    none, and the one user is who saves it again."""
    serve(monkeypatch)
    sha = await _save_citing(store, None)
    store.runs.clear()
    store.memories.clear()
    before = _written(store)
    with from_peer(), pytest.raises(PreconditionFailedError) as refused:
        await _decide(None, "publish", 1, approved_sha256=sha)
    assert refused.value.message == (
        "This revision names evidence that no longer exists (entry 1, 2). Whoever saved it "
        "could read every entry then. Save the revision again without that evidence, then "
        "publish the new revision."
    )
    assert refused.value.extra["contributors"] == []
    assert _written(store) == before


@pytest.mark.parametrize(
    ("posture", "peer"),
    [*((p, "127.0.0.1") for p in NOT_LOCAL), *(("local", h) for h in NOT_THE_USER.values())],
)
async def test_no_single_user_publish_elsewhere(
    store: Skills, monkeypatch: pytest.MonkeyPatch, posture: str, peer: str
) -> None:
    """Fails when a call without a token publishes on a server others can reach or with
    sign-in on, or from another host or the MCP transport of a local one."""
    serve(monkeypatch, **NOT_LOCAL.get(posture, {}))
    sha = await _save(None, "First.")
    before = _written(store)
    with from_peer(peer), pytest.raises(AuthInsufficientError) as refused:
        await _decide(None, "publish", 1, approved_sha256=sha)
    assert refused.value.message == "Publishing needs an administrator signed in as a person."
    assert _written(store) == before


@pytest.mark.parametrize(
    ("peer", "actor"), [("", ""), ("10.0.0.7", ""), ("127.0.0.1", "human:you")]
)
async def test_a_local_reject_names_the_user_only_for_its_own_call(
    store: Skills, monkeypatch: pytest.MonkeyPatch, peer: str, actor: str
) -> None:
    """Fails when a reject or an archive sent without a token over MCP, or from another
    host, of a local single-user server is recorded as the user's decision: only the
    user's own call over HTTP from this machine names `human:you`."""
    serve(monkeypatch)
    await _decide(BOB, "publish", 1, approved_sha256=await _save(ADA, "First."))
    await _save(ADA, "Second.", 1)
    with from_peer(peer):
        assert (await _decide(None, "reject", 2, note="No.")).revision_state == "rejected"
        assert (await _decide(None, "archive")).state == "archived"
    decided = [r["actor"] for r in store.rows if r["act"] != "save"]
    assert decided == ["human:bob@example.com", actor, actor]
    assert [a["actor"] for a in store.audit][1:] == [actor or "-", actor or "-"]


# A text that names an operation this build serves, one it does not, and a tool no
# listing holds; `folder` adds `memory.search` in the file beside it.
NAMES_OPERATIONS = (
    "Save with `memory.set`, then call `tracker.no_such` or the tool `loom_missing_tool`."
)
STORED = ["memory.set", "tracker.no_such", "loom_missing_tool", "memory.search"]


def _verdicts(out: SkillDecideOutput) -> list[tuple[str, str, bool]]:
    return [(op.name, op.kind, op.known) for op in out.operations]


async def test_publish_answers_the_stored_operations(store: Skills) -> None:
    """Fails when a publish answers no `operations` for a revision whose save stored
    names, answers another report than a read of the revision does, or gives a stored
    name a `path` or a `line`."""
    sha = await _save(ADA, NAMES_OPERATIONS)
    assert store.rows[-1]["op_names"] == STORED
    published = await _decide(BOB, "publish", 1, approved_sha256=sha)
    assert _verdicts(published) == [
        ("memory.set", "op", True),
        ("tracker.no_such", "op", False),
        ("loom_missing_tool", "tool", False),
        ("memory.search", "op", True),
    ]
    assert {(op.path, op.line) for op in published.operations} == {("", 0)}
    known, unknown = published.operations[0], published.operations[1]
    assert (known.required_role, known.mcp, bool(known.toolsets)) == ("WRITER", "tool", True)
    assert (unknown.required_role, unknown.mcp, unknown.toolsets) == ("", "", [])
    with acting_as(BOB):
        read = await handle_skill_get(SkillGetInput(org=ORG, namespace=NAMESPACE, name=NAME))
    assert read.operations == published.operations


async def test_a_repeated_publish_answers_the_same_operations(store: Skills) -> None:
    """Fails when a publish of the revision already served answers no `operations`, or
    another list than the publish that wrote the row: the names are the save row's."""
    sha = await _save(ADA, NAMES_OPERATIONS)
    first = await _decide(BOB, "publish", 1, approved_sha256=sha)
    before = _written(store)
    for caller in (BOB, ADA, ROBOT):
        again = await _decide(caller, "publish", 1, approved_sha256=sha)
        assert again.operations == first.operations and again.operations
    assert _written(store) == before


async def test_reject_and_archive_answer_no_operations(store: Skills) -> None:
    """Fails when a reject or an archive, written or already in its state, answers the
    operations of the revision it names: only a publish answers the report."""
    sha = await _save(ADA, NAMES_OPERATIONS)
    assert (await _decide(ROBOT, "reject", 1, note="Not yet.")).operations == []
    assert (await _decide(ROBOT, "reject", 1, note="Again.")).operations == []
    assert (await _decide(BOB, "publish", 1, approved_sha256=sha)).operations
    archived = await _decide(ROBOT, "archive")
    assert (archived.revision, archived.operations) == (1, [])
    assert (await _decide(ROBOT, "archive")).operations == []


async def test_publish_judges_names_against_the_answering_build(
    store: Skills, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a publish repeats a verdict of the save: a name the saving build
    served and this one does not is answered `known: false`, and a name served since
    is answered `known: true`."""
    held = registry.OPERATIONS_BY_NAME
    monkeypatch.setattr(
        registry, "OPERATIONS_BY_NAME", registry.index_by_name([held["memory.set"]])
    )
    sha = await _save(ADA, "Save with `memory.set`.")
    assert store.rows[-1]["op_names"] == ["memory.set", "memory.search"]
    monkeypatch.setattr(
        registry, "OPERATIONS_BY_NAME", registry.index_by_name([held["memory.search"]])
    )
    published = await _decide(BOB, "publish", 1, approved_sha256=sha)
    assert _verdicts(published) == [("memory.set", "op", False), ("memory.search", "op", True)]
    assert published.operations[1].required_role == "VIEWER"


async def test_an_unknown_operation_does_not_refuse_the_publish(store: Skills) -> None:
    """Fails when a revision whose every stored name is unknown to this build is not
    published, or is published without its row and its audit row."""
    sha = await _save(ADA, "Call `tracker.no_such` first.")
    store.rows[-1]["op_names"] = ["tracker.no_such", "loom_missing_tool"]
    published = await _decide(BOB, "publish", 1, approved_sha256=sha)
    assert _answer(published) == (1, "published", "published", 1)
    assert _verdicts(published) == [
        ("tracker.no_such", "op", False),
        ("loom_missing_tool", "tool", False),
    ]
    assert _acts(store) == [(1, "save", 1), (2, "publish", 1)]
    assert [a["subject"]["decision"] for a in store.audit] == ["publish"]


async def test_a_publish_whose_answer_fails_is_published_once(
    store: Skills, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a publish whose answer could not be built after the insert is written
    again by the repeat of the call, with a second `publish` row or a second audit row,
    or when the repeat answers no `operations`."""
    sha = await _save(ADA, NAMES_OPERATIONS)
    store.events.clear()
    report = skill_decide.stored_operations
    failures = [RuntimeError("the report could not be built")]

    def once_failing(names: Any) -> Any:
        if failures:
            raise failures.pop()
        return report(names)

    monkeypatch.setattr(skill_decide, "stored_operations", once_failing)
    with pytest.raises(RuntimeError, match="the report could not be built"):
        await _decide(BOB, "publish", 1, approved_sha256=sha)
    # The failure came after the row: the publish is written, with its audit row.
    assert store.events == ["audit", "insert"]
    assert _acts(store) == [(1, "save", 1), (2, "publish", 1)]
    before = _written(store)

    again = await _decide(BOB, "publish", 1, approved_sha256=sha)
    assert _answer(again) == (1, "published", "published", 1)
    assert [op.name for op in again.operations] == STORED
    assert _written(store) == before and store.events == ["audit", "insert"]


async def _own_publish(auth: AuthInfo, sha: str, **fields: Any) -> SkillDecideOutput:
    """A publish of revision 1 on the caller's own call over HTTP."""
    with over_http():
        return await _decide(auth, "publish", 1, approved_sha256=sha, **fields)


async def test_a_contributor_publishes_where_the_review_rule_is_off(store: Skills) -> None:
    """Fails when the administrator who saved a revision cannot publish it on their own
    call while the namespace's review rule is off, when the publish does not say it is
    self-published in its answer and its audit row, or when the rule is not read for
    it."""
    sha = await _save(ADA, "First.")
    asked = len(store.rules_asked)
    out = await _own_publish(ADA, sha)
    assert _answer(out) == (1, "published", "published", 1)
    assert out.self_published and not out.dry_run
    assert store.rows[-1]["act"] == "publish" and store.rows[-1]["actor"] == "human:ada@example.com"
    assert store.audit[-1]["subject"]["self_published"] is True
    assert store.rules_asked[asked:] == [(ORG, NAMESPACE)]


async def test_a_contributor_is_refused_where_review_is_required(store: Skills) -> None:
    """Fails when a contributor publishes their own revision while the namespace's
    review rule is on, or when the refusal does not say why."""
    sha = await _save(ADA, "First.")
    store.review_rule = "independent"
    before = _written(store)
    with pytest.raises(AuthInsufficientError) as refused:
        await _own_publish(ADA, sha)
    assert refused.value.message == (
        "You contributed to this revision (ada@example.com), and this namespace requires "
        "independent review. Another administrator publishes it."
    )
    assert _written(store) == before
    # Another administrator still publishes it, and the publish is not self-published.
    out = await _own_publish(BOB, sha)
    assert _answer(out) == (1, "published", "published", 1) and not out.self_published
    assert "self_published" not in store.audit[-1]["subject"]


@pytest.mark.parametrize(
    "caller",
    ["mcp", "in process", "made by another principal", "a third-party sign-in"],
)
async def test_a_contributors_publish_needs_their_own_call(store: Skills, caller: str) -> None:
    """Fails when a contributor publishes their revision over an agent's tool
    connection, from a call outside the HTTP transport, with a token made by another
    principal or with a third-party client's sign-in, or when such a call reads the
    namespace's review rule."""
    sha = await _save(ADA, "First.")
    before, asked = _written(store), len(store.rules_asked)
    auth = {
        "made by another principal": principal(
            "admin", subject="ada@example.com", service_account=False, creator="root"
        ),
        "a third-party sign-in": principal(
            "admin", subject="ada@example.com", service_account=False, session_id="fam"
        ),
    }.get(caller, ADA)
    with pytest.raises(AuthInsufficientError) as refused:
        if caller == "mcp":
            with over_http(False):
                await _decide(auth, "publish", 1, approved_sha256=sha)
        elif caller == "in process":
            await _decide(auth, "publish", 1, approved_sha256=sha)
        else:
            await _own_publish(auth, sha)
    assert refused.value.message.startswith(
        "You contributed to this revision (ada@example.com). Another administrator publishes it"
    )
    assert _written(store) == before and len(store.rules_asked) == asked


async def test_an_unread_review_rule_refuses_a_contributors_publish(store: Skills) -> None:
    """Fails when a contributor's publish passes on a review rule that could not be
    read, or writes anything."""
    from server.core.errors import OverloadedError

    sha = await _save(ADA, "First.")
    store.rule_fails = True
    before = _written(store)
    with pytest.raises(OverloadedError):
        await _own_publish(ADA, sha)
    assert _written(store) == before


async def test_an_independent_publish_reads_no_rule(store: Skills) -> None:
    """Fails when an independent administrator's publish reads the review rule, or a
    failed read of it refuses that publish."""
    sha = await _save(ADA, "First.")
    store.rule_fails = True
    asked = len(store.rules_asked)
    out = await _own_publish(BOB, sha)
    assert _answer(out) == (1, "published", "published", 1) and not out.self_published
    assert len(store.rules_asked) == asked


async def test_a_dry_run_judges_and_writes_nothing(store: Skills) -> None:
    """Fails when a dry run writes a row or an audit row, takes the namespace's claim,
    answers another state than the decision would leave, or does not refuse what the
    decision would refuse."""
    sha = await _save(ADA, "First.")
    claims, before = len(store.claims), _written(store)
    out = await _decide(BOB, "publish", 1, approved_sha256=sha, dry_run=True)
    assert _answer(out) == (1, "published", "published", 1)
    assert out.dry_run and not out.self_published
    own = await _own_publish(ADA, sha, dry_run=True)
    assert _answer(own) == (1, "published", "published", 1) and own.self_published
    with pytest.raises(AuthInsufficientError, match="You contributed to this revision"):
        await _decide(ADA, "publish", 1, approved_sha256=sha, dry_run=True)
    with pytest.raises(PreconditionFailedError, match="approved_sha256"):
        await _decide(BOB, "publish", 1, approved_sha256=WRONG, dry_run=True)
    rejected = await _decide(ROBOT, "reject", 1, note="No.", dry_run=True)
    assert _answer(rejected) == (1, "unpublished", "rejected", 0)
    with pytest.raises(PreconditionFailedError, match="nothing to archive"):
        await _decide(ROBOT, "archive", dry_run=True)
    assert (len(store.claims), _written(store)) == (claims, before)
