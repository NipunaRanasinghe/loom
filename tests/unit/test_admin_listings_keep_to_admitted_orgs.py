"""The platform-admin routes that name no org tell their caller nothing of an org that refuses it.

`bots.list` lists the bots of each org in which the acted-for decision does not refuse
the caller, each whole. `revocations` leaves out, in its statement, each row that names
an org that refuses the caller (an org admin removal there, a row whose subject is an
end user of that org) and each row of a bot registered there or of one of its agents, so
`limit` counts listed rows; it lists every other row, an `sa:` subject that is no
registered bot's among them. `workers.status` lists under
`code_doc_anchors.repositories` the repositories of the orgs that admit the caller, its
cap counting listed rows, and serves the text a pass wrote only where every org of the
namespace directory admits the caller. `ratelimit.set` sets a namespace's limit, which
applies to that name in every org, only for such a caller. A decision that cannot be
read in one org answers 503 for `bots.list`, `revocations` and the namespace limit, and
leaves `repositories` and the pass text out of a `workers.status` that still answers. A
read that names no org keeps the rows of a suspended org that admits the caller. With
auth off nothing is left out."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from server.auth import login, machines, revocation, scim
from server.auth.jwt import mint_token
from server.code.app import memory_links as code
from server.code.domain.index.state import StateEntry
from server.core.errors import register_exception_handler
from server.core.principals import org_of_end_user_revocation
from server.identity.app import admin_account_routes
from server.insights.app import admin_routes
from server.knowledge.app import anchor_pass
from server.knowledge.domain.anchor_check import PASS_KEY, PassDetail
from server.workers import pass_context, status_store, supervisor
from server.workers.status import get_registry
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl

needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")

_BOTS = (("acme-ci", "acme"), ("globex-ci", "globex"), ("globex-old", "globex"))


def _bot(name: str, org: str) -> dict[str, Any]:
    return {
        "name": name,
        "org": org,
        "active": 1,
        "ns_roles": [("payroll", "writer")],
        "has_key": 1,
        "issuer": "",
        "audience": "",
        "claims": {},
        "agent_claim": "",
        "jwks_uri": "",
        "max_token_s": 3600,
        "max_agents": 1000,
        "max_access_token_s": 3600,
        "platform_admin": 0,
        "updated_by": "cli:root",
    }


@pytest.fixture(autouse=True)
def auth_on(monkeypatch: pytest.MonkeyPatch) -> None:
    """Auth on and a registry of three bots. No org refuses the caller until a case calls
    `_refusing`."""

    async def listed() -> list[dict[str, Any]]:
        return [_bot(name, org) for name, org in _BOTS]

    monkeypatch.setattr(machines, "listed", listed)
    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: True)
    _refusing(monkeypatch)


def _refusing(
    monkeypatch: pytest.MonkeyPatch, *refused: str, unreadable: str = ""
) -> list[str | None]:
    """SCIM provisioning refusing the caller in `refused` and unreadable in `unreadable`;
    the orgs it is asked in. The admin gate's own check names no org and passes."""
    asked: list[str | None] = []

    async def refuses(auth: Any, *, org: str | None = None) -> bool:
        asked.append(org)
        if org is not None and org == unreadable:
            raise login.SignInUnavailable("provisioning is unavailable")
        return org in refused

    monkeypatch.setattr(scim, "refuses_auth", refuses)
    return asked


def _client() -> TestClient:
    app = FastAPI()
    app.include_router(admin_account_routes.router)
    app.include_router(admin_routes.admin_router)
    register_exception_handler(app)
    return TestClient(app)


def _as_admin() -> dict[str, str]:
    token = mint_token(subject="ops", org="acme", namespaces=["*"], roles=["platform_admin"])
    return {"Authorization": f"Bearer {token}"}


def _bots(answer: Any) -> list[str]:
    assert answer.status_code == 200, answer.text
    return [b["name"] for b in answer.json()["bots"]]


# ---- bots.list -------------------------------------------------------------------


def test_the_bot_listing_keeps_to_the_orgs_that_admit_the_caller(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked = _refusing(monkeypatch, "globex")
    answer = _client().post("/v1/admin/bots.list", headers=_as_admin())
    assert _bots(answer) == ["acme-ci"]
    # A listed bot is whole: its registered role is on the answer.
    assert answer.json()["bots"][0]["namespace_roles"] == ["payroll=writer"]
    # Each org of the registry is asked once, after the gate's own check.
    assert asked == [None, "acme", "globex"]


def test_the_bot_listing_answers_503_when_one_orgs_decision_cannot_be_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _refusing(monkeypatch, unreadable="globex")
    answer = _client().post("/v1/admin/bots.list", headers=_as_admin())
    assert answer.status_code == 503, answer.text
    assert "bots" not in answer.json()


def test_with_auth_off_the_bot_listing_is_whole(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: False)
    _refusing(monkeypatch, "globex")
    assert _bots(_client().post("/v1/admin/bots.list")) == [name for name, _ in _BOTS]


# ---- revocations -----------------------------------------------------------------

_OA = revocation.CUTOFF_PREFIX + revocation.ORG_ADMIN_PREFIX
# Every stored key form, oldest first: (key, the org its row is listed with: the org the
# key names or the org of the registered bot it names, '' for none, None for an org that
# cannot be told).
_KEYS = (
    ("jti-1", ""),
    ("ann@acme.example", ""),
    (revocation.CUTOFF_PREFIX + "bob@acme.example", ""),
    (revocation.SCIM_PREFIX + "cy@globex.example", ""),
    (_OA + "acme/al@acme.example", "acme"),
    (_OA + "globex/gil@globex.example", "globex"),
    ("acme/user:u-1", "acme"),
    (revocation.CUTOFF_PREFIX + "acme/user:u-2", "acme"),
    (revocation.SCIM_PREFIX + "acme/user:u-3", "acme"),
    ("globex/user:u-77", "globex"),
    (revocation.CUTOFF_PREFIX + "globex/user:u-78", "globex"),
    (revocation.SCIM_PREFIX + "globex/user:u-79", "globex"),
    # Neither names an org: an id is lowercase, and a group is not an end user.
    ("globex/user:U-80", ""),
    ("globex/group:g-1", ""),
    # An org admin removal's key with no `/` after its org, which no writer stores: its
    # org cannot be told, so no caller is admitted to it.
    (_OA + "globex", None),
    # A registered bot's rows and its agents', whose keys name no org: the org is the one
    # the registry row of the bot names (`_BOTS`), in any letter case of the subject.
    ("sa:acme-ci", "acme"),
    (revocation.CUTOFF_PREFIX + "sa:acme-ci", "acme"),
    ("sa:globex-ci", "globex"),
    (revocation.CUTOFF_PREFIX + "sa:globex-ci", "globex"),
    (revocation.SCIM_PREFIX + "sa:globex-ci", "globex"),
    ("sa:globex-old:builder", "globex"),
    (revocation.CUTOFF_PREFIX + "sa:globex-old:builder", "globex"),
    ("SA:Globex-CI", "globex"),
    # An `sa:` subject the bot registry holds no row for names no org: a person's own
    # token (`me_service_accounts.new_token_subject`), and a subject minted by hand.
    ("sa:deploy-1a2b3c", ""),
    (revocation.CUTOFF_PREFIX + "sa:legacy-importer", ""),
)
# The keys of `_KEYS` whose org is a registered bot's: the key itself names none.
_OF_A_BOT = frozenset(key for key, org in _KEYS if org and "sa:" in key.lower())


def _stored(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    keys: Any = _KEYS,
    *,
    by: dict[str, str] | None = None,
    bots: Any = _BOTS,
) -> KeptCH:
    """`loom.revoked_tokens` holding one unexpired row per key, each a second newer than
    the one before it and revoked by `by`'s value for its key (an admin, for a key `by`
    does not hold), and the bot registry holding `bots`, as the client the revocation
    reads use."""
    kept = KeptCH(tmp_path, ddl("revoked_tokens"), ddl("machine_identities"))
    registry = [{"name": name, "org": org, "active": 1, "version": 1} for name, org in bots]
    asyncio.run(kept.insert("loom.machine_identities", registry))
    rows = [
        {
            "jti": key,
            "revoked_at": f"2026-01-01 00:00:{second:02d}.000",
            "expires_at": "2105-01-01 00:00:00.000",
            "revoked_by": (by or {}).get(key, "admin:ops"),
            "version": second + 1,
        }
        for second, (key, _) in enumerate(keys)
    ]
    asyncio.run(kept.insert("loom.revoked_tokens", rows))
    monkeypatch.setattr("server.core.ch.get_client", lambda: kept)
    return kept


def _subject(key: str) -> str:
    """The subject a listed row carries for a stored key."""
    if key.startswith(_OA):
        return key.removeprefix(_OA).partition("/")[2]
    return key.removeprefix(revocation.CUTOFF_PREFIX).removeprefix(revocation.SCIM_PREFIX)


def _listed(answer: Any) -> list[tuple[str, str, str]]:
    """(kind, subject, org or '') of each listed row, in the answer's order."""
    assert answer.status_code == 200, answer.text
    return [(r["kind"], r["jti"], r.get("org", "")) for r in answer.json()["revocations"]]


def _rows_of(keys: Any) -> list[tuple[str, str, str]]:
    """What the listing answers for `keys`, newest first."""
    out = []
    for key, _ in reversed(keys):
        kind, org = "revocation", ""
        if key.startswith(_OA):
            kind, org = "org_admin", key.removeprefix(_OA).partition("/")[0]
        elif key.startswith(revocation.CUTOFF_PREFIX):
            kind = "cutoff"
        elif key.startswith(revocation.SCIM_PREFIX):
            kind = "scim"
        out.append((kind, _subject(key), org))
    return out


@needs_clickhouse
def test_the_revocations_leave_out_the_rows_that_name_a_refusing_org(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _stored(tmp_path, monkeypatch)
    asked = _refusing(monkeypatch, "globex")
    answer = _client().get("/v1/admin/revocations", headers=_as_admin())
    assert _listed(answer) == _rows_of([(k, org) for k, org in _KEYS if org in ("", "acme")])
    # Each org a row names is asked once.
    assert asked == [None, "acme", "globex"]


@needs_clickhouse
def test_the_revocations_limit_counts_listed_rows(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The two newest rows name the refusing org: a page of two holds the two newest of
    the others."""
    keys = (
        ("jti-1", ""),
        ("ann@acme.example", ""),
        (_OA + "acme/al@acme.example", "acme"),
        (_OA + "globex/gil@globex.example", "globex"),
        ("globex/user:u-77", "globex"),
    )
    _stored(tmp_path, monkeypatch, keys)
    _refusing(monkeypatch, "globex")
    answer = _client().get("/v1/admin/revocations?limit=2", headers=_as_admin())
    assert _listed(answer) == _rows_of(keys[1:3])


class _OneRow:
    """A client that keeps the parameters of each statement it is sent, names `org` to
    the statement of the named orgs, and answers the listing with the one row under
    `key`, which names `org`, when the listing binds no orgs or binds `org`."""

    def __init__(self, org: str, key: str) -> None:
        self.org, self.key = org, key
        self.sent: list[dict[str, Any]] = []

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        bound = dict(params or {})
        self.sent.append(bound)
        if "SELECT DISTINCT" in sql:
            return [{"org": self.org}]
        if self.org not in bound.get("orgs", [self.org]):
            return []
        at = datetime(2026, 1, 2, tzinfo=UTC)
        return [{"jti": self.key, "revoked_at": at, "expires_at": at, "revoked_by": "admin:ops"}]


def test_a_subject_and_a_since_narrow_the_rows_of_the_admitted_orgs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`?subject=` and `?since=` narrow the listing beside the orgs. A subject whose rows
    name an org that refuses the caller answers as a subject with no revocation."""
    subject, since = "globex/user:u-77", datetime(2026, 1, 1, tzinfo=UTC)
    store = _OneRow("globex", subject)
    monkeypatch.setattr("server.core.ch.get_client", lambda: store)
    query = {"subject": subject, "since": since.isoformat()}

    asked = _refusing(monkeypatch, "globex")
    answer = _client().get("/v1/admin/revocations", params=query, headers=_as_admin())
    assert _listed(answer) == []
    assert asked == [None, "globex"]
    named, listed = store.sent
    for bound in (named, listed):  # both statements read the subject's rows since `since`
        assert bound["keys"] == revocation._keys_of([subject])
        assert (bound["subject"], bound["since"]) == (subject, since)
    assert "orgs" not in named and listed["orgs"] == []

    # The same call from a caller the org admits binds the org and lists the row.
    store.sent.clear()
    _refusing(monkeypatch)
    answer = _client().get("/v1/admin/revocations", params=query, headers=_as_admin())
    assert _listed(answer) == [("revocation", subject, "")]
    assert store.sent[1]["orgs"] == ["globex"]


@needs_clickhouse
def test_with_no_org_admitted_the_listings_keep_the_rows_that_name_no_org(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _stored(tmp_path, monkeypatch)
    _refusing(monkeypatch, "acme", "globex")
    client = _client()
    assert _bots(client.post("/v1/admin/bots.list", headers=_as_admin())) == []
    answer = client.get("/v1/admin/revocations", headers=_as_admin())
    assert _listed(answer) == _rows_of([(k, org) for k, org in _KEYS if org == ""])


@needs_clickhouse
def test_the_revocations_answer_503_when_one_orgs_decision_cannot_be_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _stored(tmp_path, monkeypatch)
    _refusing(monkeypatch, unreadable="globex")
    answer = _client().get("/v1/admin/revocations", headers=_as_admin())
    assert answer.status_code == 503, answer.text
    assert "revocations" not in answer.json()


@needs_clickhouse
def test_with_auth_off_every_revocation_is_listed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: False)
    _stored(tmp_path, monkeypatch)
    _refusing(monkeypatch, "globex")
    assert _listed(_client().get("/v1/admin/revocations")) == _rows_of(_KEYS)


@needs_clickhouse
async def test_the_statements_org_is_the_handlers_for_every_stored_key_form(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The statement and the row builder name the same org for a key a writer stores: the
    org of an org admin removal's row, and of any other row the org of its end user
    subject. A removal's key with no `/` has no org in the statement."""
    kept = KeptCH(tmp_path, ddl("revoked_tokens"), ddl("machine_identities"))
    await kept.insert(
        "loom.revoked_tokens",
        [
            {"jti": key, "expires_at": "2105-01-01 00:00:00.000", "version": n + 1}
            for n, (key, _) in enumerate(_KEYS)
        ],
    )
    monkeypatch.setattr("server.core.ch.get_client", lambda: kept)
    # A bot's key names no org: with no registry row, neither read gives its rows one.
    named = [(key, "" if key in _OF_A_BOT else org) for key, org in _KEYS]
    in_statement = {
        r["jti"]: r["org"]
        for r in await kept.query_all(
            f"SELECT jti, {revocation._NAMED_ORG} AS org FROM loom.revoked_tokens FINAL",
            revocation._NAMED_ORG_PARAMS,
        )
    }
    assert in_statement == dict(named)
    by_handler = {
        (r["kind"], r["jti"]): r["org"]
        if r["kind"] == "org_admin"
        else org_of_end_user_revocation(r["jti"])
        for r in await revocation.list_active()
    }
    stored = [(key, org) for key, org in named if org is not None]
    assert by_handler == {
        **{
            (kind, subject): org
            for (_, org), (kind, subject, _) in zip(reversed(stored), _rows_of(stored), strict=True)
        },
        ("org_admin", ""): "globex",  # the row builder reads the whole rest as the org
    }
    assert sorted(await revocation.named_orgs()) == ["acme", "globex"]


@needs_clickhouse
def test_revocations_list_a_bots_rows_where_its_org_admits_the_caller(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when a row of a registered bot, or of one of its agents, is listed to a
    caller the bot's org refuses, under its own key, an operator cutoff's or SCIM's or in
    another letter case; when a row of the admitting org's bot or of a person is left
    out; or when the rows are left out after `limit` is applied."""
    _stored(tmp_path, monkeypatch)
    asked = _refusing(monkeypatch, "globex")
    answer = _client().get("/v1/admin/revocations", headers=_as_admin())
    listed = _listed(answer)
    assert listed == _rows_of([(k, org) for k, org in _KEYS if org in ("", "acme")])
    subjects = {subject for _, subject, _ in listed}
    assert {"sa:acme-ci", "ann@acme.example", "jti-1"} <= subjects
    assert not {s for s in subjects if "globex-ci" in s.lower() or "globex-old" in s}
    assert asked == [None, "acme", "globex"]

    # The five newest rows of the others: the six of `globex`'s bots are newer than three.
    page = _client().get("/v1/admin/revocations?limit=5", headers=_as_admin())
    assert _listed(page) == listed[:5]
    assert [subject for _, subject, _ in listed[:5]] == [
        "sa:legacy-importer",
        "sa:deploy-1a2b3c",
        "sa:acme-ci",
        "sa:acme-ci",
        "globex/group:g-1",
    ]


@needs_clickhouse
@pytest.mark.parametrize("refused", [(), ("globex",), ("acme", "globex")])
def test_revocations_list_an_sa_subject_that_is_no_registered_bot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, refused: tuple[str, ...]
) -> None:
    """A person's own token and a subject minted by hand are `sa:` subjects the bot
    registry holds no row for. Fails when the listing leaves one out, whichever orgs
    admit the caller: a term that keeps only registered bots loses every person's
    token."""
    from server.identity.app.me_service_accounts import new_token_subject

    own = new_token_subject("globex", "deploy", "gil@globex.example")
    keys = (
        ("jti-1", ""),
        (own, ""),
        (revocation.CUTOFF_PREFIX + "sa:legacy-importer", ""),
        ("sa:acme-ci", "acme"),
    )
    _stored(tmp_path, monkeypatch, keys)
    _refusing(monkeypatch, *refused)
    answer = _client().get("/v1/admin/revocations", headers=_as_admin())
    subjects = [subject for _, subject, _ in _listed(answer)]
    assert subjects[-3:] == ["sa:legacy-importer", own, "jti-1"]
    assert ("sa:acme-ci" in subjects) == ("acme" not in refused)


# What the acted-for gate reads as the bot of each subject, '' for none.
_BOT_OF = {
    "sa:ci": "ci",
    "sa:ci:builder": "ci",
    "SA:Ci": "ci",
    "Sa:CI:Builder": "ci",
    "sa:deploy-1a2b3c": "deploy-1a2b3c",
    "sa:": "",
    "sa::builder": "",
    "visa:ci": "",
    "ann@acme.example": "",
    "jti-1": "",
    "acme/user:u-1": "",
    "acme/group:sa:ci": "",
}


def _gate_bot(monkeypatch: pytest.MonkeyPatch, subject: str) -> str:
    """The bot `authz.check_acted_for` asks the state of for an acted-for `subject`: ''
    when it asks none, or refuses the subject as naming no bot."""
    from server.auth import authz
    from server.auth.jwt import AuthInfo, Role
    from server.core import grant_cache

    asked: list[str] = []

    async def remembered(key: Any, read: Any) -> bool:
        if key[0] == "bot":  # a person's email is asked of SCIM under another key
            asked.append(str(key[1]))
        return False

    async def grant_map(org: str, subject: str) -> grant_cache.GrantMap:
        return grant_cache.GrantMap(ranks={}, held=())

    monkeypatch.setattr(authz, "_remembered", remembered)
    monkeypatch.setattr(grant_cache, "grant_map", grant_map)
    monkeypatch.setattr(revocation, "revoked_outright_any_case", lambda subject: False)
    acting = AuthInfo(
        subject=subject,
        org="acme",
        namespaces=("*",),
        roles=(Role.WRITER,),
        is_service_account=True,
        impersonated_by="sa:gateway",
    )
    try:
        asyncio.run(authz.check_acted_for(acting, "acme"))
    except authz.ActedForRefused:
        assert not asked
    return asked[0] if asked else ""


@needs_clickhouse
def test_the_listing_reads_a_bot_from_a_subject_as_the_gate_does(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when the statement's bot of a stored key differs from the bot the acted-for
    gate reads from the key's subject, under its own key, an operator cutoff's or SCIM's;
    an org admin removal's key names no bot."""
    for subject, bot in _BOT_OF.items():
        assert _gate_bot(monkeypatch, subject) == bot, subject
    prefixes = ("", revocation.CUTOFF_PREFIX, revocation.SCIM_PREFIX)
    keys = [prefix + subject for subject in _BOT_OF for prefix in prefixes]
    keys.append(_OA + "acme/sa:ci")
    kept = _stored(tmp_path, monkeypatch, [(key, "") for key in keys])
    read = kept.query_all(
        f"SELECT jti, {revocation._NAMED_BOT} AS bot FROM loom.revoked_tokens FINAL",
        revocation._NAMED_BOT_PARAMS,
    )
    in_statement = {r["jti"]: r["bot"] for r in asyncio.run(read)}
    assert in_statement == {
        **{prefix + subject: bot for subject, bot in _BOT_OF.items() for prefix in prefixes},
        _OA + "acme/sa:ci": "",
    }


@needs_clickhouse
def test_named_orgs_include_the_org_of_each_bot_subject(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when the orgs a listing asks leave out the org of a registered bot a row
    names, or hold an org for an `sa:` subject that is no registered bot's."""
    keys = (
        ("jti-1", ""),
        ("sa:deploy-1a2b3c", ""),
        (revocation.CUTOFF_PREFIX + "sa:acme-ci", "acme"),
    )
    _stored(tmp_path, monkeypatch, keys)
    assert asyncio.run(revocation.named_orgs()) == ["acme"]
    more = (*keys, ("SA:Globex-Old:builder", "globex"), ("acme/user:u-1", "acme"))
    _stored(tmp_path / "more", monkeypatch, more)
    assert sorted(asyncio.run(revocation.named_orgs())) == ["acme", "globex"]


# Rows whose key names no bot, oldest first: (key, who revoked it, the org of the registered
# bot the revoker is, '' for none). A bot and an agent that end their own token store its
# id as the key and their subject as the revoker; an admin route stores `admin:` and an
# op `process:` before the subject of the bot that called it.
_REVOKED_BY = (
    ("jti-1", "admin:ops", ""),
    ("jti-acme", "sa:acme-ci", "acme"),
    ("jti-globex", "sa:globex-ci", "globex"),
    ("jti-agent", "sa:globex-old:builder", "globex"),
    ("jti-case", "SA:Globex-CI", "globex"),
    ("ann@acme.example", "admin:sa:globex-ci", "globex"),
    (_OA + "acme/al@acme.example", "process:sa:globex-ci", "globex"),
    # A person's own token is no registered bot's, and a session's row names no subject.
    ("jti-own", "sa:deploy-1a2b3c", ""),
    ("jti-2", "oauth", ""),
)


def _revokers(answer: Any) -> list[str]:
    """Who revoked each listed row, in the answer's order."""
    assert answer.status_code == 200, answer.text
    return [r["revoked_by"] for r in answer.json()["revocations"]]


def _stored_by(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rows: Any = _REVOKED_BY) -> None:
    _stored(
        tmp_path,
        monkeypatch,
        [(key, "") for key, _, _ in rows],
        by={key: by for key, by, _ in rows},
    )


@needs_clickhouse
def test_revocations_leave_out_a_row_a_refusing_orgs_bot_revoked(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when a row whose revoker is a bot registered in an org that refuses the
    caller, or one of its agents, is listed: under a token id, a person's subject or an
    org admin removal of an admitting org, in any letter case, after `admin:` or
    `process:`; when a row an admitting org's bot revoked is left out; or when the rows
    are left out after `limit` is applied."""
    _stored_by(tmp_path, monkeypatch)
    asked = _refusing(monkeypatch, "globex")
    answer = _client().get("/v1/admin/revocations", headers=_as_admin())
    kept = [by for _, by, org in reversed(_REVOKED_BY) if org in ("", "acme")]
    assert _revokers(answer) == kept == ["oauth", "sa:deploy-1a2b3c", "sa:acme-ci", "admin:ops"]
    assert "globex" not in answer.text.lower()
    # The org of a revoker's bot is asked as the org a key names is.
    assert asked == [None, "acme", "globex"]
    assert sorted(asyncio.run(revocation.named_orgs())) == ["acme", "globex"]

    # The three newest of the rows left: five newer rows name a bot of the refusing org.
    page = _client().get("/v1/admin/revocations?limit=3", headers=_as_admin())
    assert _revokers(page) == kept[:3]


@needs_clickhouse
@pytest.mark.parametrize("auth", [True, False])
def test_revocations_list_a_row_a_bot_revoked_where_its_org_admits_the_caller(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, auth: bool
) -> None:
    """Fails when a row a registered bot revoked is left out for a caller every org
    admits, whose listing asks the org of each revoker's bot, or with auth off."""
    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: auth)
    _stored_by(tmp_path, monkeypatch)
    asked = _refusing(monkeypatch)
    answer = _client().get("/v1/admin/revocations", headers=_as_admin() if auth else {})
    assert _revokers(answer) == [by for _, by, _ in reversed(_REVOKED_BY)]
    assert asked == ([None, "acme", "globex"] if auth else [])


@needs_clickhouse
def test_revocations_of_a_deployment_with_one_org_list_the_rows_its_bots_revoked(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when a deployment whose bots are all of one org, which admits the caller,
    lists fewer rows than it stores."""
    rows = (
        ("jti-1", "admin:ops"),
        ("jti-acme", "sa:acme-ci"),
        ("sa:acme-ci", "admin:sa:acme-ci"),
        ("jti-own", "sa:deploy-1a2b3c"),
    )
    _stored(
        tmp_path,
        monkeypatch,
        [(key, "") for key, _ in rows],
        by=dict(rows),
        bots=(("acme-ci", "acme"),),
    )
    asked = _refusing(monkeypatch)
    answer = _client().get("/v1/admin/revocations", headers=_as_admin())
    assert _revokers(answer) == [by for _, by in reversed(rows)]
    assert asked == [None, "acme"]


@needs_clickhouse
def test_the_listing_reads_a_revokers_bot_as_it_reads_a_subjects(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when the statement's bot of a stored revoker differs from the bot of the
    subject it holds (`_BOT_OF`): bare, as a token that ends itself stores it, after
    `admin:`, as the platform-admin routes store their caller, and as an op's actor
    (`trust.actor_for`); a revoker that holds no subject names no bot."""
    from types import SimpleNamespace

    from server.memory.domain import trust

    forms: dict[str, str] = {"oauth": "", "scim": "", "cli:root": "", "triage": ""}
    forms[admin_account_routes._by(None)] = ""
    for subject, bot in _BOT_OF.items():
        forms[subject] = bot
        forms[admin_account_routes._by(SimpleNamespace(subject=subject))] = bot  # type: ignore[arg-type]
        for machine in (True, False):
            forms[trust.actor_for(subject, is_service_account=machine)] = bot
    by = {f"jti-{n}": form for n, form in enumerate(forms)}
    kept = _stored(tmp_path, monkeypatch, [(key, "") for key in by], by=by)
    read = kept.query_all(
        f"SELECT revoked_by, {revocation._REVOKER_BOT} AS bot FROM loom.revoked_tokens FINAL",
        revocation._REVOKER_BOT_PARAMS,
    )
    assert {r["revoked_by"]: r["bot"] for r in asyncio.run(read)} == forms


# ---- workers.status --------------------------------------------------------------


def _directory(monkeypatch: pytest.MonkeyPatch, *orgs: str) -> None:
    """A namespace directory that holds `orgs`."""

    async def directory_orgs(**_: Any) -> list[str]:
        return list(orgs)

    monkeypatch.setattr(admin_routes.admin_repo, "directory_orgs", directory_orgs)


def _passes(
    monkeypatch: pytest.MonkeyPatch,
    details: dict[tuple[str, str], PassDetail],
    stored: tuple[dict[str, Any], ...] = (),
    directory: tuple[str, ...] = ("acme", "globex"),
) -> None:
    """The document anchor pass details `workers.status` reads, the `stored` rows of
    `loom.worker_status`, and a namespace directory that holds the orgs of `directory`."""

    async def state_rows(keys: Any, **_: Any) -> Any:
        return {PASS_KEY: {k: StateEntry(detail=d.to_json()) for k, d in details.items()}}, 0

    async def counts(pairs: Any, *, since_s: int) -> dict[Any, Any]:
        return {}

    async def latest_rows(**_: Any) -> list[dict[str, Any]]:
        return list(stored)

    async def counts_reading(worker: str, **_: Any) -> dict[str, Any]:
        return {"passes": 0}

    _directory(monkeypatch, *directory)
    monkeypatch.setattr(code, "state_rows_for_keys", state_rows)
    monkeypatch.setattr(anchor_pass, "repo_for_namespace", lambda org, cns: None)
    monkeypatch.setattr(anchor_pass.document_marks, "repository_counts", counts)
    monkeypatch.setattr(status_store, "latest_rows", latest_rows)
    monkeypatch.setattr(status_store, "counts_reading", counts_reading)


_TWO_ORGS = {
    ("acme", "code-acme-app"): PassDetail(outcome="ok", head="a" * 40),
    ("globex", "code-globex-app"): PassDetail(outcome="failed", head="b" * 40, error="GitError"),
}


def _anchors(answer: Any) -> dict[str, Any]:
    assert answer.status_code == 200, answer.text
    workers = answer.json()["workers"]
    assert workers["embedding_worker"]["state"]  # the rest of the status answers
    return workers["code_doc_anchors"]


def test_workers_status_lists_the_repositories_of_admitted_orgs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _passes(monkeypatch, _TWO_ORGS)
    asked = _refusing(monkeypatch, "globex")
    entry = _anchors(_client().get("/v1/admin/workers.status", headers=_as_admin()))
    assert [(r["org"], r["code_namespace"]) for r in entry["repositories"]] == [
        ("acme", "code-acme-app")
    ]
    # Each org is asked once for the repositories and once for the text of the passes.
    assert asked == [None, "acme", "globex", "acme", "globex"]


def test_the_repository_cap_counts_listed_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    """Failing repositories lead the list: more of them than the cap in an org that
    refuses the caller do not push out the one repository the caller may read."""
    failing = {
        ("globex", f"code-globex-{n}"): PassDetail(outcome="failed", head="b" * 40)
        for n in range(anchor_pass.REPOSITORY_ROWS_MAX + 1)
    }
    _passes(monkeypatch, {**failing, ("acme", "code-acme-app"): PassDetail(outcome="ok")})
    _refusing(monkeypatch, "globex")
    entry = _anchors(_client().get("/v1/admin/workers.status", headers=_as_admin()))
    assert [(r["org"], r["code_namespace"]) for r in entry["repositories"]] == [
        ("acme", "code-acme-app")
    ]


def test_an_unreadable_decision_leaves_the_repositories_out_of_a_status_that_answers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _passes(monkeypatch, _TWO_ORGS)
    _refusing(monkeypatch, unreadable="globex")
    entry = _anchors(_client().get("/v1/admin/workers.status", headers=_as_admin()))
    assert "repositories" not in entry


def test_with_no_org_admitted_workers_status_lists_no_repository(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _passes(monkeypatch, _TWO_ORGS)
    _refusing(monkeypatch, "acme", "globex")
    entry = _anchors(_client().get("/v1/admin/workers.status", headers=_as_admin()))
    assert entry["repositories"] == []


def test_with_auth_off_workers_status_lists_every_repository(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: False)
    _passes(monkeypatch, _TWO_ORGS)
    _refusing(monkeypatch, "globex")
    entry = _anchors(_client().get("/v1/admin/workers.status"))
    assert sorted(r["org"] for r in entry["repositories"]) == ["acme", "globex"]


# ---- workers.status: the text of a pass ------------------------------------------


@pytest.fixture
def registry() -> Any:
    """This process's worker registry, empty before and after the case."""
    get_registry().reset()
    yield get_registry()
    get_registry().reset()


def _stored_pass(
    monkeypatch: pytest.MonkeyPatch,
    worker: str,
    run: Callable[[], dict[str, Any]],
    *,
    streak: int = 0,
) -> dict[str, Any]:
    """The `loom.worker_status` row the supervisor queues for a pass of `worker` that ran
    `run` and recorded the outcome it returned."""
    queued: list[dict[str, Any]] = []
    monkeypatch.setattr(
        status_store,
        "record_pass",
        lambda name, **fields: queued.append(status_store.build_row(name, **fields)),
    )
    with pass_context.ensure_pass(worker) as ctx:
        pass_context.record_outcome(worker, run())
        supervisor._record_status_row(
            worker,
            started=time.monotonic() - 3,
            success=True,
            partial=ctx,
            state=supervisor.LoopState(),
            streak=streak,
        )
    return queued[0]


def _anchor_pass() -> dict[str, Any]:
    """A document anchor pass that failed on one repository of `globex` and skipped
    another."""
    result = anchor_pass.AnchorPassResult(repositories=2, rechecked=7)
    pass_context.set_namespace("code-globex-app")
    result.failed(
        "globex/code-globex-app: clone refused",
        RuntimeError("clone of globex/app refused"),
        "code-globex-app:anchors",
    )
    result.skip("globex/code-globex-web", "no mirror on this host")
    return result.as_dict()


def _gap_pass() -> dict[str, Any]:
    pass_context.set_namespace("globex/handbook")
    pass_context.note_failure(RuntimeError("the model refused globex"), "globex/handbook")
    return {"namespaces": 4, "last": "globex/handbook", "behind": True}


def _globex_passes(monkeypatch: pytest.MonkeyPatch, registry: Any) -> tuple[dict[str, Any], ...]:
    """Two stored passes and two passes of this process whose text names `globex`."""
    registry.record_failure(
        "identity_index_reconcile", duration_ms=12, exc=RuntimeError("globex: router unreachable")
    )
    registry.record_success(
        "embedding_worker", duration_ms=8, outcome={"embedded": 5, "org": "globex", "idle": False}
    )
    return (
        _stored_pass(monkeypatch, "code_doc_anchors", _anchor_pass, streak=2),
        _stored_pass(monkeypatch, "knowledge_gaps", _gap_pass),
    )


def _workers(answer: Any) -> dict[str, dict[str, Any]]:
    assert answer.status_code == 200, answer.text
    body = answer.json()
    assert set(body["store"]) == {"table", "rows", "reporters", "in_process", "from_store"}
    workers: dict[str, dict[str, Any]] = body["workers"]
    assert all(w["state"] in status_store.WORKER_STATES for w in workers.values())
    return workers


def _is_cut(entry: dict[str, Any]) -> bool:
    """Whether `entry` is in the cut form: no error text, no namespace, and only numbers
    and flags in its outcome and its detail."""
    detail = json.loads(entry.get("detail") or "{}")
    numbers = {**detail, **entry.get("last_outcome", {})}
    return (
        "last_error" not in entry
        and "namespace" not in entry
        and all(isinstance(v, bool | int | float) for v in numbers.values())
    )


# What a merged entry carries beside the text: read from the whole row, served to everyone.
_SERVED_TO_ALL = (
    "state",
    "last_error_kind",
    "last_pass_status",
    "consecutive_failures",
    "partial_failures",
    "items_planned",
    "items_done",
    "rows_written",
    "llm_calls",
    "spent_usd",
)


def test_worker_status_text_is_served_only_where_every_org_admits_the_caller(
    monkeypatch: pytest.MonkeyPatch, registry: Any
) -> None:
    """Fails when a worker's error text, namespace, or a string of its outcome or detail
    is served to a caller one org refuses, or when the cut changes a state or a count."""
    _passes(monkeypatch, _TWO_ORGS, stored=_globex_passes(monkeypatch, registry))
    whole = _workers(_client().get("/v1/admin/workers.status", headers=_as_admin()))
    _refusing(monkeypatch, "globex")
    answer = _client().get("/v1/admin/workers.status", headers=_as_admin())
    workers = _workers(answer)
    assert all(_is_cut(entry) for entry in workers.values())
    assert "globex" not in answer.text and "handbook" not in answer.text
    for name, entry in whole.items():
        for key in _SERVED_TO_ALL:
            assert workers[name].get(key) == entry.get(key), (name, key)

    anchors = workers["code_doc_anchors"]
    assert (anchors["last_error_kind"], anchors["state"]) == ("RuntimeError", "degraded")
    assert (anchors["consecutive_failures"], anchors["partial_failures"]) == (2, 1)
    assert anchors["last_pass_status"] == "partial"
    kept = json.loads(anchors["detail"])
    assert (kept["repositories"], kept["rechecked"], kept["errors"]) == (2, 7, 1)
    assert "skipped" not in kept
    gaps = workers["knowledge_gaps"]
    assert json.loads(gaps["detail"]) == {"namespaces": 4, "behind": True}
    assert (gaps["last_error_kind"], gaps["last_pass_status"]) == ("RuntimeError", "partial")
    reconcile = workers["identity_index_reconcile"]
    assert (reconcile["last_error_kind"], reconcile["consecutive_failures"]) == ("RuntimeError", 1)
    assert workers["embedding_worker"]["last_outcome"] == {"embedded": 5, "idle": False}


def _whole(workers: dict[str, dict[str, Any]]) -> None:
    """The four passes of `_globex_passes`, each with the text it wrote."""
    anchors = workers["code_doc_anchors"]
    assert anchors["last_error"] == "code-globex-app:anchors: clone of globex/app refused"
    assert anchors["namespace"] == "code-globex-app"
    assert "globex/code-globex-web" in json.loads(anchors["detail"])["skipped"]
    assert workers["knowledge_gaps"]["namespace"] == "globex/handbook"
    assert json.loads(workers["knowledge_gaps"]["detail"])["last"] == "globex/handbook"
    reconcile = workers["identity_index_reconcile"]
    assert reconcile["last_error"] == "RuntimeError: globex: router unreachable"
    assert workers["embedding_worker"]["last_outcome"]["org"] == "globex"


def test_worker_status_is_whole_where_every_org_admits_the_caller(
    monkeypatch: pytest.MonkeyPatch, registry: Any
) -> None:
    """Fails when the text is cut for a caller no org refuses."""
    _passes(monkeypatch, _TWO_ORGS, stored=_globex_passes(monkeypatch, registry))
    _refusing(monkeypatch)
    _whole(_workers(_client().get("/v1/admin/workers.status", headers=_as_admin())))


def test_worker_status_is_whole_with_auth_off(
    monkeypatch: pytest.MonkeyPatch, registry: Any
) -> None:
    """Fails when the text is cut with auth off, or when a read that has no subject to
    decide for reads the directory or asks a decision."""
    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: False)
    _passes(monkeypatch, _TWO_ORGS, stored=_globex_passes(monkeypatch, registry))

    async def unread(**_: Any) -> list[str]:
        raise AssertionError("the directory is not read with auth off")

    async def undecided(auth: Any, *, org: str | None = None) -> bool:
        raise AssertionError("no decision is asked with auth off")

    monkeypatch.setattr(admin_routes.admin_repo, "directory_orgs", unread)
    monkeypatch.setattr(scim, "refuses_auth", undecided)
    _whole(_workers(_client().get("/v1/admin/workers.status")))


@pytest.mark.parametrize("unread", ["the directory", "one decision"])
def test_worker_status_cuts_the_text_while_it_cannot_tell(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    registry: Any,
    unread: str,
) -> None:
    """Fails when an org list or a decision that cannot be read serves the text, or
    answers anything but a 200 with every worker's state, or when a directory read that
    failed leaves the log without the class of what failed."""
    _passes(monkeypatch, _TWO_ORGS, stored=_globex_passes(monkeypatch, registry))
    if unread == "the directory":

        async def directory_orgs(**_: Any) -> list[str]:
            raise OSError("ClickHouse is unreachable")

        monkeypatch.setattr(admin_routes.admin_repo, "directory_orgs", directory_orgs)
    else:
        _refusing(monkeypatch, unreadable="globex")
    with caplog.at_level(logging.WARNING, logger=admin_routes.__name__):
        answer = _client().get("/v1/admin/workers.status", headers=_as_admin())
    assert all(_is_cut(entry) for entry in _workers(answer).values())
    assert "handbook" not in answer.text and "router unreachable" not in answer.text
    if unread == "the directory":
        assert "OSError" in caplog.text


_MARK = "zq-marked-text"
# Every key of a worker's entry in the route's answer, by what the cut form does with
# it: `dropped` and `numbers` hold what a pass wrote; `kept` holds a number, a time, a
# word of a closed set, a sentence of the build, the class of a failure or what the
# process stamps on its own rows; `per org` is listed by its own rule, the repositories
# of the orgs that admit the caller.
_ENTRY_KEYS = {
    "last_error": "dropped",
    "namespace": "dropped",
    "detail": "numbers",
    "last_outcome": "numbers",
    "name": "kept",
    "total_runs": "kept",
    "reporters": "kept",
    "max_pass_seconds": "kept",
    "last_run_at": "kept",
    "last_duration_ms": "kept",
    "last_error_kind": "kept",
    "consecutive_failures": "kept",
    "last_pass_status": "kept",
    "rows_written": "kept",
    "items_done": "kept",
    "items_planned": "kept",
    "llm_calls": "kept",
    "spent_usd": "kept",
    "partial_failures": "kept",
    "reporting_from": "kept",
    "trigger": "kept",
    "process": "kept",
    "build_commit": "kept",
    "source": "kept",
    "enabled": "kept",
    "effective": "kept",
    "interval_seconds": "kept",
    "idle_interval_seconds": "kept",
    "disabled_reason": "kept",
    "disabled_detail": "kept",
    "outside_mode": "kept",
    "description": "kept",
    "state": "kept",
    "counts": "kept",
    "counts_28d": "kept",
    "repositories": "per org",
}
# The keys an entry carries only for a pass that declared counts, which no pass here did.
_ONLY_WITH_COUNTS = {"counts", "counts_28d"}


def _marked_pass() -> dict[str, Any]:
    pass_context.set_namespace(f"namespace-{_MARK}")
    pass_context.note_failure(RuntimeError(f"message {_MARK}"), f"leg-{_MARK}")
    return {"word": _MARK, "nested": {"key": _MARK}, "listed": [_MARK], "count": 3, "flag": True}


def test_the_cut_form_keeps_no_text_a_pass_wrote(
    monkeypatch: pytest.MonkeyPatch, registry: Any
) -> None:
    """The census of the rule. Every free text a pass can write is a marker: a failed
    leg's label, an exception's message, the namespace, an outcome's strings and its
    nested values. Fails when the marker is in the cut answer, when a key the table calls
    kept differs from the whole answer, or when an entry of the route's answer carries a
    key the table does not class."""
    stored = _stored_pass(monkeypatch, "knowledge_gaps", _marked_pass)
    registry.record_failure("embedding_worker", duration_ms=5, exc=RuntimeError(_MARK))
    registry.record_success(
        "code_graph_stats", duration_ms=5, outcome={"word": _MARK, "nested": {"key": _MARK}, "n": 2}
    )
    _passes(monkeypatch, {}, stored=(stored,))
    _refusing(monkeypatch)
    whole = _client().get("/v1/admin/workers.status", headers=_as_admin())
    assert whole.text.count(_MARK) >= 7  # each text input reaches the whole answer
    served = {key for entry in _workers(whole).values() for key in entry}
    assert served | _ONLY_WITH_COUNTS == set(_ENTRY_KEYS)
    _refusing(monkeypatch, "globex")
    cut = _client().get("/v1/admin/workers.status", headers=_as_admin())
    assert _MARK not in cut.text
    for name, entry in _workers(whole).items():
        shown = _workers(cut)[name]
        assert _is_cut(shown)
        for key, value in entry.items():
            if _ENTRY_KEYS[key] == "kept":
                assert shown[key] == value, (name, key)
    assert json.loads(_workers(cut)["knowledge_gaps"]["detail"]) == {"count": 3, "flag": True}


def test_a_detail_that_is_no_json_object_is_cut_to_the_empty_text(
    monkeypatch: pytest.MonkeyPatch, registry: Any
) -> None:
    """A detail cut at its bound is no JSON object and still holds a pass's strings.
    Fails when the cut form serves any of it."""
    stored = _stored_pass(monkeypatch, "knowledge_gaps", _marked_pass)
    cut_short = {**stored, "detail": stored["detail"][:-1]}
    assert _MARK in cut_short["detail"]
    _passes(monkeypatch, {}, stored=(cut_short,))
    _refusing(monkeypatch, "globex")
    answer = _client().get("/v1/admin/workers.status", headers=_as_admin())
    assert _workers(answer)["knowledge_gaps"]["detail"] == ""
    assert _MARK not in answer.text


# ---- ratelimit.set: a namespace's limit ------------------------------------------


@pytest.fixture
def limits(monkeypatch: pytest.MonkeyPatch) -> Any:
    """What `ratelimit.set` stores, in call order, with nothing written; the namespace
    override the case installs in this process's limiter is cleared after it."""
    from server.core import ratelimit, runtime_overrides

    stored: list[tuple[str, tuple[str, ...], Any]] = []

    async def put(kind: str, key: tuple[str, ...], value: Any, **_: Any) -> None:
        stored.append((kind, key, value))

    async def clear(kind: str, key: tuple[str, ...], **_: Any) -> None:
        stored.append((kind, key, None))

    monkeypatch.setattr(runtime_overrides, "put", put)
    monkeypatch.setattr(runtime_overrides, "clear", clear)
    yield stored
    ratelimit.get_limiter().clear_namespace_limit("triage", "memory")


def test_a_namespaces_rate_limit_is_set_only_by_a_caller_every_org_admits(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, limits: list[Any]
) -> None:
    """A namespace's limit names no org and applies to that name in every org. Fails when
    a caller one org refuses installs or clears one, when the refusal differs by the
    namespace's name or names an org, when an unread decision or an unread directory
    answers anything but 503, when a directory read that failed leaves the log without
    the class of what failed, or when a caller every org admits, or one with auth off, is
    refused."""
    from server.core.ratelimit import Limit, get_limiter

    limiter, client = get_limiter(), _client()
    before = limiter._ns_limit_for("triage", "memory")
    install = {"namespace": "triage", "op_class": "memory", "capacity": 2, "rate": 0}
    clear = {"namespace": "triage", "op_class": "memory", "clear": True}
    stored = ("ratelimit.namespace", ("triage", "memory"))
    _directory(monkeypatch, "acme", "globex")

    def post(body: dict[str, Any], headers: dict[str, str] | None = None) -> Any:
        return client.post("/v1/admin/ratelimit.set", json=body, headers=headers)

    _refusing(monkeypatch, "globex")
    bodies = (install, clear, {**install, "namespace": "a-name-no-org-holds"})
    refused = [post(body, _as_admin()) for body in bodies]
    assert [r.status_code for r in refused] == [403, 403, 403]
    assert len({r.text for r in refused}) == 1  # one message, whatever the name
    assert refused[0].json()["detail"]["code"] == "AUTH_INSUFFICIENT"
    assert "globex" not in refused[0].text and "triage" not in refused[0].text
    assert limits == [] and limiter._ns_limit_for("triage", "memory") == before
    # The org arm decides in the org its body names, and names it.
    named = post({"org": "globex", "op_class": "memory", "clear": True}, _as_admin())
    assert named.status_code == 403 and "org 'globex'" in named.text

    _refusing(monkeypatch, unreadable="globex")
    assert post(install, _as_admin()).status_code == 503
    assert limits == [] and limiter._ns_limit_for("triage", "memory") == before

    async def unread(**_: Any) -> list[str]:
        raise OSError("the statement failed")

    _refusing(monkeypatch)
    monkeypatch.setattr(admin_routes.admin_repo, "directory_orgs", unread)
    for body in (install, clear):  # a directory that cannot be read: 503, as a decision's
        caplog.clear()
        with caplog.at_level(logging.WARNING, logger=admin_routes.__name__):
            unknown = post(body, _as_admin())
        code = unknown.json()["detail"]["code"]
        assert (unknown.status_code, code) == (503, "BACKEND_UNAVAILABLE")
        assert "statement failed" not in unknown.text
        assert "OSError" in caplog.text  # the answer says no cause: the log names its class
    assert limits == [] and limiter._ns_limit_for("triage", "memory") == before

    _directory(monkeypatch, "acme", "globex")
    assert post(install, _as_admin()).status_code == 200
    assert limiter._ns_overrides[("triage", "memory")] == Limit(2, 0)
    assert post(clear, _as_admin()).status_code == 200
    assert limits == [(*stored, {"capacity": 2, "rate": 0}), (*stored, None)]
    assert limiter._ns_limit_for("triage", "memory") == before

    # With auth off there is no subject to decide for: nothing is read or asked.
    monkeypatch.setattr(type(admin_routes.settings), "auth_actually_required", lambda self: False)
    _refusing(monkeypatch, "acme", "globex")
    assert post(install).status_code == 200 and post(clear).status_code == 200
    assert len(limits) == 4


@pytest.mark.parametrize(
    ("refusing", "unreadable", "asks", "status"),
    [
        (2, None, 8, 403),  # in the first eight: no second batch is asked
        (9, None, 16, 403),
        (19, None, 20, 403),
        (None, 3, 8, 503),
        (None, None, 20, 200),
    ],
)
def test_the_directory_orgs_are_asked_eight_at_a_time_and_none_after_a_refusal(
    monkeypatch: pytest.MonkeyPatch,
    limits: list[Any],
    refusing: int | None,
    unreadable: int | None,
    asks: int,
    status: int,
) -> None:
    """Fails when a caller's decision is asked in an org after one of an earlier batch
    of eight refused it or could not be read, or when an org is left unasked before the
    caller is admitted."""
    orgs = [f"org-{n:02d}" for n in range(20)]
    _directory(monkeypatch, *reversed(orgs))
    asked = _refusing(
        monkeypatch,
        *([orgs[refusing]] if refusing is not None else []),
        unreadable=orgs[unreadable] if unreadable is not None else "",
    )
    body = {"namespace": "triage", "op_class": "memory", "clear": True}
    answer = _client().post("/v1/admin/ratelimit.set", json=body, headers=_as_admin())
    assert answer.status_code == status, answer.text
    assert asked[0] is None  # the gate's own check, which names no org
    if unreadable is None:
        assert sorted(asked[1:]) == orgs[:asks]
    else:  # the check that cannot be read ends the others of its batch
        assert set(asked[1:]) <= set(orgs[:asks])
    assert len(limits) == (1 if status == 200 else 0)


class _Directory:
    """ClickHouse's loom.namespaces holding acme's rows, for `directory_orgs`."""

    def __init__(self) -> None:
        self.seen: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        self.seen.append((sql, params))
        return [{"org": "acme"}]


async def test_the_directory_orgs_read_the_table_under_clickhouse_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import pg
    from server.insights.store import admin as admin_store

    monkeypatch.setattr(pg, "enabled", lambda: False)
    ch = _Directory()
    assert await admin_store.directory_orgs(ch=ch) == ["acme"]
    assert ch.seen == [("SELECT DISTINCT org FROM loom.namespaces", {})]


async def test_the_directory_orgs_take_an_org_the_mirror_does_not_hold_yet(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when, under Postgres, an org whose rows the mirror still owes is not read
    from the head: a caller would be served what that org was never asked about."""
    from server.core import pg, pg_mirrors
    from server.insights.store import admin as admin_store

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        if "mirror_deliveries" in sql:  # the orgs owing a delivery
            return [{"org": "fresh"}]
        assert sql.startswith("SELECT org FROM loom.namespaces") and args[0] == ["fresh"]
        return [{"org": "fresh"}]

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", fetch)
    ch = _Directory()
    await admin_store.directory_orgs(ch=ch)
    ((sql, params),) = ch.seen
    assert "org NOT IN {mirror_behind:Array(String)}" in sql and "arrayJoin(" in sql
    assert params[pg_mirrors.BEHIND_PARAM] == ["fresh"]
    assert params[f"{pg_mirrors.PATCH_PARAM}0"] == [("fresh",)]


# ---- a suspended org -------------------------------------------------------------


def test_a_read_naming_no_org_keeps_a_suspended_orgs_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Suspension refuses calls made in the org. A read that names no org is a call in no
    one org: fails when it leaves out the rows of a suspended org that admits the caller,
    or when the same read naming that org answers anything but 403 `ORG_SUSPENDED`."""
    from server.core import org_registry

    at = datetime(2026, 1, 2, tzinfo=UTC)

    async def event_orgs(since_seconds: int, **_: Any) -> list[str]:
        return ["acme", "paused"]

    async def events_tail(since: int, limit: int, *, orgs: Any, **_: Any) -> list[dict[str, Any]]:
        row = {"ts": at, "namespace": "ns", "agent": "a", "operation": "memory.get"}
        row |= {"latency_ms": 1, "success": 1, "error_code": "", "request_id": "r"}
        row |= {"trace_id": "", "pack_tokens": None, "pack_sections": {}}
        return [{**row, "org": org} for org in orgs]

    async def hidden(info: Any, orgs: Any) -> list[tuple[str, str]]:
        return []

    async def local_states() -> dict[str, str]:
        return {"paused": "suspended"}

    monkeypatch.setattr(admin_routes.admin_repo, "event_orgs", event_orgs)
    monkeypatch.setattr(admin_routes.admin_repo, "events_tail", events_tail)
    monkeypatch.setattr(admin_routes, "hidden_namespaces", hidden)
    monkeypatch.setattr(org_registry, "local_states", local_states)
    client = _client()
    spanning = client.post("/v1/admin/events.tail", json={}, headers=_as_admin())
    assert spanning.status_code == 200, spanning.text
    assert [r["org"] for r in spanning.json()["rows"]] == ["acme", "paused"]
    named = client.post("/v1/admin/events.tail", json={"org": "paused"}, headers=_as_admin())
    assert (named.status_code, named.json()["detail"]["code"]) == (403, "ORG_SUSPENDED")
