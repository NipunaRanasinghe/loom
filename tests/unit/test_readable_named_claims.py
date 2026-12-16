"""`readable_named_claims` lists exactly the named claims the whole gate lets a
token read: it and `authz.check_authorized(VIEWER, ns)` agree for every kind of
token here. And the default an unaddressed call lands in is one the gate lets it
write, whenever it may write any of its claims. A platform admin's default and the
names it is told leave platform reach out (`test_mcp_default_namespace.py`)."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from server.auth import authz
from server.auth.context import readable_named_claims
from server.auth.jwt import AuthInfo
from server.operations.base import Role
from tests.unit.principals import acting_as

ORG = "o"
RESTRICTED = frozenset({"secret"})

# (subject, namespace) -> live grant rank; 0 is a grant row no longer live.
GRANTS = {
    ("alice", "team"): 2,
    ("alice", "secret"): 1,
    ("alice", "docs"): 1,
    ("alice", "left"): 0,
    ("alice", "gone"): 0,
    ("sa:cli", "team"): 0,
    ("sa:inherits", "team"): 0,
    ("sa:inherits", "solo"): 0,
}


@pytest.fixture(autouse=True)
def _grants(monkeypatch: pytest.MonkeyPatch) -> None:
    import server.auth.delegation as delegation
    import server.auth.service_accounts as service_accounts
    import server.core.grant_cache as grant_cache
    import server.identity.app.namespace_classification as nc

    async def _read(org: str, subject: str) -> grant_cache.GrantMap:
        return grant_cache.GrantMap(ranks={ns: r for (s, ns), r in GRANTS.items() if s == subject})

    async def _grant_role_for(org: str, namespace: str, subject: str) -> Role | None:
        rank = GRANTS.get((subject, namespace), 0)
        return {1: Role.VIEWER, 2: Role.WRITER, 3: Role.ADMIN}.get(rank)

    async def _inheriting_creator(org: str, subject: str, **_: Any) -> str | None:
        return "alice" if subject == "sa:inherits" else None

    async def _active(org: str, creator: str) -> bool:
        return True

    async def _restricted_set(org: str) -> frozenset[str]:
        return RESTRICTED

    monkeypatch.setattr(grant_cache, "_read", _read)
    monkeypatch.setattr(authz, "grant_role_for", _grant_role_for)
    monkeypatch.setattr(service_accounts, "inheriting_creator", _inheriting_creator)
    monkeypatch.setattr(delegation, "creator_account_active", _active)
    monkeypatch.setattr(nc, "restricted_set", _restricted_set)


class _NoRows:
    """No saved default and no ranked grants: the default comes from the claims."""

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        return None

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        return []


@pytest.fixture()
def _default_inputs(monkeypatch: pytest.MonkeyPatch) -> None:
    import server.auth.aliases as aliases
    import server.core.ch as chmod
    import server.identity.app.namespace_kinds as nk
    from server.settings import settings

    async def _aliases(org: str, subject: str, *, ch: Any = None) -> list[str]:
        return [subject]

    async def _kinds(org: str) -> dict[str, str]:
        return {}

    monkeypatch.setattr(aliases, "subject_aliases", _aliases)
    monkeypatch.setattr(nk, "kind_map", _kinds)
    monkeypatch.setattr(chmod, "get_client", lambda: _NoRows())
    monkeypatch.setattr(settings, "identity_provider", "trust-network")


def _token(subject: str, namespaces: tuple[str, ...], **kw: Any) -> AuthInfo:
    base: dict[str, Any] = {"org": ORG, "roles": (Role.WRITER,), "is_service_account": False}
    return AuthInfo(subject=subject, namespaces=namespaces, **{**base, **kw})


TOKENS = {
    "flat human": _token("alice", ("team", "home", "gone")),
    "scoped human": _token(
        "alice", ("team", "gone"), ns_roles=(("team", "viewer"), ("gone", "writer"))
    ),
    "delegated, own grant revoked, creator holds it": _token(
        "sa:cli", ("team",), creator="alice", is_service_account=True
    ),
    "delegated, creator lost it": _token(
        "sa:cli", ("left", "team"), creator="alice", is_service_account=True
    ),
    "inheriting service account, own claim capped": _token(
        "sa:inherits", ("team", "solo"), is_service_account=True
    ),
    "restricted claims": _token("alice", ("secret", "team")),
    "restricted claim without a grant": _token("bob", ("secret", "home")),
    "delegated restricted claim": _token(
        "sa:cli", ("secret", "team"), creator="alice", is_service_account=True
    ),
    "delegated, creator only reads the first claim": _token(
        "sa:cli", ("docs", "team"), creator="alice", is_service_account=True
    ),
    "token of another org": _token("alice", ("team", "home"), org="other"),
    "org-wide token": _token("alice", ("secret", "team"), org="*"),
}


async def _gate_admits(token: AuthInfo, role: Role, namespace: str, org: str = ORG) -> bool:
    try:
        await authz.check_authorized(token, role, org, namespace)
    except PermissionError:
        return False
    return True


async def _gate_reads(token: AuthInfo, namespace: str) -> bool:
    return await _gate_admits(token, Role.VIEWER, namespace)


@pytest.mark.parametrize("kind", list(TOKENS))
def test_the_named_claims_are_the_ones_the_gate_lets_the_token_read(kind: str) -> None:
    token = TOKENS[kind]

    async def _both() -> tuple[list[str], list[str]]:
        admitted = [ns for ns in token.namespaces if await _gate_reads(token, ns)]
        return await readable_named_claims(token, ORG), admitted

    readable, admitted = asyncio.run(_both())
    assert readable == admitted


@pytest.mark.parametrize("kind", list(TOKENS))
def test_the_default_is_one_the_gate_lets_the_token_write(_default_inputs, kind: str) -> None:
    from server.auth.context import caller_org
    from server.identity.app.caller_home import default_and_readable

    token = TOKENS[kind]
    org = caller_org(token) or ORG

    async def _check() -> tuple[str, bool, bool]:
        default, _ = await default_and_readable(token, org)
        writes_somewhere = any(
            [await _gate_admits(token, Role.WRITER, ns, org) for ns in token.namespaces]
        )
        writes_default = bool(default) and await _gate_admits(token, Role.WRITER, default, org)
        return default, writes_somewhere, writes_default

    default, writes_somewhere, writes_default = asyncio.run(_check())
    if writes_somewhere:
        assert writes_default, default
    elif default:  # a token that writes nowhere still reads its default
        assert asyncio.run(_gate_admits(token, Role.VIEWER, default, org)), default


def test_a_delegated_default_skips_a_claim_its_creator_only_reads(_default_inputs) -> None:
    # alice reads `docs` but writes `team`: the write home is `team`.
    from server.identity.app.caller_home import default_namespace

    token = TOKENS["delegated, creator only reads the first claim"]
    assert asyncio.run(default_namespace(token, ORG)) == "team"


def test_the_cases_cover_both_outcomes() -> None:
    # Guard against a fixture that admits (or refuses) everything.
    async def _outcomes() -> set[bool]:
        return {await _gate_reads(t, ns) for t in TOKENS.values() for ns in t.namespaces}

    assert asyncio.run(_outcomes()) == {True, False}


def test_no_token_names_nothing() -> None:
    assert asyncio.run(readable_named_claims(None, ORG)) == []


def _saved_and_ranked(
    monkeypatch: pytest.MonkeyPatch, saved: str, rows: dict[str, list[str]] | None = None
) -> None:
    """alice's saved pick in the namespace picker, and each subject's live grants as the
    ranking lists them."""
    import server.identity.app.caller_defaults as caller_defaults

    async def _saved(org: str, subject: str, *, ch: Any = None) -> str:
        return saved if subject == "alice" else ""

    async def _ranked(org: str, subs: list[str], *, ch: Any = None) -> list[dict[str, str]]:
        return [{"namespace": ns, "role": "writer"} for s in subs for ns in (rows or {}).get(s, [])]

    monkeypatch.setattr(caller_defaults, "saved_default", _saved)
    monkeypatch.setattr(caller_defaults, "ranked_grants", _ranked)


def _default(token: AuthInfo) -> str:
    from server.identity.app.caller_home import default_namespace

    return asyncio.run(default_namespace(token, ORG))


def test_a_saved_pick_the_subject_writes_but_the_creator_only_reads_is_no_default(
    _default_inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The gate decides a delegated token on its creator: alice only reads `docs`.
    monkeypatch.setitem(GRANTS, ("sa:cli", "docs"), 2)
    _saved_and_ranked(monkeypatch, "docs")
    assert _default(TOKENS["delegated, creator only reads the first claim"]) == "team"


def test_a_saved_restricted_pick_the_token_cannot_write_leaves_the_writable_claim(
    _default_inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    # alice writes `secret`, but the token's own subject holds no grant there.
    monkeypatch.setitem(GRANTS, ("alice", "secret"), 2)
    _saved_and_ranked(monkeypatch, "secret")
    assert _default(TOKENS["delegated restricted claim"]) == "team"


def test_a_wildcard_delegated_default_ignores_the_subjects_own_grants(
    _default_inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(GRANTS, ("bot", "botspace"), 3)
    _saved_and_ranked(monkeypatch, "", {"bot": ["botspace"], "alice": ["team"]})
    token = _token("bot", ("*",), creator="alice")
    assert _default(token) == "team"
    asyncio.run(authz.check_authorized(token, Role.WRITER, ORG, "team"))


def test_a_flat_service_account_reads_its_claims_through_its_creator(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.auth.service_accounts as service_accounts

    calls: list[str] = []

    async def _counted(org: str, subject: str, **_: Any) -> str | None:
        calls.append(subject)
        return "alice"

    monkeypatch.setattr(service_accounts, "inheriting_creator", _counted)
    monkeypatch.setitem(GRANTS, ("sa:inherits", "left"), 0)
    token = _token("sa:inherits", ("team", "solo", "left"), is_service_account=True)
    assert asyncio.run(readable_named_claims(token, ORG)) == ["team"]
    assert set(calls) == {"sa:inherits"}


@pytest.mark.parametrize("postgres", [False, True])
def test_a_platform_admins_claims_name_no_namespace_of_another_org(
    monkeypatch, postgres: bool
) -> None:
    """Platform authority reaches another org's `team`; the claim's `team` is a namespace
    of the admin's own org, so neither the named claims nor an `all_mine` fan-out there
    takes it as the caller's. A grant held there under the admin's name counts, as it
    does at the gate: read on each request by a ClickHouse-only deployment, from the
    grant map of the org asked for under Postgres."""
    import server.core.grant_cache as grant_cache
    from server.auth import context
    from server.core import pg

    async def _granted(org: str, subjects: list[str]) -> set[str]:
        assert not postgres, "the Postgres mode reads no grant of its own"
        return {"docs"} if org == ORG else set()

    async def _read(org: str, subject: str) -> grant_cache.GrantMap:
        return grant_cache.GrantMap(ranks={"docs": 1} if (org, subject) == (ORG, "alice") else {})

    async def _aliases(org: str, subject: str, *, ch: Any = None) -> list[str]:
        return [subject]

    monkeypatch.setattr(context, "_granted_namespaces", _granted)
    monkeypatch.setattr("server.auth.aliases.subject_aliases", _aliases)
    admin = _token("alice", ("team", "home"), org="other", roles=(Role.PLATFORM_ADMIN,))
    assert asyncio.run(_gate_reads(admin, "team"))
    assert asyncio.run(readable_named_claims(admin, ORG)) == []
    assert asyncio.run(readable_named_claims(admin, "other")) == ["team", "home"]
    # The fixture's map holds alice's grants in every org; this one, only in ORG.
    grant_cache.clear()
    monkeypatch.setattr(grant_cache, "_read", _read)
    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    with acting_as(admin):
        assert asyncio.run(context.resolve_my_namespaces(ORG)) == ["docs"]


@pytest.mark.parametrize(
    "extra",
    [
        {"session_id": "s", "first_party": False},  # a third-party client's session
        {"ns_roles": (("board", "admin"), ("home", "admin"))},  # a scoped token
    ],
    ids=["third-party session", "scoped"],
)
def test_a_role_only_platform_admin_reads_nothing_in_another_org(
    extra: dict[str, Any],
) -> None:
    """A token holding `platform_admin` it does not wield counts it as writer: the org-wide
    rollup reads none of another org, as the gate admits none of its namespaces by the
    names its claim shares with them."""
    from server.auth import context

    admin = _token("alice", ("board", "home"), org="other", roles=(Role.PLATFORM_ADMIN,), **extra)
    assert not context.reads_every_namespace(admin, ORG)
    assert not asyncio.run(_gate_reads(admin, "board"))
    with acting_as(admin):
        assert not asyncio.run(context.resolve_org_scope(ORG)).accessible


def test_a_token_with_a_role_map_never_reads_an_org_whole() -> None:
    """A token scoped to namespaces reads as a member does, whatever its flat roles and
    claim: the org-wide rollup reads the namespaces its map lets it read, as the gate
    reads its role on a namespace from its map, and its subject's grants add none."""
    from server.auth import context

    claims: dict[str, Any] = {"namespaces": ("*", "team"), "roles": (Role.ORG_ADMIN,)}
    mapped = _token("alice", **claims, ns_roles=(("team", "viewer"),))
    assert not context.reads_every_namespace(mapped, ORG)
    assert not asyncio.run(_gate_reads(mapped, "docs"))
    with acting_as(mapped):
        scope = asyncio.run(context.resolve_org_scope(ORG))
    assert scope.accessible and scope.params == {"ns_list": ["team"]}
    # No subject changes nothing: a token with a map is never the auth-off caller.
    with acting_as(_token("", **claims, ns_roles=(("team", "viewer"),))):
        nameless = asyncio.run(context.resolve_org_scope(ORG))
    assert nameless.accessible and nameless.params == {"ns_list": ["team"]}
    # The same claims without the map read the org whole.
    assert context.reads_every_namespace(_token("alice", **claims), ORG)


def test_no_claim_names_the_placeholder() -> None:
    """A row that belongs to no namespace is filed under `-`, so `-` is no namespace a
    claim names, with a role map or without: a listing built from the named claims never
    binds it."""
    from server.auth import context

    assert context.named_claims(_token("alice", ("-", "team", "", "*")), ORG) == ["team"]
    mapped = _token("alice", ("-", "team"), ns_roles=(("-", "viewer"), ("team", "viewer")))
    assert context.named_claims(mapped, ORG) == ["team"]
    assert asyncio.run(readable_named_claims(mapped, ORG)) == ["team"]
    with acting_as(mapped):
        scope = asyncio.run(context.resolve_org_scope(ORG))
    assert scope.accessible and scope.params == {"ns_list": ["team"]}


def test_a_role_map_that_names_only_the_placeholder_reads_no_namespace() -> None:
    """An empty list of names is no scope at all: the org-wide rollup answers that the
    caller reads nothing, never the unscoped filter."""
    from server.auth import context

    with acting_as(_token("alice", ("-",), ns_roles=(("-", "viewer"),))):
        assert asyncio.run(context.resolve_my_namespaces(ORG)) == []
        scope = asyncio.run(context.resolve_org_scope(ORG))
    assert not scope.accessible and (scope.where, scope.params) == ("", {})


def test_only_a_server_without_sign_in_takes_the_unscoped_org_filter() -> None:
    """The org-wide rollup's unscoped filter belongs to a server without sign-in, where no
    context is bound. A bound context reads by its role or as a member, with a subject or
    without: a flat one without a subject is a member of nothing."""
    from server.auth import context
    from server.core.naming import not_reserved_sql

    with acting_as(_token("", ("team",))):
        assert asyncio.run(context.resolve_my_namespaces(ORG)) == []
        nameless = asyncio.run(context.resolve_org_scope(ORG))
    assert not nameless.accessible and (nameless.where, nameless.params) == ("", {})
    with acting_as(None):
        unbound = asyncio.run(context.resolve_org_scope(ORG))
    assert unbound.accessible and unbound.where == f" AND {not_reserved_sql()}"
    assert unbound.params == {}


@pytest.mark.parametrize(
    "admin",
    [
        _token("", ("*",), roles=(Role.ORG_ADMIN,)),
        _token("", ("team",), roles=(Role.PLATFORM_ADMIN,)),
    ],
    ids=["org admin with a * claim", "platform admin"],
)
def test_an_admin_context_without_a_subject_reads_the_org_by_its_role(admin: AuthInfo) -> None:
    """A bound context that reads the org whole by its role is answered
    `every_namespace_scope`, with a subject or without: the restricted namespace it holds
    no grant on is hidden. Only a request with no context bound takes the unscoped filter."""
    from server.auth import context

    assert context.reads_every_namespace(admin, ORG)
    with acting_as(admin):
        scope = asyncio.run(context.resolve_org_scope(ORG))
        by_role = asyncio.run(context.every_namespace_scope(ORG))
    assert scope == by_role
    assert scope.accessible and scope.params["ns_hidden"] == sorted(RESTRICTED)
    with acting_as(None):
        unbound = asyncio.run(context.resolve_org_scope(ORG))
    assert unbound.params == {} and scope.where != unbound.where
