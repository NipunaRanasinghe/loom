"""Audit-list namespace scoping: a named namespace takes the same gate a read
of it would (`row_in_scope`), so a non-member, a collection the caller holds no
grant on and a delegated token whose creator is gone all get an empty page —
while wildcard/operator tokens and grantees still read.

audit.list sets skip_namespace_authz=True (so the org-wide namespace=None
fan-out works), so the handler is the only thing standing between a caller and
a foreign namespace's audit trail. CH-free.
"""

from __future__ import annotations

import pytest

from server.auth.jwt import AuthInfo
from server.operations.base import Role


def _auth(subject: str, namespaces: tuple[str, ...], roles: tuple[Role, ...]) -> AuthInfo:
    return AuthInfo(
        subject=subject,
        org="dev",
        namespaces=namespaces,
        roles=roles,
        is_service_account=False,
    )


class _CH:
    def __init__(self) -> None:
        self.queried = False

    async def query_all(self, *a, **k):
        self.queried = True
        return []


class _Capture(_CH):
    """The last statement `audit.list` ran, and its parameters."""

    def __init__(self) -> None:
        super().__init__()
        self.params: dict = {}
        self.sql = ""

    async def query_all(self, sql, params=None, **k):
        self.sql, self.params = sql, dict(params or {})
        return []


@pytest.fixture()
def member_of_own_ns(monkeypatch) -> _Capture:
    """`own-ns` is what the caller's claim and grants reach: no grant, no cap, no hidden
    restricted namespace. Returns the client the handler reads through."""
    import server.auth.authz as authz
    import server.auth.context as ctx
    from server.insights.app import audit as h

    async def _mine(org, subject=None):
        return ["own-ns"]

    async def _none(*a, **k):
        return None

    async def _hidden(org):
        return []

    monkeypatch.setattr(ctx, "resolve_my_namespaces", _mine)
    monkeypatch.setattr(ctx, "restricted_namespaces_hidden_from", _hidden)
    monkeypatch.setattr(authz, "claim_cap", _none)
    monkeypatch.setattr(authz, "grant_role_for", _none)
    ch = _Capture()
    monkeypatch.setattr(h, "get_client", lambda: ch)
    return ch


@pytest.mark.asyncio
async def test_non_admin_cannot_read_foreign_namespace(monkeypatch) -> None:
    import server.auth.context as ctx
    from server.insights.api.models_audit import AuditListInput
    from server.insights.app import audit as h

    monkeypatch.setattr(ctx, "current_auth", lambda: _auth("bob", ("bobs-ns",), (Role.VIEWER,)))

    async def _mine(org, subject=None):
        return ["bobs-ns"]  # not the requested namespace

    monkeypatch.setattr(ctx, "resolve_my_namespaces", _mine)

    class _Raise(_CH):
        async def query_all(self, *a, **k):
            raise AssertionError("denied request must not hit ClickHouse")

    monkeypatch.setattr(h, "get_client", lambda: _Raise())
    out = await h.handle_audit_list(AuditListInput(org="dev", namespace="team-private-096049"))
    assert out.rows == []


@pytest.mark.asyncio
async def test_org_admin_is_not_blocked(monkeypatch) -> None:
    import server.auth.context as ctx
    from server.insights.api.models_audit import AuditListInput
    from server.insights.app import audit as h

    monkeypatch.setattr(ctx, "current_auth", lambda: _auth("ops", ("*",), (Role.ORG_ADMIN,)))
    ch = _CH()
    monkeypatch.setattr(h, "get_client", lambda: ch)
    await h.handle_audit_list(AuditListInput(org="dev", namespace="team-private-096049"))
    assert ch.queried is True


class _Raise(_CH):
    async def query_all(self, *a, **k):
        raise AssertionError("a refused namespace must not hit ClickHouse")


@pytest.mark.parametrize(
    "roles",
    [(Role.ADMIN, Role.WRITER), (Role.ORG_ADMIN,)],
    ids=["wildcard-token", "org-admin"],
)
@pytest.mark.parametrize("namespace", ["col-hr", "col-me-bob"])
@pytest.mark.asyncio
async def test_a_collection_without_a_grant_is_hidden_when_named(
    monkeypatch, roles, namespace
) -> None:
    """A collection, an end user's personal one included, is reached only through
    its grants: neither a `*` token nor an org admin reads its audit trail by
    naming it, as the org-wide branch leaves it out."""
    import server.auth.context as ctx
    import server.auth.sharing as sharing
    from server.insights.api.models_audit import AuditListInput
    from server.insights.app import audit as h

    monkeypatch.setattr(ctx, "current_auth", lambda: _auth("svc", ("*",), roles))

    async def _no_role(auth, org, ns):
        return None

    monkeypatch.setattr(sharing, "role", _no_role)
    monkeypatch.setattr(h, "get_client", lambda: _Raise())
    out = await h.handle_audit_list(AuditListInput(org="dev", namespace=namespace))
    assert out.rows == [] and out.next_cursor is None


@pytest.mark.asyncio
async def test_a_delegated_token_of_a_disabled_creator_is_refused(monkeypatch) -> None:
    """A delegated token stops with its creator's account, here as at the gate."""
    import server.auth.context as ctx
    import server.auth.delegation as delegation
    from server.insights.api.models_audit import AuditListInput
    from server.insights.app import audit as h

    delegated = AuthInfo(
        subject="sa:bot",
        org="dev",
        namespaces=("*",),
        roles=(Role.VIEWER,),
        is_service_account=True,
        creator="alice",
    )
    monkeypatch.setattr(ctx, "current_auth", lambda: delegated)

    async def _inactive(org, creator):
        return False

    monkeypatch.setattr(delegation, "creator_account_active", _inactive)
    monkeypatch.setattr(h, "get_client", lambda: _Raise())
    out = await h.handle_audit_list(AuditListInput(org="dev", namespace="any-ns"))
    assert out.rows == [] and out.next_cursor is None


@pytest.mark.asyncio
async def test_wildcard_token_is_not_blocked(monkeypatch) -> None:
    """A `*`-namespace token (operator tooling / the integration
    harness) must pass — resolve_my_namespaces strips `*`, so the check has to
    fall back to can_access, which honours the wildcard."""
    import server.auth.context as ctx
    from server.insights.api.models_audit import AuditListInput
    from server.insights.app import audit as h

    monkeypatch.setattr(
        ctx, "current_auth", lambda: _auth("svc", ("*",), (Role.ADMIN, Role.WRITER))
    )

    async def _mine(org, subject=None):
        return []  # `*` is stripped → empty; can_access must carry it

    monkeypatch.setattr(ctx, "resolve_my_namespaces", _mine)
    ch = _CH()
    monkeypatch.setattr(h, "get_client", lambda: ch)
    out = await h.handle_audit_list(AuditListInput(org="dev", namespace="any-ns"))
    assert ch.queried is True
    assert out.rows == []


def _note_access(monkeypatch) -> list[tuple[str, str, str]]:
    """(namespace, op, transport) of each restricted-access audit row emitted."""
    from server.identity.app import namespace_classification as nc
    from server.settings import settings

    noted: list[tuple[str, str, str]] = []

    async def _emit(event_type, **kw):
        assert event_type == "namespace.restricted_access"
        noted.append((kw["namespace"], kw["subject"]["op"], kw["subject"]["transport"]))
        return "hash"

    monkeypatch.setattr("server.observability.audit.emit", _emit)
    monkeypatch.setattr(settings, "restricted_audit_inline", True)
    monkeypatch.setattr(nc, "is_restricted_cached", lambda org, ns: ns == "secret-ns")
    return noted


async def _served(auth: AuthInfo, namespace: str):
    """`audit.list` naming `namespace` as a transport runs its handler for `auth`: the
    handler, then the restricted-access row of the namespace its check admitted the
    caller on (`gates.handled`)."""
    from server.core import request_work
    from server.insights.api.models_audit import AuditListInput
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import gates

    request_work.begin()
    body = AuditListInput(org="dev", namespace=namespace)
    return await gates.handled(OPERATIONS_BY_NAME["audit.list"], auth, None, body, transport="http")


def _restrict(monkeypatch, *namespaces: str) -> None:
    """Classify `namespaces` restricted in the directory, CH-free."""
    from server.identity.app import namespace_classification as nc

    async def _set(org):
        return frozenset(namespaces)

    monkeypatch.setattr(nc, "restricted_set", _set)


@pytest.mark.parametrize(
    "roles",
    [(Role.ADMIN, Role.WRITER), (Role.ORG_ADMIN,)],
    ids=["wildcard-token", "org-admin"],
)
@pytest.mark.asyncio
async def test_restricted_namespace_is_hidden_when_named(monkeypatch, roles) -> None:
    """A restricted namespace is read only by a token that names it AND a
    direct grant. The org-wide branch hides it (resolve_org_scope); naming it
    explicitly must not be the way round that — a `*` token or an org admin
    gets the same empty page an inaccessible namespace gets."""
    import server.auth.context as ctx
    from server.insights.app import audit as h

    _restrict(monkeypatch, "secret-ns")
    svc = _auth("svc", ("*",), roles)
    monkeypatch.setattr(ctx, "current_auth", lambda: svc)

    async def _mine(org, subject=None):
        return []

    monkeypatch.setattr(ctx, "resolve_my_namespaces", _mine)

    class _Raise(_CH):
        async def query_all(self, *a, **k):
            raise AssertionError("a hidden restricted namespace must not hit ClickHouse")

    monkeypatch.setattr(h, "get_client", lambda: _Raise())
    noted = _note_access(monkeypatch)
    out = await _served(svc, "secret-ns")
    assert out.rows == [] and out.next_cursor is None
    assert noted == []


@pytest.mark.asyncio
async def test_restricted_namespace_reads_for_a_named_token_with_a_grant(monkeypatch) -> None:
    """The two-factor reader (token names it + direct grant) still reads it."""
    import server.auth.authz as authz
    import server.auth.context as ctx
    from server.insights.app import audit as h

    _restrict(monkeypatch, "secret-ns")
    ann = _auth("ann", ("secret-ns",), (Role.VIEWER,))
    monkeypatch.setattr(ctx, "current_auth", lambda: ann)

    async def _grant(org, namespace, subject):
        return Role.VIEWER

    monkeypatch.setattr(authz, "grant_role_for", _grant)
    noted = _note_access(monkeypatch)
    ch = _CH()
    monkeypatch.setattr(h, "get_client", lambda: ch)
    await _served(ann, "secret-ns")
    assert ch.queried is True
    assert noted == [("secret-ns", "audit.list", "http")]  # the access row a read of it writes


@pytest.mark.asyncio
async def test_an_org_admin_with_a_listed_claim_reads_the_same_span_both_ways(
    monkeypatch, member_of_own_ns
) -> None:
    """An org admin whose claim lists namespaces reads its org whole, as the gate admits it
    to every standard namespace there (`authz.org_reach`), and so does a `*` claim. On a
    token its principal does not use itself, a third-party client's sign-in session, it
    reads, org-wide, the namespaces its claim and grants reach, the span naming one admits
    it to."""
    import dataclasses

    import server.auth.context as ctx
    from server.insights.api.models_audit import AuditListInput
    from server.insights.app import audit as h

    ch = member_of_own_ns
    for claim in (("own-ns",), ("*",)):
        admin = _auth("ops", claim, (Role.ORG_ADMIN,))
        monkeypatch.setattr(ctx, "current_auth", lambda admin=admin: admin)
        # Org-wide: the whole org, no member list.
        await h.handle_audit_list(AuditListInput(org="dev"))
        assert "ns_list" not in ch.params and "{ns_list:Array(String)}" not in ch.sql
        # Named: another namespace is read too.
        ch.sql = ""
        await h.handle_audit_list(AuditListInput(org="dev", namespace="other-ns"))
        assert ch.params.get("ns") == "other-ns"
    session = dataclasses.replace(_auth("ops", ("own-ns",), (Role.ORG_ADMIN,)), session_id="s1")
    monkeypatch.setattr(ctx, "current_auth", lambda: session)
    # Org-wide: the member span.
    await h.handle_audit_list(AuditListInput(org="dev"))
    assert "namespace IN {ns_list:Array(String)}" in ch.sql and ch.params["ns_list"] == ["own-ns"]
    # Named: the same span, its own namespace read and another refused.
    ch.sql = ""
    await h.handle_audit_list(AuditListInput(org="dev", namespace="own-ns"))
    assert ch.params.get("ns") == "own-ns"
    ch.sql = ""
    out = await h.handle_audit_list(AuditListInput(org="dev", namespace="other-ns"))
    assert out.rows == [] and ch.sql == ""


@pytest.mark.asyncio
async def test_an_org_admin_token_with_a_role_map_reads_only_its_map(
    monkeypatch, member_of_own_ns
) -> None:
    """A token scoped to namespaces reads as a member does, whatever its flat roles and
    claim: with no namespace named it reads the namespaces its map lets it read, and a
    namespace the map does not name is the empty page. Fails when the org-wide branch
    takes the token on its flat `org_admin` and `*` claim."""
    import server.auth.context as ctx
    from server.insights.api.models_audit import AuditListInput
    from server.insights.app import audit as h

    ch = member_of_own_ns
    mapped = AuthInfo(
        subject="ops",
        org="dev",
        namespaces=("*", "own-ns"),
        roles=(Role.ORG_ADMIN,),
        is_service_account=False,
        ns_roles=(("own-ns", "viewer"),),
    )
    monkeypatch.setattr(ctx, "current_auth", lambda: mapped)
    await h.handle_audit_list(AuditListInput(org="dev"))
    assert "namespace IN {ns_list:Array(String)}" in ch.sql and ch.params["ns_list"] == ["own-ns"]
    ch.sql = ""
    await h.handle_audit_list(AuditListInput(org="dev", namespace="own-ns"))
    assert ch.params.get("ns") == "own-ns"
    ch.sql = ""
    out = await h.handle_audit_list(AuditListInput(org="dev", namespace="other-ns"))
    assert out.rows == [] and out.next_cursor is None and ch.sql == ""


def _mapped(ns_roles: dict[str, str]) -> AuthInfo:
    """A service account's token scoped to namespaces: no flat role, and a claim that
    names the map's namespaces."""
    return AuthInfo(
        subject="sa:bot",
        org="dev",
        namespaces=tuple(ns_roles),
        roles=(),
        is_service_account=True,
        ns_roles=tuple(ns_roles.items()),
    )


async def _named(ch: _Capture, namespace: str, served_for: AuthInfo | None = None) -> str | None:
    """The namespace `audit.list` bound for a call naming `namespace`; None when it
    answered the empty page and ran no statement. With `served_for`, the call runs as a
    transport runs it for that token (`_served`)."""
    from server.insights.api.models_audit import AuditListInput
    from server.insights.app import audit as h

    ch.sql, ch.params = "", {}
    if served_for is not None:
        out = await _served(served_for, namespace)
    else:
        out = await h.handle_audit_list(AuditListInput(org="dev", namespace=namespace))
    assert out.rows == [] and out.next_cursor is None
    assert (ch.sql == "") == ("ns" not in ch.params)
    return ch.params.get("ns")


@pytest.mark.asyncio
async def test_a_scoped_token_reads_a_repository_outside_its_map_as_a_repository_is_read(
    monkeypatch, member_of_own_ns
) -> None:
    """A repository the map does not name is read where the org reads it or the token's
    subject holds a grant on it, the rule of any read of a repository. One the org does
    not read and the subject holds no grant on is the empty page, and so is a restricted
    one whatever grant the subject holds."""
    import server.auth.authz as authz
    import server.auth.context as ctx

    ch = member_of_own_ns
    org_reads: set[str] = set()
    granted: set[str] = set()

    async def _org_readable(org, namespace):
        return namespace in org_reads

    async def _grant(org, namespace, subject):
        return Role.VIEWER if subject == "sa:bot" and namespace in granted else None

    repositories = {"repo", "secret-repo"}
    monkeypatch.setattr(authz, "_is_code_namespace", lambda org, ns: ns in repositories)
    monkeypatch.setattr(authz, "is_org_readable_code_namespace", _org_readable)
    monkeypatch.setattr(authz, "grant_role_for", _grant)
    _restrict(monkeypatch, "secret-repo")
    monkeypatch.setattr(ctx, "current_auth", lambda: _mapped({"own-ns": "viewer"}))

    assert await _named(ch, "repo") is None
    # The two reads of a repository, each alone.
    org_reads.add("repo")
    assert await _named(ch, "repo") == "repo"
    org_reads.clear()
    granted.add("repo")
    assert await _named(ch, "repo") == "repo"
    # The grant that reads `repo` reads no restricted repository the map does not name.
    granted.add("secret-repo")
    assert await _named(ch, "secret-repo") is None
    # A namespace that is no repository is read by the map alone, whatever the grant.
    granted.add("other-ns")
    assert await _named(ch, "other-ns") is None


@pytest.mark.parametrize("granted", [True, False], ids=["direct-grant", "no-grant"])
@pytest.mark.asyncio
async def test_a_scoped_token_reads_a_restricted_namespace_its_map_names_only_with_a_direct_grant(
    monkeypatch, granted
) -> None:
    """The map's role on a restricted namespace is one factor and the subject's direct
    grant the other. Without the grant the namespace is left out of the read that names
    none and is the empty page when named, and no restricted-access row is written."""
    import server.auth.authz as authz
    import server.auth.context as ctx
    import server.core.grant_cache as grant_cache
    from server.insights.api.models_audit import AuditListInput
    from server.insights.app import audit as h

    _restrict(monkeypatch, "secret-ns")
    ranks = {"secret-ns": 1} if granted else {}

    async def _read(org, subject):
        return grant_cache.GrantMap(ranks=ranks if subject == "sa:bot" else {})

    async def _grant(org, namespace, subject):
        return Role.VIEWER if (namespace, subject) == ("secret-ns", "sa:bot") and granted else None

    monkeypatch.setattr(grant_cache, "_read", _read)
    monkeypatch.setattr(authz, "grant_role_for", _grant)
    mapped = _mapped({"secret-ns": "viewer", "own-ns": "viewer"})
    monkeypatch.setattr(ctx, "current_auth", lambda: mapped)
    noted = _note_access(monkeypatch)
    ch = _Capture()
    monkeypatch.setattr(h, "get_client", lambda: ch)

    await h.handle_audit_list(AuditListInput(org="dev"))
    assert ch.params["ns_list"] == (["own-ns", "secret-ns"] if granted else ["own-ns"])
    assert noted == []
    bound = await _named(ch, "secret-ns", served_for=mapped)
    assert bound == ("secret-ns" if granted else None)
    assert noted == ([("secret-ns", "audit.list", "http")] if granted else [])
    # The other namespace of the map is read either way.
    assert await _named(ch, "own-ns") == "own-ns"
