"""An org admin administers every standard namespace of its own org (`authz.org_reach`):
not a repository, a restricted namespace, a collection or another org's namespace, and
only on a token its principal uses itself, as platform reach asks. Only such a token, or a
platform admin's, changes who administers the org or how its people sign in
(`org_admin.own_authority`)."""

from dataclasses import replace
from unittest.mock import AsyncMock

import pytest

from server.auth import authz, context, sharing
from server.code.domain.index import repos
from server.identity.app import namespace_classification as classification
from server.identity.app.grants import _claim_names
from server.operations.base import Role
from tests.unit.code_fixtures import repo_config
from tests.unit.principals import principal

ORG = "example"
REPO = "code-private"
STANDARD = "team"  # no repository entry or registry row, not restricted
SECRET = "board"  # restricted


@pytest.fixture
def org(monkeypatch):
    entry = repo_config(org=ORG, namespace=REPO, repo="example/private", org_readable=False)
    entries = {(ORG, REPO): entry}
    monkeypatch.setattr(repos, "config_entry", lambda org, ns: entries.get((org, ns)))
    monkeypatch.setattr(repos, "configured_repos", lambda: list(entries.values()))
    monkeypatch.setattr(
        classification, "restricted_set", AsyncMock(return_value=frozenset({SECRET}))
    )
    monkeypatch.setattr(authz, "grant_role_for", AsyncMock(return_value=None))
    monkeypatch.setattr(authz, "_lookup_grant", AsyncMock(return_value=None))


def _org_admin(**fields):
    # A dashboard session's claim names only the person's own namespaces.
    auth = principal(Role.ORG_ADMIN, org=ORG, namespaces=("personal",), service_account=False)
    return replace(auth, **fields)


def _not_own(auth, authority, monkeypatch):
    """`auth` holding org_admin as a token its principal does not use itself."""
    if authority == "scoped":
        return replace(auth, ns_roles=(("personal", "admin"),))
    if authority == "impersonated":
        monkeypatch.setattr(authz, "check_acted_for", AsyncMock())
        return replace(auth, impersonated_by="sa:gateway")
    if authority == "third-party session":
        return replace(auth, session_id="family-1")
    monkeypatch.setattr(authz, "_check_creator", AsyncMock())
    return replace(auth, creator="owner@example.com", parents=("parent-token",))


@pytest.mark.parametrize("role", [Role.VIEWER, Role.WRITER, Role.ADMIN])
async def test_an_org_admin_administers_a_standard_namespace_of_its_org(org, role):
    await authz.check_authorized(_org_admin(), role, ORG, STANDARD)
    # Loom's own sign-in sessions (the dashboard, `loom login`) keep it.
    session = _org_admin(session_id="family-1", first_party=True)
    await authz.check_authorized(session, role, ORG, STANDARD)


@pytest.mark.parametrize("role", [Role.VIEWER, Role.ADMIN])
@pytest.mark.parametrize("token_org", ["other", "*"])
async def test_an_org_admin_reaches_no_other_org(org, role, token_org):
    # An org admin of another org, and one whose token names every org, reach nothing past
    # their claim here.
    with pytest.raises(PermissionError):
        await authz.check_authorized(_org_admin(org=token_org), role, ORG, STANDARD)


@pytest.mark.parametrize("role", [Role.VIEWER, Role.ADMIN])
async def test_an_org_admin_is_refused_a_restricted_namespace_in_a_writers_words(org, role):
    with pytest.raises(PermissionError) as refused:
        await authz.check_authorized(_org_admin(), role, ORG, SECRET)
    # The words a name its claim does not cover gets, as a writer of the org is refused.
    writer = replace(_org_admin(roles=(Role.WRITER,)), subject="writer@example.com")
    assert str(refused.value) == authz._unnamed_message(_org_admin(), role, ORG, SECRET)
    with pytest.raises(PermissionError) as as_writer:
        await authz.check_authorized(writer, role, ORG, SECRET)
    assert str(refused.value).replace("org_admin@", "writer@") == str(as_writer.value)
    assert "restricted" not in str(refused.value)


@pytest.mark.parametrize("role", [Role.VIEWER, Role.WRITER, Role.ADMIN])
async def test_an_org_admin_does_not_reach_a_repository(org, role):
    with pytest.raises(PermissionError):
        await authz.check_authorized(_org_admin(), role, ORG, REPO)


@pytest.mark.parametrize("role", [Role.VIEWER, Role.ADMIN])
async def test_an_org_admin_does_not_reach_a_repository_only_the_registry_holds(
    org, monkeypatch, role
):
    # A self-service repository this replica's snapshot does not hold yet: the registry is
    # read at the check.
    from server.code.app.index import repo_registry

    registered = AsyncMock(side_effect=lambda o, ns: (o, ns) == (ORG, "code-new"))
    monkeypatch.setattr(repo_registry, "registered", registered)
    assert repos.config_entry(ORG, "code-new") is None
    with pytest.raises(PermissionError):
        await authz.check_authorized(_org_admin(), role, ORG, "code-new")
    await authz.check_authorized(_org_admin(), role, ORG, STANDARD)


async def test_an_unread_registry_admits_no_org_admin_read_by_reach(org, monkeypatch):
    from server.code.app.index import repo_registry
    from server.core.errors import BackendUnavailableError

    monkeypatch.setattr(repo_registry, "registered", AsyncMock(side_effect=OSError("down")))
    with pytest.raises(BackendUnavailableError):
        await authz.check_authorized(_org_admin(), Role.VIEWER, ORG, STANDARD)


async def test_an_org_admin_reaches_no_collection(org, monkeypatch):
    monkeypatch.setattr(sharing, "roles", AsyncMock(return_value={}), raising=False)
    with pytest.raises(PermissionError):
        await authz.check_authorized(_org_admin(), Role.VIEWER, ORG, "col-abcdef")


@pytest.mark.parametrize(
    "authority", ["scoped", "impersonated", "delegated", "third-party session"]
)
async def test_org_admin_reach_counts_only_on_a_token_its_principal_uses(
    org, monkeypatch, authority
):
    with pytest.raises(PermissionError):
        await authz.check_authorized(
            _not_own(_org_admin(), authority, monkeypatch), Role.ADMIN, ORG, STANDARD
        )


async def test_an_ns_write_claim_still_bounds_org_admin_writes(org):
    auth = _org_admin(write_namespaces=("personal",))
    await authz.check_authorized(auth, Role.VIEWER, ORG, STANDARD)
    with pytest.raises(PermissionError):
        await authz.check_authorized(auth, Role.WRITER, ORG, STANDARD)


def test_an_org_admin_with_reach_reads_its_org_whole_and_no_other():
    assert context.reads_every_namespace(_org_admin(), ORG)
    assert not context.reads_every_namespace(_org_admin(), "other")
    assert not context.reads_every_namespace(_org_admin(session_id="family-1"), ORG)
    assert not context.reads_every_namespace(_org_admin(roles=(Role.ADMIN,)), ORG)


def test_an_org_admin_with_reach_decides_requests_on_every_namespace_with_no_admin():
    assert _claim_names(_org_admin(), ORG) is None
    assert _claim_names(_org_admin(session_id="family-1"), ORG) == ["personal"]
    assert _claim_names(_org_admin(write_namespaces=("personal",)), ORG) == ["personal"]


async def test_the_default_leaves_org_admin_reach_out(org, monkeypatch):
    from server.core import grant_cache

    monkeypatch.setattr(grant_cache, "grant_map", AsyncMock(return_value=grant_cache.GrantMap({})))
    gate = authz.CachedGate(_org_admin(), ORG)
    assert await gate.admits(STANDARD, Role.WRITER)
    assert not await gate.admits_without_reach(STANDARD, Role.WRITER)
    assert await gate.admits_without_reach("personal", Role.WRITER)


# Each op that changes who is or becomes an org admin, or how the org's people sign in.
_OWN_AUTHORITY_OPS = {
    "org.admin.add": {"subject": "bob"},
    "org.admin.remove": {"subject": "bob"},
    "org.sso.set": {},
    "org.sso.delete": {"connection_id": "c1"},
    "org.issuers.set": {"issuer": "https://idp.example.com"},
    "org.issuers.delete": {"issuer": "https://idp.example.com"},
    "org.domain.add": {"domain": "example.com"},
    "org.domain.verify": {"domain": "example.com"},
    "org.domain.remove": {"domain": "example.com"},
}


@pytest.mark.parametrize("name", sorted(_OWN_AUTHORITY_OPS))
@pytest.mark.parametrize(
    "authority", ["scoped", "impersonated", "delegated", "third-party session"]
)
async def test_who_administers_the_org_changes_only_by_its_admin_signed_in_itself(
    monkeypatch, name, authority
):
    # A token that keeps org_admin for the org's other ops makes no org admin of its next
    # sign-in: not by the org admin rows, its sign-in connection, its issuers or its domains.
    from server.core.errors import AuthInsufficientError
    from server.operations.registry import OPERATIONS_BY_NAME
    from tests.unit.principals import acting_as

    op = OPERATIONS_BY_NAME[name]
    assert op.required_role is Role.ORG_ADMIN
    body = op.input_model(org=ORG, **_OWN_AUTHORITY_OPS[name])
    with acting_as(_not_own(_org_admin(), authority, monkeypatch)):
        with pytest.raises(AuthInsufficientError, match="signed in itself"):
            await op.handler(body)


def test_an_org_admin_signed_in_itself_or_a_platform_admin_has_the_authority():
    from server.core.errors import AuthInsufficientError
    from server.identity.app.org_admin import own_authority
    from tests.unit.principals import acting_as

    for auth in (_org_admin(), _org_admin(session_id="family-1", first_party=True)):
        with acting_as(auth):
            own_authority(ORG)
    with acting_as(principal(Role.PLATFORM_ADMIN, org="ops", service_account=False)):
        own_authority(ORG)
    for auth in (_org_admin(org="other"), _org_admin(org="*"), _org_admin(roles=(Role.ADMIN,))):
        with acting_as(auth), pytest.raises(AuthInsufficientError):
            own_authority(ORG)
