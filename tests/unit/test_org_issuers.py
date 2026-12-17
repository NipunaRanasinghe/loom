"""An org's own end-user token issuers: org.issuers.set / get / delete, the rows behind
them (`server.auth.org_issuers`) over an in-memory Postgres table, and the tokens they sign
(`server.auth.jwt.authenticate_token`)."""

from __future__ import annotations

import json
import random
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import jwt as pyjwt
import pytest
from cryptography.hazmat.primitives.serialization import load_pem_public_key

from server.auth import issuer_keys, org_host, org_issuers
from server.auth.authz import Role, check_authorized
from server.auth.jwt import (
    AuthInfo,
    AuthUnavailable,
    TokenError,
    _read_ahead,
    authenticate_token,
)
from server.core import hosts, pg, webhooks
from server.core.errors import NotFoundError, PreconditionFailedError
from server.identity.api.models_org_issuers import (
    OrgIssuersDeleteInput,
    OrgIssuersGetInput,
    OrgIssuersSetInput,
)
from server.identity.app import org_issuers as handlers
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings import settings
from tests import end_user_issuer
from tests.unit.principals import acting_as, principal

ISSUER = "https://chat.acme.example"
JWKS = "https://chat.acme.example/.well-known/jwks.json"
GLOBEX_JWKS = "https://keys.globex.example/jwks"
_PRIVATE, _PUBLIC = end_user_issuer.new_key()
_GLOBEX_PRIVATE, _GLOBEX_PUBLIC = end_user_issuer.new_key()


@pytest.fixture(autouse=True)
def _platform_admin():
    """These ops change how the org's people sign in: a platform admin calls them here
    (`org_admin.own_authority`)."""
    with acting_as(principal("PLATFORM_ADMIN", service_account=False)):
        yield


def _jwk(public_pem: str) -> dict[str, Any]:
    key = load_pem_public_key(public_pem.encode())
    return {**json.loads(pyjwt.algorithms.RSAAlgorithm.to_jwk(key)), "kid": end_user_issuer.KID}


# The key set at each jwks_url; both publish their key under the same kid.
_SETS = {JWKS: _jwk(_PUBLIC), GLOBEX_JWKS: _jwk(_GLOBEX_PUBLIC)}
_PINNED_TARGET = webhooks.pinned_target


class _Table:
    """loom.org_token_issuers, keyed by (org, issuer), and the statements the module runs."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], dict[str, Any]] = {}
        self.statements: list[str] = []
        self.down = False

    def _sent(self, sql: str) -> None:
        self.statements.append(sql)
        if self.down:
            raise pg.PostgresUnavailableError("Postgres did not answer")

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self._sent(sql)
        if sql == org_issuers._ENABLED_ORGS:
            return [
                {"org": o} for o in sorted({r["org"] for r in self.rows.values() if r["enabled"]})
            ]
        assert sql == org_issuers._ROWS
        return [dict(r) for k, r in sorted(self.rows.items()) if k[0] == args[0]]

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[_Table]:
        yield self

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any] | None:
        self._sent(sql)
        if sql == org_issuers._UPDATE:
            org, issuer, audiences, enabled = args
            held = self.rows.get((org, issuer))
            if held is None:
                return None
            jwks_url = held["jwks_url"]
        else:
            assert sql == org_issuers._UPSERT
            assert self.statements[-2] == org_issuers._LOCK  # counted under the org's lock
            org, issuer, jwks_url, audiences, enabled, most = args
            held = self.rows.get((org, issuer))
            others = [k for k in self.rows if k[0] == org and k[1] != issuer]
            if len(others) >= most:
                return None
        row = {
            "org": org,
            "issuer": issuer,
            "jwks_url": jwks_url,
            "audiences": audiences if audiences is not None else (held or {}).get("audiences", []),
            "enabled": enabled if enabled is not None else (held or {}).get("enabled", True),
            "version": held["version"] + 1 if held else 1,
        }
        self.rows[(org, issuer)] = row
        return dict(row)

    async def execute(self, sql: str, *args: Any) -> str:
        self._sent(sql)
        if sql == org_issuers._LOCK:
            return "SELECT 1"
        assert sql == org_issuers._DELETE
        return f"DELETE {1 if self.rows.pop(tuple(args), None) else 0}"


def _reset() -> None:
    org_issuers._STORE.cache.clear()
    org_issuers._STORE.index._reset_for_tests(None, read_age_s=None, due_in_s=0)
    issuer_keys.clear()


@pytest.fixture
def table(monkeypatch: pytest.MonkeyPatch) -> Any:
    t = _Table()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", t.fetch)
    monkeypatch.setattr(pg, "fetchrow", t.fetchrow)
    monkeypatch.setattr(pg, "execute", t.execute)
    monkeypatch.setattr(pg, "transaction", t.transaction)
    monkeypatch.setattr(settings, "jwt_end_user_issuers_json", "")

    async def public(url: str, **_: Any) -> tuple[str, str, str, str]:
        return "", url, "", ""

    monkeypatch.setattr(webhooks, "pinned_target", public)
    _reset()
    yield t
    _reset()


@pytest.fixture
def keys(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, bool]]:
    """The key sets at `_SETS`' URLs. Returns each (url, tenant) fetched."""
    fetched: list[tuple[str, bool]] = []

    async def read(url: str, tenant: bool, headers: dict[str, str]) -> dict[str, Any]:
        fetched.append((url, tenant))
        return issuer_keys.keys_of({"keys": [_SETS[url]]})

    monkeypatch.setattr(issuer_keys, "_read", read)
    return fetched


def _set(**kw: Any) -> OrgIssuersSetInput:
    return OrgIssuersSetInput(**({"org": "acme", "issuer": ISSUER, "jwks_url": JWKS} | kw))


def _token(org: str = "acme", *, iss: str = ISSUER, private: str = _PRIVATE, **kw: Any) -> str:
    return end_user_issuer.mint(org, "u-1", private_pem=private, iss=iss, **kw)


def _changed_elsewhere(t: _Table, org: str, **fields: Any) -> None:
    """Another process's change: a row write, seen here once this process's copies are
    `org_identity_cache_s` old."""
    t.rows[(org, ISSUER)].update(fields, version=t.rows[(org, ISSUER)]["version"] + 1)


def _bound_passed() -> None:
    ttl = settings.org_identity_cache_s
    org_issuers._STORE.cache.clear()
    org_issuers._STORE.index._reset_for_tests(
        org_issuers._STORE.index.in_hand(), read_age_s=ttl + 1, due_in_s=0
    )


# The ops.


async def test_an_issuer_is_registered_read_changed_and_removed(table: _Table) -> None:
    out = await handlers.handle_set(_set())
    (i,) = out.issuers
    assert (i.issuer, i.jwks_url, i.audiences, i.enabled, i.version) == (ISSUER, JWKS, [], True, 1)
    assert out.takes_effect_within_s == settings.org_identity_cache_s
    # A change keeps what it leaves out: here the jwks_url.
    out = await handlers.handle_set(
        OrgIssuersSetInput(org="acme", issuer=ISSUER, audiences=["chat", "chat"], enabled=False)
    )
    (i,) = out.issuers
    assert (i.jwks_url, i.audiences, i.enabled, i.version) == (JWKS, ["chat"], False, 2)
    (i,) = (await handlers.handle_get(OrgIssuersGetInput(org="acme"))).issuers
    assert i.version == 2
    gone = await handlers.handle_delete(OrgIssuersDeleteInput(org="acme", issuer=ISSUER))
    assert gone.deleted and gone.takes_effect_within_s == settings.org_identity_cache_s
    assert not (await handlers.handle_get(OrgIssuersGetInput(org="acme"))).issuers
    again = await handlers.handle_delete(OrgIssuersDeleteInput(org="acme", issuer=ISSUER))
    assert not again.deleted


async def test_a_new_issuer_needs_its_jwks_url(table: _Table) -> None:
    with pytest.raises(NotFoundError, match="jwks_url is required"):
        await handlers.handle_set(OrgIssuersSetInput(org="acme", issuer=ISSUER, enabled=True))
    assert not table.rows


@pytest.mark.parametrize("taken", ["jwt_issuer", "jwt_trusted_issuers", "platform"])
async def test_an_issuer_the_deployment_already_accepts_is_refused(
    table: _Table, monkeypatch: pytest.MonkeyPatch, taken: str
) -> None:
    if taken == "platform":
        monkeypatch.setattr(
            settings, "jwt_end_user_issuers_json", end_user_issuer.issuers_setting(_PUBLIC)
        )
        issuer = end_user_issuer.ISSUER
    else:
        monkeypatch.setattr(settings, taken, "https://loom.example")
        issuer = "https://loom.example"
    with pytest.raises(PreconditionFailedError, match="already accepts tokens of this issuer"):
        await handlers.handle_set(_set(issuer=issuer))
    assert table.statements == []


async def test_a_jwks_url_at_a_private_address_is_refused_without_naming_it(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    resolved: list[str] = []

    async def metadata_address(host: str) -> list[str]:
        resolved.append(host)
        return ["169.254.169.254"]

    monkeypatch.setattr(webhooks, "pinned_target", _PINNED_TARGET)
    monkeypatch.setattr(hosts, "_resolve_in_loop", metadata_address)
    with pytest.raises(PreconditionFailedError, match="private or local address") as refused:
        await handlers.handle_set(_set(jwks_url="https://metadata.example/jwks"))
    assert "169.254" not in str(refused.value)
    assert resolved == ["metadata.example"]
    with pytest.raises(PreconditionFailedError, match="must be https"):
        await handlers.handle_set(_set(jwks_url="http://keys.example/jwks"))
    assert not table.rows


async def test_an_org_registers_at_most_twenty_issuers(table: _Table) -> None:
    assert str(org_issuers.MAX_PER_ORG) in str(OrgIssuersSetInput.__doc__)
    for n in range(org_issuers.MAX_PER_ORG):
        await handlers.handle_set(_set(issuer=f"https://chat-{n}.acme.example"))
    with pytest.raises(PreconditionFailedError, match="the most it may have"):
        await handlers.handle_set(_set())
    assert ("acme", ISSUER) not in table.rows
    # A change of one it has is no new issuer, and another org has its own count.
    out = await handlers.handle_set(_set(issuer="https://chat-0.acme.example", enabled=False))
    assert len(out.issuers) == org_issuers.MAX_PER_ORG
    assert (await handlers.handle_set(_set(org="globex"))).issuers[0].issuer == ISSUER


@pytest.mark.parametrize("issuer", ["\u804a" * 1024, "https://chat .example", "x" * 1025])
def test_an_issuer_is_printable_ascii_that_fits_the_key(issuer: str) -> None:
    with pytest.raises(ValueError):
        _set(issuer=issuer)
    with pytest.raises(ValueError):
        OrgIssuersDeleteInput(org="acme", issuer=issuer)


async def test_clickhouse_alone_has_no_issuer_rows_and_reads_no_store(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def no_store(*_: Any) -> Any:
        raise AssertionError("ClickHouse alone reads no issuer row")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(pg, "fetch", no_store)
    monkeypatch.setattr(pg, "fetchrow", no_store)
    monkeypatch.setattr(settings, "jwt_end_user_issuers_json", "")
    for call in (
        handlers.handle_set(_set()),
        handlers.handle_get(OrgIssuersGetInput(org="acme")),
        handlers.handle_delete(OrgIssuersDeleteInput(org="acme", issuer=ISSUER)),
    ):
        with pytest.raises(PreconditionFailedError, match="Postgres"):
            await call
    assert await org_issuers.for_token("acme", ISSUER) is None
    # A token of an issuer the deployment does not list takes main's path, undecoded here.
    decoded: list[str] = []
    monkeypatch.setattr(pyjwt, "decode", lambda token, **_: decoded.append(token))
    assert await _read_ahead(_token()) is None
    assert decoded == []


def _who(org: str, role: Role, *namespaces: str) -> AuthInfo:
    return AuthInfo(
        subject="s", org=org, namespaces=namespaces, roles=(role,), is_service_account=False
    )


async def test_the_ops_are_the_orgs_admins_alone() -> None:
    refused = (_who("acme", Role.WRITER), _who("acme", Role.ADMIN, "chat"))
    for name in ("org.issuers.set", "org.issuers.get", "org.issuers.delete"):
        op = OPERATIONS_BY_NAME[name]
        assert op.required_role is Role.ORG_ADMIN and op.skip_namespace_authz
        assert "org" in op.input_model.model_fields
        for caller in (*refused, _who("globex", Role.ORG_ADMIN)):
            with pytest.raises(PermissionError):
                await check_authorized(caller, op.required_role, "acme", None)
        await check_authorized(_who("acme", Role.ORG_ADMIN), op.required_role, "acme", None)


# The tokens they sign.


async def test_an_orgs_issuer_signs_its_users_tokens_for_that_org_alone(
    table: _Table, keys: list[tuple[str, bool]]
) -> None:
    await handlers.handle_set(_set())
    auth = await authenticate_token(_token())
    assert (auth.subject, auth.org, auth.impersonated_by) == ("user:u-1", "acme", ISSUER)
    assert auth.roles == (Role.VIEWER,) and auth.read_scope == "own_user"
    assert keys == [(JWKS, True)]  # fetched as a tenant's URL, so its address is vetted
    # globex has no issuer: its org is outside the index and no row is read for it.
    sent = len(table.statements)
    with pytest.raises(TokenError, match="untrusted issuer"):
        await authenticate_token(_token("globex"))
    assert org_issuers._ROWS not in table.statements[sent:]
    # globex registers the same issuer at its own keys: acme's key signs nothing there.
    await handlers.handle_set(_set(org="globex", jwks_url=GLOBEX_JWKS))
    with pytest.raises(TokenError, match="invalid token"):
        await authenticate_token(_token("globex"))
    assert (await authenticate_token(_token("globex", private=_GLOBEX_PRIVATE))).org == "globex"
    with pytest.raises(TokenError, match="invalid token"):
        await authenticate_token(_token(private=_GLOBEX_PRIVATE))


async def test_on_an_org_host_a_token_naming_another_org_is_refused(
    table: _Table, keys: list[tuple[str, bool]]
) -> None:
    await handlers.handle_set(_set())
    bound = org_host.bind("globex")
    try:
        with pytest.raises(TokenError, match="serves org 'globex' only"):
            await authenticate_token(_token())
    finally:
        org_host.unbind(bound)


async def test_a_token_carries_one_of_the_issuers_audiences(
    table: _Table, keys: list[tuple[str, bool]]
) -> None:
    await handlers.handle_set(_set())
    with pytest.raises(TokenError):
        await authenticate_token(_token(audience="chat"))
    await handlers.handle_set(_set(audiences=["chat"]))
    assert (await authenticate_token(_token(audience="chat"))).org == "acme"
    with pytest.raises(TokenError):
        await authenticate_token(_token())  # the deployment's audience no longer


async def test_a_disabled_or_deleted_issuer_stops_verifying_within_the_bound(
    table: _Table, keys: list[tuple[str, bool]]
) -> None:
    await handlers.handle_set(_set())
    assert (await authenticate_token(_token())).org == "acme"
    _changed_elsewhere(table, "acme", enabled=False)
    assert (await authenticate_token(_token())).org == "acme"  # this process's copy
    _bound_passed()
    with pytest.raises(TokenError, match="untrusted issuer"):
        await authenticate_token(_token())
    _changed_elsewhere(table, "acme", enabled=True)
    _bound_passed()
    assert (await authenticate_token(_token())).org == "acme"
    del table.rows[("acme", ISSUER)]
    _bound_passed()
    with pytest.raises(TokenError, match="untrusted issuer"):
        await authenticate_token(_token())


async def test_with_postgres_unreadable_past_the_bound_the_token_answers_503(
    table: _Table, keys: list[tuple[str, bool]]
) -> None:
    await handlers.handle_set(_set())
    assert (await authenticate_token(_token())).org == "acme"
    table.down = True
    _bound_passed()
    with pytest.raises(AuthUnavailable):
        await authenticate_token(_token())
    # The index fresh, but the org's rows unread: refused too, never served stale.
    org_issuers._STORE.index._reset_for_tests(frozenset({"acme"}), read_age_s=0, due_in_s=60)
    with pytest.raises(AuthUnavailable):
        await authenticate_token(_token())


async def test_unknown_issuers_naming_random_orgs_read_no_row_and_evict_nothing(
    table: _Table, keys: list[tuple[str, bool]]
) -> None:
    await handlers.handle_set(_set())
    assert (await authenticate_token(_token())).org == "acme"
    sent = len(table.statements)
    rng = random.Random(7)
    for n in range(10_000):
        token = pyjwt.encode(
            {"iss": f"https://spray-{n}.example", "org": f"org-{rng.randrange(10**9)}"},
            "k" * 32,
            algorithm="HS256",
        )
        with pytest.raises(TokenError, match="untrusted issuer"):
            await _read_ahead(token)
    assert org_issuers._ROWS not in table.statements[sent:]
    assert org_issuers._STORE.cache.get("acme") is not None


async def test_a_platform_issuers_token_reads_no_row(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A platform issuer (`LOOM_JWT_END_USER_ISSUERS_JSON`) with `acme*` and inline keys
    signs for acme-2 and not for beta, and reads no org issuer row either way."""
    monkeypatch.setattr(
        settings,
        "jwt_end_user_issuers_json",
        end_user_issuer.issuers_setting(_PUBLIC, orgs=["acme*"]),
    )
    platform = end_user_issuer.ISSUER
    assert (await authenticate_token(_token("acme-2", iss=platform))).org == "acme-2"
    with pytest.raises(TokenError, match="does not sign for the org 'beta'"):
        await authenticate_token(_token("beta", iss=platform))
    assert table.statements == []


async def test_an_index_that_cannot_be_read_answers_503_for_an_unknown_issuer(
    table: _Table,
) -> None:
    table.down = True
    with pytest.raises(AuthUnavailable):
        await authenticate_token(_token())
