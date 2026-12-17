"""An org's own sign-in connection: org.sso.set / get / delete and the rows behind them
(`server.auth.org_connections`), over an in-memory Postgres table."""

from __future__ import annotations

import uuid
from typing import Any

import asyncpg
import pytest

from server.auth import org_connections
from server.core import pg, webhooks
from server.core.errors import NotFoundError, PreconditionFailedError, ValidationError
from server.core.secrets_at_rest import unseal
from server.identity.api.models_org_sso import (
    OrgSsoDeleteInput,
    OrgSsoGetInput,
    OrgSsoSetInput,
)
from server.identity.app import org_sso
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings import settings
from tests.unit.principals import acting_as, principal

ISSUER = "https://idp.acme.example"


@pytest.fixture(autouse=True)
def _platform_admin():
    """These ops change how the org's people sign in: a platform admin calls them here
    (`org_admin.own_authority`)."""
    with acting_as(principal("PLATFORM_ADMIN", service_account=False)):
        yield


class _Table:
    """loom.org_oidc_connections: its two unique keys and its admin group check, and the
    statements the module runs."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], dict[str, Any]] = {}
        self.statements: list[str] = []

    def _check(self, row: dict[str, Any]) -> None:
        if row["enabled"] and not row["admin_group"]:
            raise _refused("23514", "org_oidc_connections_admin_group")
        for other in self.rows.values():
            if other["org"] != row["org"] or other["connection_id"] == row["connection_id"]:
                continue
            if other["issuer"] == row["issuer"]:
                raise _refused("23505", "org_oidc_connections_org_issuer_key")
            if other["enabled"] and row["enabled"]:
                raise _refused("23505", "org_oidc_connections_one_enabled")

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.statements.append(sql)
        if sql == org_connections._ENABLED_ORGS:
            return [
                {"org": org}
                for org in sorted({r["org"] for r in self.rows.values()})
                if any(r["enabled"] and r["org"] == org for r in self.rows.values())
            ]
        assert sql == org_connections._ROWS
        found = [r for r in self.rows.values() if r["org"] == args[0]]
        return [dict(r) for r in sorted(found, key=lambda r: r["connection_id"])]

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any] | None:
        self.statements.append(sql)
        org, cid, issuer, client_id, sealed, domains, jit, group, enabled = args
        row = {
            "org": org,
            "connection_id": cid,
            "issuer": issuer,
            "client_id": client_id,
            "client_secret_sealed": sealed,
            "email_domains": domains,
            "jit_role": jit,
            "admin_group": group,
            "enabled": enabled,
            "version": 1,
        }
        if sql == org_connections._UPDATE:
            held = self.rows.get((org, cid))
            if held is None:
                return None
            # NULL keeps the stored value.
            row = {k: held[k] if v is None else v for k, v in row.items()}
            row["client_secret_sealed"] = sealed or held["client_secret_sealed"]
            row["version"] = held["version"] + 1
        else:
            assert sql == org_connections._INSERT
        self._check(row)
        self.rows[(org, cid)] = row
        return dict(row)

    async def execute(self, sql: str, *args: Any) -> str:
        self.statements.append(sql)
        assert sql == org_connections._DELETE
        return f"DELETE {1 if self.rows.pop(tuple(args), None) else 0}"


def _refused(sqlstate: str, constraint: str) -> pg.PostgresRefusedError:
    """What `pg` raises for asyncpg's unique (23505) or check (23514) violation."""
    e = asyncpg.IntegrityConstraintViolationError("refused")
    e.constraint_name = constraint
    e.sqlstate = sqlstate
    return pg.PostgresRefusedError(e)


@pytest.fixture
def table(monkeypatch: pytest.MonkeyPatch) -> _Table:
    t = _Table()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", t.fetch)
    monkeypatch.setattr(pg, "fetchrow", t.fetchrow)
    monkeypatch.setattr(pg, "execute", t.execute)
    monkeypatch.setattr(settings, "org_host_suffix", "loom.example")
    monkeypatch.setattr(settings, "oidc_issuer", "https://idp.deployment.example")
    monkeypatch.setattr(settings, "oauth_login_provider", "password")

    async def public(url: str, **_: Any) -> tuple[str, str, str, str]:
        return "", url, "", ""

    monkeypatch.setattr(webhooks, "pinned_target", public)
    org_connections._STORE.cache.clear()
    org_connections._STORE.index._reset_for_tests(None, read_age_s=None, due_in_s=0)
    yield t
    org_connections._STORE.cache.clear()
    org_connections._STORE.index._reset_for_tests(None, read_age_s=None, due_in_s=0)


def _set(**kw: Any) -> OrgSsoSetInput:
    return OrgSsoSetInput(
        **{
            "org": "acme",
            "issuer": ISSUER,
            "client_id": "c",
            "client_secret": "s3cret",
            "admin_group": "acme-admins",
        }
        | kw
    )


async def test_a_connection_is_created_read_and_serves(table: _Table) -> None:
    out = await org_sso.handle_set(_set(email_domains=["@Acme.example", " "], admin_group="g"))
    (c,) = out.connections
    assert out.connection_id == c.connection_id
    assert (c.issuer, c.client_id, c.email_domains, c.jit_role) == (
        ISSUER,
        "c",
        ["acme.example"],
        "writer",
    )
    assert c.admin_group == "g" and c.enabled and c.serving and c.not_serving_reason == ""
    assert c.version == 1 and uuid.UUID(c.connection_id)
    assert out.takes_effect_within_s == settings.org_identity_cache_s
    # The secret is sealed at rest and never answered.
    (row,) = table.rows.values()
    assert row["client_secret_sealed"] != "s3cret"
    assert unseal(org_connections.SECRET_PURPOSE, row["client_secret_sealed"]) == "s3cret"
    assert "s3cret" not in out.model_dump_json()
    assert (await org_sso.handle_get(OrgSsoGetInput(org="acme"))).connections == [c]
    serving = await org_connections.serving("acme")
    assert serving is not None and serving.provider().client_secret == "s3cret"
    assert await org_connections.sso_only("acme")
    assert await org_connections.closed_orgs() == {"acme"}
    assert await org_connections.serving("other") is None and not await org_connections.sso_only(
        "other"
    )


async def test_a_change_keeps_a_blank_secret_and_raises_the_version(table: _Table) -> None:
    (c,) = (await org_sso.handle_set(_set())).connections
    out = await org_sso.handle_set(
        _set(connection_id=c.connection_id, client_secret="", jit_role="viewer", enabled=False)
    )
    (changed,) = out.connections
    assert (changed.version, changed.jit_role, changed.enabled, changed.serving) == (
        2,
        "viewer",
        False,
        False,
    )
    (row,) = table.rows.values()
    assert unseal(org_connections.SECRET_PURPOSE, row["client_secret_sealed"]) == "s3cret"
    # Disabled, the org is open again here at once: the write dropped this process's copies.
    assert await org_connections.serving("acme") is None
    assert not await org_connections.sso_only("acme")


async def test_a_change_keeps_every_field_it_leaves_out(table: _Table) -> None:
    made = await org_sso.handle_set(_set(email_domains=["acme.example"], jit_role="viewer"))
    (c,) = made.connections
    # Disabled and enabled again naming nothing else: the domains, role and group stay.
    for enabled in (False, True):
        (c,) = (
            await org_sso.handle_set(
                OrgSsoSetInput(org="acme", connection_id=c.connection_id, enabled=enabled)
            )
        ).connections
    assert c == made.connections[0].model_copy(update={"version": 3})
    (row,) = table.rows.values()
    assert unseal(org_connections.SECRET_PURPOSE, row["client_secret_sealed"]) == "s3cret"


async def test_an_enabled_connection_needs_an_admin_group(table: _Table) -> None:
    with pytest.raises(ValidationError, match="admin_group"):
        await org_sso.handle_set(_set(admin_group=None))
    assert not table.rows
    (c,) = (await org_sso.handle_set(_set(admin_group=None, enabled=False))).connections
    assert (c.admin_group, c.enabled) == ("", False)
    on = OrgSsoSetInput(org="acme", connection_id=c.connection_id, enabled=True)
    with pytest.raises(ValidationError, match="admin_group"):
        await org_sso.handle_set(on)
    (c,) = (
        await org_sso.handle_set(on.model_copy(update={"admin_group": "acme-admins"}))
    ).connections
    assert (c.admin_group, c.enabled) == ("acme-admins", True)
    cleared = OrgSsoSetInput(org="acme", connection_id=c.connection_id, admin_group="")
    with pytest.raises(ValidationError, match="admin_group"):
        await org_sso.handle_set(cleared)


async def test_create_needs_a_secret_and_a_change_needs_the_row(table: _Table) -> None:
    for missing in ({"client_secret": ""}, {"issuer": None}, {"client_id": None}):
        with pytest.raises(ValidationError, match="client_secret"):
            await org_sso.handle_set(_set(**missing))
    with pytest.raises(NotFoundError):
        await org_sso.handle_set(_set(connection_id=str(uuid.uuid4())))
    # An id that is not a uuid names no row, and reaches no statement.
    with pytest.raises(NotFoundError):
        await org_sso.handle_set(_set(connection_id="not-an-id"))
    assert not (
        await org_sso.handle_delete(OrgSsoDeleteInput(org="acme", connection_id="x"))
    ).deleted
    assert org_connections._DELETE not in table.statements


async def test_the_unique_keys_answer_409_naming_which(table: _Table) -> None:
    await org_sso.handle_set(_set())
    with pytest.raises(PreconditionFailedError, match="for this issuer"):
        await org_sso.handle_set(_set(client_id="other"))
    with pytest.raises(PreconditionFailedError, match="another connection of the org is enabled"):
        await org_sso.handle_set(_set(issuer="https://idp2.acme.example"))
    # A second, disabled connection is fine; another org's same issuer too.
    await org_sso.handle_set(_set(issuer="https://idp2.acme.example", enabled=False))
    await org_sso.handle_set(_set(org="beta"))
    assert len((await org_sso.handle_get(OrgSsoGetInput(org="acme"))).connections) == 2


async def test_delete_removes_the_row_and_reopens_the_org(table: _Table) -> None:
    (c,) = (await org_sso.handle_set(_set())).connections
    assert await org_connections.sso_only("acme")
    done = await org_sso.handle_delete(OrgSsoDeleteInput(org="acme", connection_id=c.connection_id))
    assert done.deleted and not table.rows
    assert not await org_connections.sso_only("acme")
    again = await org_sso.handle_delete(
        OrgSsoDeleteInput(org="acme", connection_id=c.connection_id)
    )
    assert not again.deleted


async def test_the_deployments_own_issuer_and_an_unvetted_one_are_refused(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.raises(PreconditionFailedError, match="deployment's own"):
        await org_sso.handle_set(_set(issuer="https://idp.deployment.example/"))
    vetted: list[tuple[str, Any]] = []

    async def private(url: str, **kw: Any) -> tuple[str, str, str, str]:
        vetted.append((url, kw.get("schemes")))
        return "the host resolves to a private address", "", "", ""

    monkeypatch.setattr(webhooks, "pinned_target", private)
    with pytest.raises(PreconditionFailedError, match="private address"):
        await org_sso.handle_set(_set(issuer="https://10.0.0.1/"))
    assert vetted == [("https://10.0.0.1/.well-known/openid-configuration", ("https",))]
    assert not table.rows


@pytest.mark.parametrize(
    ("setup", "reason"),
    [
        (lambda mp: mp.setattr(settings, "org_host_suffix", ""), "LOOM_ORG_HOST_SUFFIX"),
        (
            lambda mp: mp.setattr(
                org_connections.scim_people, "requires_provisioning", lambda: True
            ),
            "SCIM",
        ),
    ],
)
async def test_where_no_connection_could_serve_set_refuses_and_rows_do_not_serve(
    table: _Table, monkeypatch: pytest.MonkeyPatch, setup: Any, reason: str
) -> None:
    (c,) = (await org_sso.handle_set(_set())).connections
    setup(monkeypatch)
    with pytest.raises(PreconditionFailedError, match=reason):
        await org_sso.handle_set(_set(connection_id=c.connection_id))
    (held,) = (await org_sso.handle_get(OrgSsoGetInput(org="acme"))).connections
    assert held.enabled and not held.serving and reason in held.not_serving_reason
    assert await org_connections.serving("acme") is None
    assert not await org_connections.sso_only("acme")
    assert await org_connections.closed_orgs() == frozenset()


async def test_clickhouse_alone_has_no_connection_and_reads_no_store(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def no_store(*_: Any) -> Any:
        raise AssertionError("ClickHouse alone reads no connection row")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(pg, "fetch", no_store)
    monkeypatch.setattr(settings, "org_host_suffix", "loom.example")
    monkeypatch.setattr(settings, "oauth_login_provider", "password")
    for call in (
        org_sso.handle_set(_set()),
        org_sso.handle_get(OrgSsoGetInput(org="acme")),
        org_sso.handle_delete(OrgSsoDeleteInput(org="acme", connection_id=str(uuid.uuid4()))),
    ):
        with pytest.raises(PreconditionFailedError, match="Postgres"):
            await call
    assert await org_connections.serving("acme") is None
    assert not await org_connections.sso_only("acme")
    assert await org_connections.closed_orgs() == frozenset()
    # The deployment's own IdP closes password sign-in everywhere, as before.
    monkeypatch.setattr(settings, "oauth_login_provider", "oidc")
    assert await org_connections.sso_only("acme")


async def test_an_index_older_than_its_bound_refuses_rather_than_reopening(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core.errors import BackendUnavailableError

    await org_sso.handle_set(_set())
    assert await org_connections.sso_only("acme")

    async def down(*_: Any) -> Any:
        raise OSError("connection refused")

    monkeypatch.setattr(pg, "fetch", down)
    ttl = settings.org_identity_cache_s
    org_connections._STORE.index._reset_for_tests(
        frozenset({"acme"}), read_age_s=ttl + 1, due_in_s=0
    )
    with pytest.raises(BackendUnavailableError):
        await org_connections.sso_only("acme")


async def test_an_org_names_one_org(table: _Table) -> None:
    for org in ("", "-", "*", " acme"):
        with pytest.raises(ValidationError):
            await org_sso.handle_get(OrgSsoGetInput(org=org))


async def test_the_audit_row_records_the_connection_as_written_never_its_secret(
    table: _Table,
) -> None:
    op = OPERATIONS_BY_NAME["org.sso.set"]
    assert op.retains_no_payload and not op.replays and op.audit
    await org_sso.handle_set(_set(issuer="https://idp.other.example", enabled=False))
    made = _set(issuer=ISSUER + "/")
    out = (await org_sso.handle_set(made)).model_dump(mode="json")
    (c,) = [c for c in out["connections"] if c["connection_id"] == out["connection_id"]]
    assert c["issuer"] == ISSUER
    subject = org_sso.set_audit_subject(made, out)
    # A create records the id it made and the defaults it took.
    assert subject == {**c, "secret_changed": True}
    assert (subject["jit_role"], subject["enabled"], subject["email_domains"]) == (
        "writer",
        True,
        [],
    )
    # A change records the fields it kept.
    change = OrgSsoSetInput(org="acme", connection_id=c["connection_id"], enabled=False)
    subject = org_sso.set_audit_subject(
        change, (await org_sso.handle_set(change)).model_dump(mode="json")
    )
    kept = {**c, "enabled": False, "serving": False, "version": 2, "secret_changed": False}
    assert subject == kept
    assert "s3cret" not in repr(subject)
    assert "s3cret" not in repr(_set())
    for name in ("org.sso.set", "org.sso.get", "org.sso.delete"):
        assert "org" in OPERATIONS_BY_NAME[name].input_model.model_fields


async def test_with_clickhouse_alone_the_deployments_idp_reads_as_before(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.auth import sso_links

    async def unread() -> frozenset[str]:
        raise AssertionError("ClickHouse alone reads no connection")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(org_connections, "closed_orgs", unread)
    assert await sso_links.env_scope() == sso_links.Scope("", "", {})


async def test_closed_ways_in_name_the_org(table: _Table, monkeypatch: pytest.MonkeyPatch) -> None:
    from server.auth import login, org_host

    await org_sso.handle_set(_set())
    assert await login.sso_only_refusal("acme") == login.ORG_SSO_ONLY
    assert await login.sso_only_refusal("beta") == ""
    monkeypatch.setattr(settings, "oauth_login_provider", "oidc")
    assert "this deployment uses SSO" in await login.sso_only_refusal("beta")
    # A password sign-in reads one org's accounts: the host's, else the named, else the
    # self-signup org.
    monkeypatch.setattr(settings, "self_signup_org", "public")
    monkeypatch.setattr(org_host, "current", lambda: "")
    assert login.password_org(" beta ") == "beta" and login.password_org() == "public"
    monkeypatch.setattr(org_host, "current", lambda: "acme")
    assert login.password_org("beta") == "acme"
