"""An `all_mine` knowledge.search reads the namespaces a grant adds and stops reading the
ones a revoke takes away once the change has reached every server process
(`acl_change_adopted`), whichever store holds the authority. Each token here is one whose
fan-out the grant list decides: a `*` claim, a flat token whose grant alone admits the
namespace (on a revoke), and a platform admin, whose gate admits the namespace without
the grant (on a new grant).

Skips without LOOM_BASE_URL."""

from __future__ import annotations

import uuid
from typing import Any

import httpx
import pytest

from tests.integration._eventually import acl_change_adopted
from tests.integration._resources import unique_org

pytestmark = pytest.mark.slow


class Org:
    def __init__(self, base: str, mint: Any) -> None:
        self.base, self.mint, self.org = base, mint, unique_org("fanout-grants")
        self.owner = self.token("owner", ["*"], "org_admin")

    def token(self, subject: str, namespaces: list[str], role: str = "viewer") -> str:
        return str(
            self.mint(
                org=self.org,
                namespaces=namespaces,
                roles=[role],
                subject=subject,
                is_service_account=False,
            )
        )

    def ok(self, token: str, op: str, **body: Any) -> dict[str, Any]:
        r = httpx.post(
            f"{self.base}/v1/{op}",
            json={"org": self.org, **body},
            headers={"Authorization": f"Bearer {token}"},
            timeout=60,
        )
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        return dict(r.json())

    def namespace(self, name: str) -> str:
        ns = f"{name}-{uuid.uuid4().hex[:6]}"
        self.ok(self.owner, "namespace.register", namespace=ns, owner_email="owner")
        return ns

    def grant(self, ns: str, subject: str) -> None:
        self.ok(self.owner, "grants.create", namespace=ns, subject=subject, role="viewer")

    def revoke(self, ns: str, subject: str) -> None:
        assert self.ok(self.owner, "grants.revoke", namespace=ns, subject=subject)["revoked"]

    def found(self, token: str, home: str, nonce: str) -> set[str]:
        """The namespaces whose document an all_mine search from `home` finds."""
        out = self.ok(
            token,
            "knowledge.search",
            namespace=home,
            query=nonce,
            namespace_scope="all_mine",
            top_k=20,
        )
        return {h["namespace"] for h in out["results"] if nonce in h["content"]}


def test_a_search_follows_grant_changes_once_every_process_adopts_them(
    control_plane_url: str, mint_test_token: Any
) -> None:
    o = Org(control_plane_url, mint_test_token)
    home, a, b, c = (o.namespace(n) for n in ("home", "fa", "fb", "fc"))
    nonce = f"zqfan{uuid.uuid4().hex[:10]}"
    for ns in (a, b, c):
        o.ok(o.owner, "knowledge.add", namespace=ns, source_uri="doc/1", content=f"{nonce} in {ns}")
    star = o.token("member", ["*"])
    flat = o.token("reader", [home])
    admin = o.token("operator", [home], "platform_admin")
    o.grant(a, "member")
    o.grant(b, "member")
    o.grant(b, "reader")
    acl_change_adopted()
    assert o.found(star, home, nonce) == {a, b}
    assert o.found(flat, home, nonce) == {b}
    assert o.found(admin, home, nonce) == set()

    o.revoke(b, "member")
    o.revoke(b, "reader")
    acl_change_adopted()
    assert o.found(star, home, nonce) == {a}
    assert o.found(flat, home, nonce) == set()

    o.grant(c, "member")
    o.grant(c, "operator")
    acl_change_adopted()
    assert o.found(star, home, nonce) == {a, c}
    assert o.found(admin, home, nonce) == {c}
